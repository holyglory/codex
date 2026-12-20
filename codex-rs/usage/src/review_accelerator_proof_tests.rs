use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use pretty_assertions::assert_eq;

use super::super::KeyRows;
use super::super::MAX_APPEND_ROWS;
use super::super::MAX_ID_BYTES;
use super::super::PAGE_ROWS;
use super::super::SMALL_FILE_BYTES;
use super::super::read_tail;
use super::*;
use crate::id_hash;
use crate::review_storage::CONTRIBUTION_COLUMNS;
use crate::review_storage::OPERATION_INDEX_COLUMNS;
use crate::review_storage::write_rows;

// Adjacent pages alternate even and odd low keys. A search across page
// boundaries would accept a key that belongs only to a neighboring page.
fn filter(full_pages: usize) -> (Vec<Page>, Vec<u8>) {
    let mut pages = Vec::new();
    let mut bytes = Vec::new();
    for index in 0..=full_pages {
        let rows = if index == full_pages { 3 } else { PAGE_ROWS };
        let start = bytes.len();
        let mut low = 0;
        for row in 0..rows {
            low = (2 * row + index % 2) as u32;
            bytes.extend_from_slice(&low.to_be_bytes());
        }
        pages.push(Page {
            last: ((index as u64) << 32) | u64::from(low),
            checksum: blake3::hash(&bytes[start..]).to_hex().to_string(),
        });
    }
    (pages, bytes)
}

fn collect(
    pages: &[Page],
    size: u64,
    data: &[u8],
    queries: &[u64],
    reads: &mut Vec<(u64, usize)>,
) -> Option<Vec<u64>> {
    let cache = Mutex::default();
    let mut plan = Plan {
        cache: &cache,
        ranges: Vec::new(),
    };
    plan.add("proof", pages, size, queries, || Some(()), |_| None)?;
    let mut hits = Vec::new();
    let reads = Mutex::new(reads);
    let result = plan.run(
        |_, offset, range| {
            reads.lock().unwrap().push((offset, range.len()));
            (&data[offset as usize..]).read_exact(range)
        },
        |hash| {
            hits.push(hash);
            Some(())
        },
    );
    reads.into_inner().unwrap().sort_unstable();
    result.map(|()| hits)
}

#[test]
fn dense_probes_share_bounded_reads_and_keep_page_boundaries() {
    let (pages, mut bytes) = filter(MAX_READ_PAGES + 1);
    let mut queries = Vec::new();
    let mut expected = Vec::new();
    for (index, page) in pages.iter().enumerate() {
        if index == 1 {
            // Immediately above page zero's last key, this full hash routes
            // to page one and collides with its final low word.
            let alias = u64::from(page.last as u32);
            queries.push(alias);
            expected.push(alias);
        }
        if index != 2 {
            queries.extend([page.last - 1, page.last, page.last]);
            expected.extend([page.last, page.last]);
        }
    }
    queries.push(u64::MAX);
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    assert!(may_span_filter(&pages, queries.len() as u64));
    let mut reads = Vec::new();
    let limit = MAX_READ_PAGES * PAGE_BYTES;
    let size = bytes.len() as u64;
    assert_eq!(
        collect(&pages, size, &bytes, &queries, &mut reads),
        Some(expected)
    );
    assert_eq!(reads, [(0, limit), (limit as u64, bytes.len() - limit)]);
    // Damage on a later page of the first read invalidates all its results.
    bytes[limit - 1] ^= 1;
    reads.clear();
    assert_eq!(collect(&pages, size, &bytes, &queries, &mut reads), None);
    // The second bounded read may already have been submitted when the
    // caller rejected the first. Neither range can make the probe succeed.
    assert_eq!(reads.first(), Some(&(0, limit)));
}

#[test]
fn sparse_probes_skip_distant_pages_and_reject_late_damage() {
    let last = MAX_GAP_PAGES + 2;
    let (pages, mut bytes) = filter(last);
    let size = bytes.len() as u64;
    let queries = [pages[0].last, pages[last].last];
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    assert!(!may_span_filter(&pages, queries.len() as u64));
    let mut reads = Vec::new();
    assert_eq!(
        collect(&pages, size, &bytes, &queries, &mut reads),
        Some(queries.to_vec())
    );
    assert_eq!(
        reads,
        [(0, PAGE_BYTES), ((last * PAGE_BYTES) as u64, 3 * KEY_BYTES)]
    );
    assert_eq!(
        collect(
            &pages,
            size,
            &bytes[..bytes.len() - 1],
            &queries,
            &mut reads
        ),
        None
    );
    bytes[last * PAGE_BYTES] ^= 1;
    assert_eq!(collect(&pages, size, &bytes, &queries, &mut reads), None);
}

#[test]
fn consecutive_probes_recheck_each_file_and_search_new_keys_in_verified_bytes() {
    let (pages, data) = filter(/*full_pages*/ 2);
    let cache = Mutex::default();
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    {
        // Two requests can enter before the first has verified any bytes.
        // Only one should queue the optional read-ahead.
        let mut cold = VerifiedPages::default();
        assert!(cold.claim_hints());
        assert!(!cold.claim_hints());
    }
    let reads = AtomicUsize::new(0);
    let lookup = |queries: &[u64], confirm: &mut dyn FnMut() -> Option<()>| {
        let mut plan = Plan {
            cache: &cache,
            ranges: Vec::new(),
        };
        let mut hits = Vec::new();
        let mut record = |hash| {
            hits.push(hash);
            Some(())
        };
        for file in ["first", "second"] {
            plan.add(
                file,
                &pages,
                data.len() as u64,
                queries,
                &mut *confirm,
                &mut record,
            )?;
        }
        plan.run(
            |_, offset, range| {
                reads.fetch_add(/*val*/ 1, Ordering::Relaxed);
                (&data[offset as usize..]).read_exact(range)
            },
            record,
        )?;
        Some(hits)
    };
    let [a, b, c] = [pages[0].last, pages[1].last, pages[2].last];
    let mut checks = 0;
    let mut confirm = || {
        checks += 1;
        Some(())
    };
    assert_eq!(lookup(&[a, b], &mut confirm), Some(vec![a, b, a, b]));
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    assert!(!cache.lock().unwrap().claim_hints());
    assert_eq!(reads.swap(/*val*/ 0, Ordering::Relaxed), 2);
    assert_eq!(lookup(&[a - 1, b], &mut confirm), Some(vec![b, b]));
    assert_eq!(reads.swap(/*val*/ 0, Ordering::Relaxed), 0);
    // Both files lack the short final page. The previously checked full
    // pages still have to reject absent keys in this different query.
    assert_eq!(lookup(&[a - 1, b - 1, c], &mut confirm), Some(vec![c, c]));
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    assert_eq!(checks, 4);
    assert_eq!(lookup(&[a], &mut || None), None);
}

#[test]
fn page_cache_evicts_old_entries_even_when_their_pages_are_short() {
    let mut cache = VerifiedPages::default();
    for key in 0..=MAX_CACHED_PAGES {
        let bytes = (key as u32).to_be_bytes();
        cache.insert(blake3::hash(&bytes).to_hex().as_str(), &bytes);
    }
    let first = blake3::hash(&0u32.to_be_bytes()).to_hex();
    assert!(!cache.pages.contains_key(first.as_str()));
    assert_eq!(cache.pages.len(), MAX_CACHED_PAGES);
    assert_eq!(cache.order.len(), MAX_CACHED_PAGES);
}

#[test]
fn append_keys_preserve_reuse_and_discard_partial_reads() -> crate::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    std::fs::create_dir(root.join("segments"))?;
    let long = "x".repeat(MAX_ID_BYTES + 1);
    for (name, id) in [
        ("a.parquet", Some("reused")),
        ("b.parquet", Some("fresh")),
        ("missing.parquet", None),
        ("long.parquet", Some(long.as_str())),
    ] {
        write_rows(
            root,
            name,
            &[serde_json::json!({"record_id": id})],
            CONTRIBUTION_COLUMNS,
        )?;
    }
    let sources = [
        ("a.parquet", KeyRows::Append),
        ("b.parquet", KeyRows::Append),
    ];
    let mut keys = vec![id_hash("reused")];
    read_tail(root, &sources, "record_id", MAX_APPEND_ROWS, &mut keys)?;
    // The caller must see a reused ID across journal and immutable sources.
    let expected = [id_hash("reused"), id_hash("reused"), id_hash("fresh")];
    assert_eq!(keys, expected);
    for file in ["missing.parquet", "long.parquet", "absent.parquet"] {
        let files = [sources[0], (file, KeyRows::Append)];
        assert!(read_tail(root, &files, "record_id", MAX_APPEND_ROWS, &mut keys).is_err());
        assert_eq!(keys, expected);
    }
    let limit = keys.len() + 1;
    assert!(read_tail(root, &sources, "record_id", limit, &mut keys).is_err());
    assert_eq!(keys, expected);
    Ok(())
}

#[test]
fn large_operation_tail_requires_the_exact_pinned_count() -> crate::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    std::fs::create_dir(root.join("segments"))?;
    let file = "operations.parquet";
    let rows = (1_u64..=12_000)
        .map(|sequence| {
            let id = blake3::hash(&sequence.to_le_bytes()).to_hex().to_string();
            serde_json::json!({"operation_id": id, "first_sequence": sequence})
        })
        .collect::<Vec<_>>();
    write_rows(root, file, &rows, OPERATION_INDEX_COLUMNS)?;
    assert!(root.join("segments").join(file).metadata()?.len() > SMALL_FILE_BYTES);
    let count = rows.len() as u64;
    let mut keys = Vec::new();
    let read = |rows, keys: &mut Vec<u64>| {
        read_tail(
            root,
            &[(file, KeyRows::Exact(rows))],
            "operation_id",
            MAX_APPEND_ROWS,
            keys,
        )
    };
    assert!(read(count - 1, &mut keys).is_err());
    assert!(keys.is_empty());
    read(count, &mut keys)?;
    let expected = rows
        .iter()
        .map(|row| id_hash(row["operation_id"].as_str().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(keys, expected);
    Ok(())
}

#[test]
fn cancellation_stops_a_merged_probe_before_the_next_page() {
    let (pages, bytes) = filter(/*full_pages*/ 1);
    let (started, ready) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (resume, wait) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (guard, read) = crate::cancellable_read(move || {
        let mut hits = 0;
        let cache = Mutex::default();
        let mut plan = Plan {
            cache: &cache,
            ranges: Vec::new(),
        };
        let queries = [pages[0].last, pages[1].last];
        plan.add(
            "proof",
            &pages,
            bytes.len() as u64,
            &queries,
            || Some(()),
            |_| None,
        )
        .unwrap();
        let result = plan.run(
            |_, offset, range| (&bytes[offset as usize..]).read_exact(range),
            |_| {
                hits += 1;
                if hits == 1 {
                    started.send(()).unwrap();
                    wait.recv().unwrap();
                }
                Some(())
            },
        );
        (hits, result)
    });
    std::thread::scope(|scope| {
        let worker = scope.spawn(read);
        ready.recv().unwrap();
        drop(guard);
        resume.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), Some((1, None)));
    });
}
