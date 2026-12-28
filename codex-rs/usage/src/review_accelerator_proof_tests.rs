use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use pretty_assertions::assert_eq;

use super::super::KeyRows;
use super::super::MAX_APPEND_ROWS;
use super::super::MAX_ID_BYTES;
use super::super::PAGE_ROWS;
use super::super::RecordProof;
use super::super::SMALL_FILE_BYTES;
use super::super::read_tail;
use super::*;
use crate::id_hash;
use crate::review_accelerator::Index;
use crate::review_accelerator::storage;
use crate::review_storage::CONTRIBUTION_COLUMNS;
use crate::review_storage::OPERATION_INDEX_COLUMNS;
use crate::review_storage::query_error;
use crate::review_storage::quoted;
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

fn compact<'a>(file: &'a str, low: &'a [Page], bytes: u64) -> Columns<'a> {
    Columns {
        group: 0,
        file,
        low,
        bytes,
        high: None,
    }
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
    plan.add(
        compact("proof", pages, size),
        queries,
        || Some(()),
        |_, _| None,
    )?;
    let mut hits = Vec::new();
    let reads = Mutex::new(reads);
    let result = plan.run(
        |_, offset, range| {
            reads.lock().unwrap().push((offset, range.len()));
            (&data[offset as usize..]).read_exact(range)
        },
        |_, hash| {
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
    assert!(may_span_filter(pages.len(), queries.len() as u64));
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
    assert!(!may_span_filter(pages.len(), queries.len() as u64));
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
        assert!(cold.claim_prefix("one"));
        assert!(!cold.claim_prefix("one"));
        assert!(cold.claim_prefix("two"));
    }
    let reads = AtomicUsize::new(0);
    let lookup = |queries: &[u64], confirm: &mut dyn FnMut() -> Option<()>| {
        let mut plan = Plan {
            cache: &cache,
            ranges: Vec::new(),
        };
        let mut hits = Vec::new();
        let mut record = |group, hash| {
            hits.push((group, hash));
            Some(())
        };
        for (group, file) in ["first", "second"].into_iter().enumerate() {
            plan.add(
                Columns {
                    group,
                    ..compact(file, &pages, data.len() as u64)
                },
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
    assert_eq!(
        lookup(&[a, b], &mut confirm),
        Some(vec![(0, a), (0, b), (1, a), (1, b)])
    );
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    assert!(!cache.lock().unwrap().claim_hints());
    assert_eq!(reads.swap(/*val*/ 0, Ordering::Relaxed), 2);
    assert_eq!(
        lookup(&[a - 1, b], &mut confirm),
        Some(vec![(0, b), (1, b)])
    );
    assert_eq!(reads.swap(/*val*/ 0, Ordering::Relaxed), 0);
    // Both files lack the short final page. The previously checked full
    // pages still have to reject absent keys in this different query.
    assert_eq!(
        lookup(&[a - 1, b - 1, c], &mut confirm),
        Some(vec![(0, c), (1, c)])
    );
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
        ("duplicate.parquet", Some("reused")),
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

    // At one row per part, the same ID in two inputs would straddle
    // the output boundary. Reject it before creating either output.
    let mut writer = storage::Writer::acquire(root)?.unwrap();
    let split = |writer: &mut storage::Writer<'_>, second, part_rows| {
        Proof::build_keys(
            writer,
            [("a.parquet", 1), (second, 1)].into_iter(),
            Ids::Record,
            i64::MIN,
            i64::MAX,
            Instant::now() + super::super::SCAN_BUDGET,
            part_rows,
        )
    };
    assert!(split(&mut writer, "duplicate.parquet", /*part_rows*/ 1).is_none());
    assert!(split(&mut writer, "b.parquet", Ids::Record.part_rows() + 1).is_none());
    let parts = split(&mut writer, "b.parquet", /*part_rows*/ 1).unwrap();
    assert_eq!(parts.len(), 2);
    assert!(
        parts
            .iter()
            .all(|part| part.valid(Ids::Record) && !part.valid(Ids::Operation))
    );
    let mut broken = parts[0].clone();
    broken.pages[1].last ^= 1;
    assert!(!broken.valid(Ids::Record));
    broken.pages.pop();
    assert!(!broken.valid(Ids::Record));

    // Both halves of the absent hash occur on this page, but never at
    // the same position. Two real IDs have the same low word.
    let records = [0x0001_0000_0007, 0x0002_0000_0005, 0x0003_0000_0007];
    let absent = 0x0002_0000_0007;
    let mut write = |ids| {
        let mut hashes = records;
        Proof::write_part(
            &mut writer,
            &mut ["source.parquet".into()],
            ids,
            &mut hashes,
            i64::MIN,
            i64::MAX,
        )
        .unwrap()
    };
    let compact = write(Ids::Operation);
    assert!(compact.valid(Ids::Operation) && !compact.valid(Ids::Record));
    let mut exact = write(Ids::Record);
    let queries = [records[0], records[1], absent, records[2]];
    let mut hits = Vec::new();
    Proof::probe(root, Ids::Record, [&exact], &queries, |hash| {
        hits.push(hash);
        Some(())
    })
    .unwrap();
    assert_eq!(hits, records);
    // Even when the low page is in cache, a damaged high page cannot
    // establish absence.
    exact.pages[1].checksum.clear();
    assert!(Proof::probe(root, Ids::Record, [&exact], &[absent], |_| Some(())).is_none());

    // Reserve all output parts before starting a scan. Even small inputs
    // cannot stage more than the remaining number of full-size files.
    let slots = (1..=64).rev().find(|&n| writer.can_stage(n)).unwrap();
    let batch = (0..=slots)
        .map(|id| serde_json::json!({"record_id": id.to_string()}))
        .collect::<Vec<_>>();
    write_rows(root, "batch.parquet", &batch, CONTRIBUTION_COLUMNS)?;
    assert!(
        Proof::build_keys(
            &mut writer,
            [("batch.parquet", slots + 1)].into_iter(),
            Ids::Record,
            i64::MIN,
            i64::MAX,
            Instant::now() + super::super::SCAN_BUDGET,
            /*part_rows*/ 1,
        )
        .is_none()
    );
    assert!(writer.can_stage(slots));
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
#[ignore = "release-volume proof over 33,554,433 distinct Parquet record IDs"]
fn record_proof_crosses_single_file_limit() -> crate::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let mut index = Index::default();
    let mut writer = storage::Writer::acquire(root)?.unwrap();
    let db =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(query_error)?;
    let total = 33_554_433u64;
    for start in (0..total).step_by(/*step*/ 262_144) {
        let end = (start + 262_144).min(total);
        index.contributions.push(writer.write_run(
            storage::Contents::Parquet,
            &mut [format!("source-{start}.parquet")],
            end - start,
            start as i64,
            end as i64,
            |path| {
                let path = quoted(&path.to_string_lossy());
                db.execute_batch(&format!(
                    "COPY (SELECT id::VARCHAR AS record_id FROM range({start}, {end}) t(id))
                     TO {path} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)"
                ))
                .map_err(query_error)?;
                Ok(())
            },
        )?);
    }
    drop(db);
    let started = Instant::now();
    index.proof = RecordProof::build(
        &mut writer,
        &index.contributions,
        started,
        Ids::Record.part_rows(),
    );
    writer.publish(&mut index)?;
    writer.sweep(&index)?;
    let elapsed = started.elapsed();
    let proof = storage::load(root).unwrap().proof.unwrap();
    assert!(proof.covers(i64::MAX));
    assert_eq!(proof.rows, total);
    let sizes = proof
        .parts
        .iter()
        .map(|part| part.filter.data_bytes())
        .collect::<Vec<_>>();
    assert_eq!(
        sizes,
        [
            storage::MAX_OUTPUT,
            storage::MAX_OUTPUT,
            size_of::<u64>() as u64
        ]
    );
    eprintln!(
        "Verified {} record IDs in {elapsed:?}, filter bytes {sizes:?}",
        proof.rows
    );
    assert!(elapsed < crate::review_worker::TIME_LIMIT);

    // Include both sides of each physical split and both ends of the
    // original inputs. The final file holds just the largest full hash.
    let mut queries = vec![
        id_hash("0"),
        proof.parts[0].pages.last().unwrap().last,
        proof.parts[1].first_hash,
        proof.parts[1].pages.last().unwrap().last,
        proof.parts[2].first_hash,
        id_hash("33554432"),
    ];
    queries.sort_unstable();
    queries.dedup();
    let selected = proof.select(root, &[]).unwrap();
    let mut hits = Vec::new();
    Proof::probe(root, Ids::Record, &selected.proof.parts, &queries, |hash| {
        hits.push(hash);
        Some(())
    })
    .unwrap();
    hits.sort_unstable();
    assert_eq!(hits, queries);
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
            compact("proof", &pages, bytes.len() as u64),
            &queries,
            || Some(()),
            |_, _| None,
        )
        .unwrap();
        let result = plan.run(
            |_, offset, range| (&bytes[offset as usize..]).read_exact(range),
            |_, _| {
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
