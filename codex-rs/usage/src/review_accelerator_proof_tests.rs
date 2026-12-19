use std::io::Cursor;

use pretty_assertions::assert_eq;

use super::*;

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
    let mut input = Cursor::new(data);
    let mut hits = Vec::new();
    probe_pages(
        pages,
        size,
        queries,
        |offset, range| {
            reads.push((offset, range.len()));
            input.set_position(offset);
            input.read_exact(range)
        },
        |hash| {
            hits.push(hash);
            Some(())
        },
    )?;
    Some(hits)
}

#[test]
fn dense_probes_share_bounded_reads_and_keep_page_boundaries() {
    let (pages, mut bytes) = filter(MAX_READ_PAGES + 1);
    let mut queries = Vec::new();
    let mut expected = Vec::new();
    for (index, page) in pages.iter().enumerate() {
        if index != 2 {
            queries.extend([page.last - 1, page.last, page.last]);
            expected.extend([page.last, page.last]);
        }
    }
    queries.push(u64::MAX);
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
    assert_eq!(reads, [(0, limit)]);
}

#[test]
fn sparse_probes_skip_distant_pages_and_reject_late_damage() {
    let last = MAX_GAP_PAGES + 2;
    let (pages, mut bytes) = filter(last);
    let size = bytes.len() as u64;
    let queries = [pages[0].last, pages[last].last];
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
fn cancellation_stops_a_merged_probe_before_the_next_page() {
    let (pages, bytes) = filter(/*full_pages*/ 1);
    let (started, ready) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (resume, wait) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (guard, read) = crate::cancellable_read(move || {
        let mut hits = 0;
        let result = probe_pages(
            &pages,
            bytes.len() as u64,
            &[pages[0].last, pages[1].last],
            |offset, range| (&bytes[offset as usize..]).read_exact(range),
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
