use pretty_assertions::assert_eq;

use super::*;
use crate::Result;
use crate::review_accelerator::storage;

#[test]
fn hints_stop_at_the_byte_budget_and_skip_replaced_files() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let mut writer = storage::Writer::acquire(root)?.unwrap();
    let mut filter = |source: &str, bytes| {
        writer.write_run(
            storage::Contents::IdFilter,
            &mut [source.into()],
            /*rows*/ 1,
            /*first*/ 1,
            /*last*/ 1,
            |path| {
                crate::storage_file::create_new(path)?.set_len(bytes)?;
                Ok(())
            },
        )
    };
    let run = filter("source.parquet", CHAT_OPERATION_BUDGET + CHUNK_BYTES)?;
    let records = filter("records.parquet", 2 * CHUNK_BYTES)?;
    let full = filter("full.parquet", FILTER_BUDGET)?;
    let next = filter("next.parquet", FILTER_BUDGET)?;
    let prefix = filter("prefix.parquet", CHUNK_BYTES + 1)?;
    drop(writer);

    // Record requested ranges without making any assumptions about how
    // much data a particular filesystem decides to keep in cache.
    let hints = |deadline| {
        let mut observed = Vec::new();
        let mut hints = Hints {
            deadline,
            remaining: HINT_BUDGET,
            stopped: &|| false,
            request: |_: &File, offset, len: NonZeroU64| {
                observed.push((offset, len.get()));
                Ok(())
            },
        };
        hints.advise(
            root,
            std::iter::once((&run, CHUNK_BYTES..run.data_bytes())),
            CHUNK_BYTES + 7,
        );
        observed
    };
    assert!(hints(Instant::now()).is_empty());
    let deadline = Instant::now() + Duration::from_secs(/*secs*/ 30);
    assert_eq!(
        hints(deadline),
        [
            (0, MARKER_BYTES),
            (CHUNK_BYTES, CHUNK_BYTES),
            (2 * CHUNK_BYTES, 7),
        ]
    );
    // Two full record parts should hint only their first halves and still
    // leave the complete operation allowance available.
    let mut idle = Hints {
        deadline,
        remaining: HINT_BUDGET,
        stopped: &|| false,
        request: |_: &File, _, _| Ok(()),
    };
    idle.shared_filters(root, [&full, &next], [&run]);
    assert_eq!(
        idle.remaining,
        HINT_BUDGET - FILTER_BUDGET - CHAT_OPERATION_BUDGET - 3 * MARKER_BYTES
    );
    // The operation filter, requested chat payload and record probe share
    // one foreground allowance, including all three markers.
    let chat = |remaining, after_marker: &mut dyn FnMut()| {
        let mut requested = Vec::new();
        let mut hints = Hints {
            deadline,
            remaining,
            stopped: &|| false,
            request: |_: &File, offset, len: NonZeroU64| {
                requested.push((offset, len.get()));
                if requested.len() == 1 {
                    after_marker();
                }
                Ok(())
            },
        };
        hints.chat_prefix_and_records(root, Some(&prefix), std::iter::once(&records));
        hints.filters(root, [&run], CHAT_OPERATION_BUDGET);
        requested
    };
    // The short final chunk identifies the checkpoint. A tight budget
    // must reach it before the other files, even for the first query.
    let mut expected = vec![
        (0, MARKER_BYTES),
        (0, CHUNK_BYTES),
        (CHUNK_BYTES, 1),
        (0, MARKER_BYTES),
        (0, CHUNK_BYTES),
        (0, MARKER_BYTES),
    ];
    expected.extend(
        (0..CHAT_OPERATION_BUDGET / CHUNK_BYTES - 1)
            .map(|index| (index * CHUNK_BYTES, CHUNK_BYTES)),
    );
    expected.push((CHAT_OPERATION_BUDGET - CHUNK_BYTES, 7));
    assert_eq!(
        chat(
            CHAT_OPERATION_BUDGET + CHUNK_BYTES + 1 + 3 * MARKER_BYTES + 7,
            &mut || {}
        ),
        expected
    );
    let (started, ready) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (resume, wait) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (guard, read) = crate::cancellable_read(move || {
        chat(FILTER_BUDGET, &mut || {
            started.send(()).unwrap();
            wait.recv().unwrap();
        })
    });
    std::thread::scope(|scope| {
        let worker = scope.spawn(read);
        ready.recv().unwrap();
        drop(guard);
        resume.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), Some(vec![(0, MARKER_BYTES)]));
    });
    std::fs::write(root.join("segments").join(&run.file), b"replaced")?;
    assert!(hints(deadline).is_empty());
    assert_eq!(
        chat(FILTER_BUDGET, &mut || {}),
        [
            (0, MARKER_BYTES),
            (0, CHUNK_BYTES),
            (CHUNK_BYTES, 1),
            (0, MARKER_BYTES),
            (0, CHUNK_BYTES),
        ]
    );
    Ok(())
}

#[test]
fn largest_chats_get_verified_ranges_across_files_in_record_count_order() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let mut writer = storage::Writer::acquire(root)?.unwrap();
    let mut index = Index::default();
    for (name, threads) in [
        ("first", ["cold", "warm", "hot"]),
        ("second", ["hot", "hot", "cold"]),
        ("bad-checksum", ["warm", "cold", "hot"]),
        ("bad-address", ["hot", "cold", "warm"]),
    ] {
        let run = writer.write_run(
            storage::Contents::Blocks,
            &mut [format!("{name}.parquet")],
            /*rows*/ 3,
            /*first*/ 1,
            /*last*/ 1,
            |path| {
                blocks::ThreadWriter::write(path, |sink| {
                    for thread in threads {
                        sink.append(thread, b"x")?;
                    }
                    Ok(())
                })?;
                // Damage before stamping so pinning succeeds. Removing one
                // byte leaves the checksum valid and only the last address bad.
                if name.starts_with("bad-") {
                    let mut data = std::fs::read(path)?;
                    if name == "bad-address" {
                        data.remove(0);
                    } else {
                        let checksum = data.len() - blocks::TRAILER as usize;
                        data[checksum] ^= 1;
                    }
                    std::fs::write(path, data)?;
                }
                Ok(())
            },
        )?;
        index.blocks.insert(name.to_owned(), run);
    }
    drop(writer);
    let mut totals = BTreeMap::new();
    for (name, records) in [("cold", 1), ("warm", 3), ("hot", 4)]
        .into_iter()
        .map(|(name, count)| (name.to_owned(), count))
        .chain((0..MAX_CHATS - 2).map(|id| (format!("other-{id}"), 2)))
    {
        totals.insert(
            name,
            UsageTotals {
                records,
                ..UsageTotals::default()
            },
        );
    }
    let requests = |remaining, read_budget| {
        let mut observed = Vec::new();
        let mut hints = Hints {
            deadline: Instant::now() + Duration::from_secs(/*secs*/ 30),
            remaining,
            stopped: &|| false,
            request: |_: &File, offset, len: NonZeroU64| {
                observed.push((offset, len.get()));
                Err(rustix::io::Errno::IO)
            },
        };
        hints.chats(root, &index, &totals, read_budget);
        observed
    };
    // Four header bytes plus the thread and a one-byte payload. Consecutive
    // blocks in the second file form one range for the largest chat.
    let marker = (0, MARKER_BYTES);
    assert_eq!(
        requests(HINT_BUDGET, DIRECTORY_READ_BUDGET),
        [marker, (18, 8), marker, (0, 16), marker, (9, 9)]
    );
    assert_eq!(
        requests(2 * MARKER_BYTES + 11, DIRECTORY_READ_BUDGET),
        [marker, (18, 8), marker, (0, 3)]
    );
    assert!(requests(HINT_BUDGET, blocks::TRAILER).is_empty());

    // The full tree reads one span across the middle gap. A saved root
    // removes only its own block. Anything in the tail is already buffered.
    let first = &index.blocks["first"];
    let mut input = File::open(root.join("segments").join(&first.file))?;
    let bytes = first.data_bytes();
    let members = BTreeSet::from(["cold".to_owned(), "hot".to_owned()]);
    let keys = blocks::scope_keys("hot", Some(&members));
    let mut ranges = Vec::new();
    for tail in [blocks::TRAILER, blocks::directory_tail(bytes)] {
        let directory = blocks::read_directory(&mut input, bytes, tail, |_| Ok(()))?;
        for selected in [&keys[..], &keys[1..]] {
            directory.hint_ranges(bytes, selected, |range| {
                ranges.push(range);
                true
            })?;
        }
    }
    assert_eq!(ranges, [0..26, 0..9]);
    Ok(())
}

#[test]
fn suffix_hints_prioritize_recent_unique_files_with_a_small_budget() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    drop(storage::Writer::acquire(root)?.unwrap());
    for (name, bytes) in [
        ("latest-operation.parquet", 5),
        ("latest-index.parquet", 4),
        ("new-operation.parquet", 3),
        ("shared-index.parquet", 2),
        ("old-operation.parquet", 1),
    ] {
        let file = crate::storage_file::create_new(&root.join("segments").join(name))?;
        file.set_len(bytes)?;
    }

    let mut observed = Vec::new();
    let mut hints = Hints {
        deadline: Instant::now() + Duration::from_secs(/*secs*/ 30),
        remaining: HINT_BUDGET,
        stopped: &|| false,
        request: |file: &File, offset, len: NonZeroU64| {
            observed.push((file.metadata().unwrap().len(), offset, len.get()));
            Ok(())
        },
    };
    hints.suffix(
        root,
        [
            "latest-operation.parquet",
            "latest-index.parquet",
            "new-operation.parquet",
            "shared-index.parquet",
            "old-operation.parquet",
            "shared-index.parquet",
        ]
        .into_iter(),
        /*budget*/ 15,
    );
    assert_eq!(
        observed,
        [(5, 0, 5), (4, 0, 4), (3, 0, 3), (2, 0, 2), (1, 0, 1)]
    );
    Ok(())
}
