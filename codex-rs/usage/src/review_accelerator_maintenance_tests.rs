use pretty_assertions::assert_eq;

use super::*;
use crate::UsageJournal;
use crate::UsagePublisher;
use crate::review_accelerator::Selection;
use crate::review_compaction::tests::publish;
use crate::review_projection::load_review_projection;
use crate::review_storage::OPERATION_INDEX_COLUMNS;
use crate::review_storage::write_rows;

#[test]
fn small_operation_proofs_preserve_readers_and_reject_cross_group_collisions() -> Result<()> {
    for duplicate in [false, true] {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        let journal = UsageJournal::new(root.join("events.jsonl"));
        let mut publisher = UsagePublisher::open_at(root)?;
        publish(&journal, &mut publisher, /*index*/ 0)?;
        let manifest = crate::ManifestStore::new(root.join("manifest.json")).load()?;
        let mut descriptor = load_review_projection(root, &manifest)?.unwrap();
        let template = descriptor.partitions[0].clone();
        // Nine filters span two marker batches. The final immutable key
        // can collide with the first across batches, before the active tail.
        let current = 36;
        for partition in 1..=current {
            let mut part = template.clone();
            part.partition = partition;
            part.operation_index_file = format!("fixture-index-{partition}.parquet");
            let id = if duplicate && partition == current - 1 {
                0
            } else {
                partition
            };
            write_rows(
                root,
                &part.operation_index_file,
                &[serde_json::json!({
                    "operation_id": format!("operation-{id}"),
                    "first_sequence": partition * REVIEW_PARTITION_SIZE + 1
                })],
                OPERATION_INDEX_COLUMNS,
            )?;
            descriptor.partitions.push(part);
        }
        let mut writer = Writer::acquire(root)?.unwrap();
        let mut index = Index::default();
        let parts = &descriptor.partitions;
        for end in (4..parts.len()).step_by(4) {
            let plan = index.refresh_operation_proofs(
                &mut writer,
                &parts[..end],
                current,
                Instant::now(),
                PASS,
            );
            assert!(!plan.pending);
        }
        writer.publish(&mut index)?;
        let previous = storage::load(root).unwrap();
        assert_eq!(previous.operation_proofs.len(), 9);
        let selection = |index: &Index| Selection {
            operation_proofs: index.operation_proofs.clone(),
            ..Selection::default()
        };
        let old = selection(&previous);
        let pinned = old.operation_filter(root, &descriptor).unwrap();
        let mut expected = (0..=current)
            .filter(|&id| !duplicate || id != current - 1)
            .map(|id| format!("operation-{id}"))
            .collect::<Vec<_>>();
        // Repeated probes must preserve both positions for exact lookup.
        expected.push("operation-0".into());
        let verify = |selected: &Selection| {
            let mut ids = expected.clone();
            ids.push("absent".into());
            selected
                .operation_filter(root, &descriptor)
                .unwrap()
                .retain_candidates(&mut ids);
            assert_eq!(ids, expected);
        };
        let mut merge = |deadline| {
            let plan =
                index.refresh_operation_proofs(&mut writer, parts, current, Instant::now(), PASS);
            assert!(!plan.pending);
            plan.coalesce(&mut index, &mut writer, parts, current, deadline)
        };
        merge(Instant::now())?;
        assert_eq!(
            storage::digest(&storage::load(root).unwrap())?,
            storage::digest(&previous)?
        );
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| verify(&old));
            let result = merge(Instant::now() + PASS);
            reader.join().unwrap();
            result
        })?;
        let published = storage::load(root).unwrap();
        verify(&selection(&published));
        // The old reader still owns nine disjoint groups. Even a matching
        // hash in the last batch must participate in exact duplicate checks.
        let mut routes = (0..4).collect::<std::collections::BTreeSet<u64>>();
        if duplicate {
            routes.extend(32..36);
        }
        let mut references = vec!["operation-0".into()];
        assert_eq!(pinned.candidate_partitions(&mut references), Some(routes));
        let mut tail = vec![format!("operation-{current}")];
        assert_eq!(
            pinned.candidate_partitions(&mut tail),
            Some(std::collections::BTreeSet::from([current]))
        );
        let mut ids = expected.clone();
        ids.push("absent".into());
        pinned.retain_candidates(&mut ids);
        assert_eq!(ids, expected);
        if duplicate {
            assert_eq!(storage::digest(&published)?, storage::digest(&previous)?);
            continue;
        }
        assert_eq!(published.operation_proofs.len(), 1);
        let mut sources = parts[..current as usize]
            .iter()
            .map(|p| p.operation_index_file.clone())
            .collect::<Vec<_>>();
        sources.sort_unstable();
        let run = &published.operation_proofs[0].filter;
        assert_eq!(run.sources(root)?, sources);
        let old_path = segment_path(root, &previous.operation_proofs[0].filter.file)?;
        assert!(old_path.exists());
        drop(pinned);
        writer.sweep(&published)?;
        assert!(!old_path.exists());

        // Even a same-length edit with the original stamp must fail the
        // digest check when the locked marker supplies the source list.
        let marker = root.join("clustered-review").join(&run.file);
        let times = std::fs::FileTimes::new().set_modified(marker.metadata()?.modified()?);
        let mut bytes = std::fs::read(&marker)?;
        let last_suffix = bytes.len() - 3;
        bytes[last_suffix] ^= 1;
        std::fs::write(&marker, bytes)?;
        File::options().write(true).open(marker)?.set_times(times)?;
        assert!(run.pin(root).is_some());
        assert!(
            selection(&published)
                .operation_filter(root, &descriptor)
                .is_none()
        );
    }
    Ok(())
}

#[test]
fn medium_merges_preserve_page_coverage_order_and_pinned_inputs() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root)?;
    publish(&journal, &mut publisher, /*index*/ 0)?;
    let reader = crate::UsageReader::open_at(root)?;
    let descriptor = load_review_projection(root, reader.manifest())?.unwrap();
    let mut writer = Writer::acquire(root)?.unwrap();
    let family = Family::Contributions;
    let quarter = family.max_rows() / MEDIUM_FAN_IN as u64;
    let first = MEDIUM_THRESHOLD - MEDIUM_FAN_IN - 2;
    let suffix = first + MEDIUM_FAN_IN;
    let mut index = Index {
        prefix: Some(Prefix {
            pages: vec!["committed-page".into()],
            last_rows: 1,
            tail: Vec::new(),
        }),
        ..Index::default()
    };
    let db =
        crate::duckdb_connection::open_read_in_memory(ReadBudget::Report).map_err(query_error)?;
    // Exactly four maximum-share appends between larger history and the
    // pending small suffix. Keep the fixture narrow and highly compressible.
    let recent_runs = 35;
    let recent_rows = 3 * quarter;
    for i in 0..MEDIUM_THRESHOLD {
        let count = if i < recent_runs {
            recent_rows
        } else if i < first {
            // Stay just beyond the medium merge limit for unqueried history.
            quarter + 1
        } else if i < suffix {
            quarter
        } else {
            1
        };
        let timestamp = (MEDIUM_THRESHOLD - i) as i64;
        let run = writer.write_run(
            storage::Contents::Parquet,
            &mut [format!("source-{i:03}.parquet")],
            count,
            timestamp,
            timestamp,
            |path| {
                let path = quoted(&path.to_string_lossy());
                db.execute_batch(&format!(
                    "COPY (SELECT true has_measurement, 'thread' thread_id,
                        {timestamp}::BIGINT observed_at_ms FROM range({count}))
                     TO {path} (FORMAT PARQUET, COMPRESSION ZSTD)"
                ))
                .map_err(query_error)?;
                Ok(())
            },
        )?;
        index.contributions.push(run);
    }

    assert!(merge_inputs(&index.contributions[..MEDIUM_THRESHOLD - 1], family).is_none());
    let mut blocked = index.contributions.clone();
    blocked[first].source_count = MAX_SOURCES / MEDIUM_FAN_IN + 1;
    assert!(merge_inputs(&blocked, family).is_none());
    blocked[first] = writer.write_run(
        storage::Contents::Parquet,
        &mut ["oversized.parquet".into()],
        quarter,
        /*first*/ 1,
        /*last*/ 1,
        |path| {
            crate::storage_file::create_new(path)?
                .set_len(family.batch_bytes() / MEDIUM_FAN_IN as u64 + 1)?;
            Ok(())
        },
    )?;
    assert!(merge_inputs(&blocked, family).is_none());

    writer.publish(&mut index)?;
    let previous = storage::load(root).unwrap();
    let old = &previous.contributions[first];
    let pin = old.pin(root).unwrap();
    let old_path = segment_path(root, &old.file)?;
    let mut builder = Builder {
        writer,
        index,
        connection: Some(db),
        started: Instant::now(),
        covered: HashSet::new(),
        publication: Publication::OnCompletion { staged: 0 },
    };
    assert!(!builder.coalesce(family)?);
    assert_eq!(
        storage::digest(&storage::load(root).unwrap())?,
        storage::digest(&previous)?
    );
    builder.checkpoint()?;
    let published = storage::load(root).unwrap();
    let runs = &published.contributions;
    assert!(merge_inputs(runs, family).is_none());
    let merged = &runs[first];
    // The full page commitment, large history and trailing small runs
    // must be unchanged in the published generation.
    let mut expected = previous;
    expected
        .contributions
        .splice(first..suffix, [merged.clone()]);
    assert_eq!(storage::digest(&published)?, storage::digest(&expected)?);
    let sources = (first..suffix)
        .map(|i| format!("source-{i:03}.parquet"))
        .collect::<Vec<_>>();
    assert_eq!(merged.sources(root)?, sources);
    assert_eq!(
        (merged.rows, merged.first, merged.last),
        (family.max_rows(), 3, 6)
    );
    let path = quoted(&segment_path(root, &merged.file)?.to_string_lossy());
    let misplaced: u64 = builder
        .connection
        .as_ref()
        .unwrap()
        .query_row(
            &format!(
                "SELECT count(*) FROM read_parquet({path}, file_row_number=true)
                  WHERE observed_at_ms != 3 + file_row_number // {quarter}"
            ),
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    assert_eq!(misplaced, 0);
    drop(builder.connection.take());
    builder.writer.sweep(&published)?;
    assert_eq!(rows(&old_path)?, quarter);
    drop(pin);
    builder.writer.sweep(&published)?;
    assert!(!old_path.exists());
    // Build the optional blocks across passes, as a growing index would.
    // A pass with no spare time must retain previously completed blocks.
    let mut recent = published;
    let history = std::mem::take(&mut recent.contributions);
    for append in history.chunks(FAN_IN) {
        recent.contributions.extend_from_slice(append);
        let before = storage::digest(&recent)?;
        recent.refresh_observation_times(&mut builder.writer, Instant::now())?;
        assert_eq!(storage::digest(&recent)?, before);
        recent.refresh_observation_times(&mut builder.writer, Instant::now() + PASS)?;
        assert_eq!(recent.observation_times.len(), recent.contributions.len());
    }
    // Every nontrivial run, including the full merge, must save space
    // even after directory and checksum overhead. The two one-row runs
    // are intentionally too small to compress.
    for block in recent.observation_times.values() {
        assert!(block.data_bytes() <= 4 << 20);
        if block.rows > 1 {
            let raw = block.rows * size_of::<i64>() as u64;
            assert!(block.data_bytes() < raw);
        }
    }
    // Keep the 35 queried files intact. Charge the older, unused files at
    // their 4 MiB limit to exercise pressure even with compressible data.
    for run in recent
        .observation_times
        .values_mut()
        .filter(|run| run.last <= (MEDIUM_THRESHOLD - recent_runs) as i64)
    {
        *run = builder.writer.write_run(
            storage::Contents::Blocks,
            &mut run.sources(root)?,
            run.rows,
            run.first,
            run.last,
            |path| {
                crate::storage_file::create_new(path)?.set_len(4 << 20)?;
                Ok(())
            },
        )?;
    }
    recent.refresh_observation_times(&mut builder.writer, Instant::now() + PASS)?;
    let slots = recent.observation_times.len();
    assert!((recent_runs..first).contains(&slots));
    let bytes = recent
        .observation_times
        .values()
        .map(Run::data_bytes)
        .sum::<u64>();
    assert!(bytes <= 128 << 20);
    let covered = recent
        .observation_times
        .values()
        .map(|run| run.last)
        .collect::<HashSet<_>>();
    let newest = recent.contributions[..slots]
        .iter()
        .map(|run| run.last)
        .collect::<HashSet<_>>();
    assert_eq!(covered, newest);
    builder.writer.publish(&mut recent)?;
    builder.writer.sweep(&recent)?;
    let saved = storage::digest(&recent)?;
    let mut recent = storage::load(root).unwrap();
    assert_eq!(storage::digest(&recent)?, saved);
    let outputs = || std::fs::read_dir(root.join("clustered-review")).map(Iterator::count);
    let before = outputs()?;
    recent.refresh_observation_times(&mut builder.writer, Instant::now() + PASS)?;
    assert_eq!(storage::digest(&recent)?, saved);
    assert_eq!(outputs()?, before);

    // At exactly 128 MiB of data, the source markers put the index over
    // budget. Reject just that optional set on reopen, keeping every source.
    let mut excessive = recent.clone();
    let extra = &recent.contributions[slots];
    let padding = (128 << 20) - bytes;
    assert!((1..=4 << 20).contains(&padding));
    let block = builder.writer.write_run(
        storage::Contents::Blocks,
        &mut [extra.file.clone()],
        extra.rows,
        extra.first,
        extra.last,
        |path| {
            crate::storage_file::create_new(path)?.set_len(padding)?;
            Ok(())
        },
    )?;
    excessive.observation_times.insert("extra".into(), block);
    builder.writer.publish(&mut excessive)?;
    let reopened = storage::load(root).unwrap();
    assert!(reopened.observation_times.is_empty());
    assert_eq!(
        storage::digest(&reopened.contributions)?,
        storage::digest(&recent.contributions)?
    );
    builder.writer.publish(&mut recent)?;
    builder.writer.sweep(&recent)?;

    // The clipped prefix exceeds the 4M-row Parquet count budget, but
    // all 35 runs have a verified timestamp block for this chat.
    let pages = recent.prefix.as_ref().unwrap().pages.clone();
    let filter = crate::UsageFilter::default().for_thread("thread");
    let tree = crate::UsageFilter::default().for_threads(["thread".into(), "absent".into()]);
    let range = crate::TimeRange::from_millis(
        (MEDIUM_THRESHOLD - recent_runs + 1) as i64,
        (MEDIUM_THRESHOLD + 1) as i64,
    )?;
    let selected = recent
        .select(root, &descriptor, &pages, range, &filter)
        .unwrap();
    assert_eq!(selected.contributions.len(), recent_runs);
    assert!(!selected.can_project_count);
    let db =
        crate::duckdb_connection::open_read_in_memory(ReadBudget::Report).map_err(query_error)?;
    let count = |filter: &crate::UsageFilter| {
        crate::report_query::count_window_records(
            &reader,
            range,
            filter,
            &selected,
            Some((&db, &selected.contributions)),
        )
    };
    for scope in [&filter, &tree] {
        assert_eq!(count(scope)?, Some(recent_runs as u64 * recent_rows));
    }
    // Losing a block must not authorize a scan of the oversized prefix.
    let block = &selected.observation_times[selected.contributions.last().unwrap()];
    std::fs::write(segment_path(root, &block.file)?, b"damaged")?;
    for scope in [&filter, &tree] {
        assert_eq!(count(scope)?, None);
    }
    Ok(())
}
