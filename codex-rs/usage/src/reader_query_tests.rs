//! Reference the full published raw index without generation pruning.

use super::*;
use crate::RecordKind;
use crate::UsageRecord;
use pretty_assertions::assert_eq;

pub(crate) fn full_index_totals(
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
) -> Result<UsageTotals> {
    let connection = crate::duckdb_connection::open_in_memory().map_err(query_error)?;
    let memberships = if reader.manifest.membership_files.is_empty() {
        reader.manifest.membership_file.as_slice()
    } else {
        &reader.manifest.membership_files
    };
    let files = if memberships.is_empty() {
        reader.manifest.segment_files.clone()
    } else {
        indexed_files(&connection, reader, range, filter, memberships)?
    };
    let query = SnapshotQuery::from_files(connection, reader, range, filter, &files)?;
    query.totals()
}

pub(crate) fn assert_generation_bounds(reader: &UsageReader) -> Result<()> {
    let connection = crate::duckdb_connection::open_in_memory().map_err(query_error)?;
    for file in &reader.manifest.membership_files {
        let Some(bound) = crate::detail_retention::file_generation(file, "membership-") else {
            continue;
        };
        let source = parquet_source(
            &reader.root.join("segments"),
            std::slice::from_ref(file),
            &[("segment_file", "VARCHAR")],
        )?;
        let mut statement = connection
            .prepare(&format!("SELECT DISTINCT segment_file FROM ({source})"))
            .map_err(query_error)?;
        for row in statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(query_error)?
        {
            if let Some(origin) =
                crate::detail_retention::file_generation(&row.map_err(query_error)?, "segment-")
            {
                assert!(
                    origin <= bound,
                    "membership upper bound precedes a referenced raw origin"
                );
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "read-only reference check against an explicitly selected private usage snapshot"]
fn real_window_matches_the_full_raw_index() -> Result<()> {
    let input: serde_json::Value = serde_json::from_slice(&std::fs::read(
        std::env::var_os("USAGE_WINDOW_PROBE_INPUT").expect("private probe input"),
    )?)?;
    let reader = UsageReader::open(std::path::PathBuf::from(
        input["codex_home"].as_str().expect("home"),
    ))?;
    let range = TimeRange::from_millis(
        input["start_ms"].as_i64().expect("start"),
        input["end_ms"].as_i64().expect("end"),
    )?;
    let filter =
        UsageFilter::default().for_repository(input["repository_id"].as_str().expect("scope"));
    let request = std::time::Instant::now();
    let window = reader.prepare_window(range, &filter)?;
    let summary = window.summary()?;
    let _ = window.performance_review()?;
    let _ = window.bound_work_effort(&Default::default())?;
    let prepared_ms = request.elapsed().as_millis();
    let prepared_peak = peak_rss_kib();
    eprintln!(
        "{}",
        serde_json::json!({"phase":"prepared_request","elapsed_ms":prepared_ms,"peak_rss_kib":prepared_peak})
    );
    let started = std::time::Instant::now();
    let actual = reader.totals(range, &filter)?;
    let selected_index_ms = started.elapsed().as_millis();
    let selected_peak = peak_rss_kib();
    eprintln!(
        "{}",
        serde_json::json!({"phase":"raw_fallback","elapsed_ms":selected_index_ms,
        "request_upper_bound_ms":prepared_ms+selected_index_ms,"peak_rss_kib":selected_peak})
    );
    let started = std::time::Instant::now();
    let expected = full_index_totals(&reader, range, &filter)?;
    let full_index_ms = started.elapsed().as_millis();
    pretty_assertions::assert_eq!(actual, expected);
    pretty_assertions::assert_eq!(
        serde_json::json!([
            summary["inputTokens"],
            summary["cachedInputTokens"],
            summary["outputTokens"],
            summary["reasoningOutputTokens"],
            summary["records"]
        ]),
        serde_json::json!([
            expected.input_tokens,
            expected.cached_input_tokens,
            expected.output_tokens,
            expected.reasoning_output_tokens,
            expected.records
        ])
    );
    eprintln!(
        "{}",
        serde_json::json!({"phase":"same_pin_full_index_reference","full_index_ms":full_index_ms,
            "selected_index_ms":selected_index_ms,"prepared_request_ms":prepared_ms,
            "fallback_request_upper_bound_ms":prepared_ms+selected_index_ms,
            "prepared_peak_rss_kib":prepared_peak,"fallback_peak_rss_kib":selected_peak,
            "full_index_peak_rss_kib":peak_rss_kib(),"equal":true,"summary_components_equal":true})
    );
    assert!(
        prepared_ms + selected_index_ms <= 30_000,
        "existing 30-second consumer budget exceeded"
    );
    Ok(())
}

fn peak_rss_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find(|line| line.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

#[test]
fn opaque_raw_and_membership_names_keep_the_full_index_conservative() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let mut store = crate::UsageStore::open(home.path())?;
    for hour in 0..6 {
        store.append_record(
            crate::UsageRecord::new_millis(
                format!("old-{hour}"),
                hour * 3_600_000,
                /*input_tokens*/ 1,
                /*output_tokens*/ 0,
            )
            .with_repository("repo-a"),
        )?;
    }
    let limits = crate::JournalReadLimits {
        max_bytes: 1024 * 1024,
        max_entries: 64,
    };
    crate::UsagePublisher::open_at(&root)?.publish_batch(limits)?;
    store.append_record(
        crate::UsageRecord::new_millis(
            "selected",
            10 * 3_600_000 + 1_000,
            /*input_tokens*/ 7,
            /*output_tokens*/ 2,
        )
        .with_repository("repo-a"),
    )?;
    crate::UsagePublisher::open_at(&root)?.publish_batch(limits)?;
    store.append_record(
        crate::UsageRecord::new_millis(
            "other",
            10 * 3_600_000 + 1_000,
            /*input_tokens*/ 13,
            /*output_tokens*/ 3,
        )
        .with_repository("repo-b"),
    )?;
    crate::UsagePublisher::open_at(&root)?.publish_batch(limits)?;
    let manifest_store = crate::ManifestStore::new(root.join("manifest.json"));
    let normal = manifest_store.load()?;
    let raw = normal
        .segment_files
        .iter()
        .find(|file| crate::detail_retention::file_generation(file, "segment-") == Some(2))
        .expect("selected batch")
        .clone();
    let membership = normal
        .membership_files
        .iter()
        .find(|file| crate::detail_retention::file_generation(file, "membership-") == Some(2))
        .expect("selected index")
        .clone();
    let directory = root.join("segments");
    std::fs::copy(
        directory.join(&raw),
        directory.join("legacy-opaque.parquet"),
    )?;
    let connection = crate::duckdb_connection::open_in_memory().map_err(query_error)?;
    let source = parquet_source(
        &directory,
        std::slice::from_ref(&membership),
        &[
            ("dimension_kind", "VARCHAR"),
            ("dimension_id", "VARCHAR"),
            ("hour_start", "BIGINT"),
            ("segment_file", "VARCHAR"),
        ],
    )?;
    let replacement = "membership-00000000000000000002_legacy.parquet";
    crate::review_storage::write_query(
        &connection,
        &root,
        replacement,
        &format!("SELECT * REPLACE ('legacy-opaque.parquet' AS segment_file) FROM ({source})"),
    )?;
    let mut legacy = normal.clone();
    for file in &mut legacy.segment_files {
        if *file == raw {
            *file = "legacy-opaque.parquet".into();
        }
    }
    for file in &mut legacy.membership_files {
        if *file == membership {
            *file = replacement.into();
        }
    }
    manifest_store.save(&legacy)?;
    let range = TimeRange::from_millis(10 * 3_600_000, 11 * 3_600_000)?;
    let filter = UsageFilter::default().for_repository("repo-a");
    let expected = UsageTotals {
        input_tokens: 7,
        output_tokens: 2,
        records: 1,
        ..Default::default()
    };
    let reader = UsageReader::open(home.path())?;
    pretty_assertions::assert_eq!(reader.totals(range, &filter)?, expected);
    pretty_assertions::assert_eq!(full_index_totals(&reader, range, &filter)?, expected);
    std::fs::copy(
        directory.join(&membership),
        directory.join("membership-opaque.parquet"),
    )?;
    let mut legacy = normal;
    for file in &mut legacy.membership_files {
        if *file == membership {
            *file = "membership-opaque.parquet".into();
        }
    }
    manifest_store.save(&legacy)?;
    let reader = UsageReader::open(home.path())?;
    pretty_assertions::assert_eq!(reader.totals(range, &filter)?, expected);
    pretty_assertions::assert_eq!(full_index_totals(&reader, range, &filter)?, expected);
    Ok(())
}

#[test]
fn abandoned_reads_interrupt_duckdb_and_release_the_blocking_thread() {
    use std::sync::mpsc;
    use std::time::Duration;
    let (guard, skipped) = crate::cancellable_read::<()>(|| panic!("cancelled before scheduling"));
    drop(guard);
    assert!(skipped().is_none());

    let (ready, waiting) = mpsc::channel();
    let (sender, completed) = mpsc::channel();
    let (guard, read) = crate::cancellable_read(move || {
        let connection = crate::duckdb_connection::open_read_in_memory(ReadBudget::Raw).unwrap();
        let _registration = crate::read_cancel::register(&connection).unwrap();
        let blocking_scan = |db: &duckdb::Connection| -> Result<()> {
            let mut query = db
                .prepare("SELECT count(*) FROM range(10000000) a, range(1000000) b")
                .unwrap();
            ready.send(()).unwrap();
            let error = query
                .execute([])
                .expect_err("native scan should be interrupted");
            assert!(crate::read_cancel::check().is_err());
            let error = error.to_string();
            assert!(error.to_ascii_lowercase().contains("interrupt"), "{error}");
            Ok(())
        };
        // Both readers are in-flight when cancelled. Even an apparent
        // success from the interrupted count cannot authorize a fresh scan.
        crate::report_query::read_with_count(
            &connection,
            || {
                blocking_scan(&connection)?;
                Ok((true, Some(1)))
            },
            |worker, admission| {
                blocking_scan(worker)?;
                let result = admission.wait();
                assert!(result.is_err());
                result
            },
        )
        .expect_err("cancellation must prevent publication")
    });
    let worker = std::thread::spawn(move || {
        let result = read();
        // Reusing the blocking thread must not cancel the next read.
        crate::read_cancel::check().unwrap();
        sender.send(result).unwrap();
    });
    for _ in 0..2 {
        waiting.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    assert!(matches!(
        completed.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    drop(guard);
    let error = completed
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();
    worker.join().unwrap();
    assert!(
        error.to_string().contains("usage read cancelled"),
        "{error}"
    );
}

#[test]
fn raw_pages_merge_entity_states_corrections_and_late_tail_across_batches() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut writer = crate::UsageStore::open(home.path())?;
    let mut expected = Vec::new();
    for hour in 0..132 {
        let mut row = UsageRecord::new_millis(
            format!("record-{hour}"),
            hour * 3_600_000 + 5,
            /*input_tokens*/ 2,
            /*output_tokens*/ 3,
        )
        .with_repository(if hour % 2 == 0 { "a" } else { "b" })
        .with_operation(format!("span-{}", hour % 3));
        row.event = Some("activity_span_updated".into());
        row.heartbeat_count = Some(hour as u64);
        writer.append_record(row.clone())?;
        expected.push(row);
    }
    let published =
        crate::UsagePublisher::open_at(writer.root())?.publish_batch(crate::JournalReadLimits {
            max_bytes: 1024 * 1024,
            max_entries: 150,
        })?;
    assert!(published.segment_files.len() > crate::review_storage::MAX_PARQUET_FILES);
    let pinned = UsageReader::open(home.path())?;
    let mut later = expected[129].clone();
    later.id = "ends'late".into();
    later.heartbeat_count = Some(999);
    writer.append_record(later.clone())?;
    let earlier = UsageRecord::new_millis(
        "before'everything",
        /*observed_at_ms*/ 1,
        /*input_tokens*/ 9,
        /*output_tokens*/ 4,
    )
    .with_repository("b");
    writer.append_record(earlier.clone())?;
    let adjust = crate::UsageCorrection::new(
        "late-change",
        "record-0",
        /*observed_at*/ 700_000,
        /*input_tokens_delta*/ -1,
        /*output_tokens_delta*/ 4,
        "corrected",
    );
    writer.append_correction(adjust.clone())?;
    writer.append_correction(adjust)?;
    let reader = UsageReader::open(home.path())?;
    let filter = UsageFilter::default();
    let all = TimeRange::all();
    let states = RecordKind::ActivitySpans;
    let first = reader.page(all, &filter, states, /*after*/ None, /*limit*/ 1)?;
    assert_eq!(first.records, vec![later]);
    let next = reader.page(all, &filter, states, first.next.as_ref(), /*limit*/ 2)?;
    assert_eq!(next.records, expected[130..]);
    assert_eq!(next.next, None);
    assert_eq!(
        pinned
            .page(all, &filter, states, /*after*/ None, /*limit*/ 3)?
            .records,
        expected[129..]
    );
    assert_eq!(
        reader
            .page(
                all,
                &filter,
                RecordKind::All,
                /*after*/ None,
                /*limit*/ 2
            )?
            .records,
        vec![earlier, expected[0].clone()]
    );
    let rows = reader.repositories(all, &filter, /*after*/ None, /*limit*/ 1)?;
    let a = UsageTotals {
        records: 66,
        input_tokens: 131,
        output_tokens: 202,
        ..Default::default()
    };
    let b = UsageTotals {
        records: 68,
        input_tokens: 143,
        output_tokens: 205,
        ..Default::default()
    };
    assert_eq!(
        rows.iter()
            .map(|r| (r.id.as_str(), r.totals.clone()))
            .collect::<Vec<_>>(),
        vec![("a", a.clone()), ("b", b.clone())]
    );
    assert_eq!(
        reader.repositories(all, &filter, Some("a"), /*limit*/ 1)?[0].totals,
        b
    );
    assert_eq!(
        reader.totals(all, &UsageFilter::default().for_repository("a"))?,
        a
    );
    assert_eq!(
        reader.totals(all, &filter)?,
        UsageTotals {
            records: 134,
            input_tokens: 274,
            output_tokens: 407,
            ..Default::default()
        }
    );

    // An unindexed snapshot can repeat an ID in a later shard. A narrower
    // schema must not change its winner or count its tokens a second time.
    let mut unindexed = reader;
    let connection = crate::duckdb_connection::open_in_memory().map_err(query_error)?;
    let first_file = &published.segment_files[0];
    let source = parquet_source(
        &unindexed.root.join("segments"),
        std::slice::from_ref(first_file),
        RECORD_COLUMNS,
    )?;
    let legacy = "duplicate.parquet";
    crate::review_storage::write_query(
        &connection,
        &unindexed.root,
        legacy,
        &format!(
            "SELECT * EXCLUDE(context_size,cost_provenance,actual_billing_micros) REPLACE (999::UBIGINT AS input_tokens) FROM ({source})"
        ),
    )?;
    let manifest = std::sync::Arc::make_mut(&mut unindexed.manifest);
    manifest.id_index_file = None;
    manifest.segment_files.push(legacy.into());
    let digest = |page: Vec<crate::RepositoryUsage>| {
        page.into_iter()
            .map(|r| {
                (
                    r.id,
                    r.first_observed_at_ms,
                    r.last_observed_at_ms,
                    r.totals,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        digest(unindexed.repositories(all, &filter, /*after*/ None, /*limit*/ 1)?),
        digest(rows)
    );
    let state_page = unindexed.page(all, &filter, states, /*after*/ None, /*limit*/ 1)?;
    assert_eq!(
        (state_page.records, state_page.next),
        (first.records, first.next)
    );
    assert_eq!(
        unindexed
            .page(
                all,
                &filter,
                RecordKind::All,
                /*after*/ None,
                /*limit*/ 2
            )?
            .records[1],
        expected[0]
    );
    Ok(())
}

#[test]
fn an_evicted_entity_is_replayed_with_its_earliest_and_latest_states() -> Result<()> {
    // Model a few large keys without allocating a multi-megabyte fixture.
    let mut pages = Vec::new();
    key_windows(
        |window| {
            for (id, value) in [("c", 2), ("a", 3), ("b", 9), ("c", 5), ("b", 7), ("a", 4)] {
                window.insert(id.to_owned(), value, 5 * 1024 * 1024, |old, new| old < new);
            }
            Ok(())
        },
        |winners| {
            pages.push(
                winners
                    .into_iter()
                    .map(|(key, (value, _))| (key, value))
                    .collect::<Vec<_>>(),
            );
            Ok(())
        },
    )?;
    assert_eq!(
        pages,
        vec![
            vec![("a".to_string(), 4)],
            vec![("b".to_string(), 9)],
            vec![("c".to_string(), 5)]
        ]
    );
    Ok(())
}
