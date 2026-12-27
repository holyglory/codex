use std::collections::BTreeSet;
use std::fs;

use pretty_assertions::assert_eq;
use tempfile::tempdir;

use super::*;
use crate::JournalPayload;
use crate::JournalReadLimits;
use crate::ManifestStore;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageJournal;
use crate::UsageOutcome;
use crate::UsagePublisher;
use crate::review_counts::ReviewCountScope;
use crate::review_counts::ReviewCounts;
use crate::review_counts::read_review_counts;
use crate::review_index::select_review_contribution_files;
use crate::review_index::select_review_files;
use crate::review_storage::query_error;

fn limits() -> JournalReadLimits {
    JournalReadLimits {
        max_bytes: 16 * 1024 * 1024,
        max_entries: REVIEW_PARTITION_SIZE as usize,
    }
}

fn started(operation: &str, kind: &str, at_ms: i64) -> UsageRecord {
    let mut record = UsageRecord::new_millis(
        format!("{operation}:started"),
        at_ms,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_operation(operation)
    .with_account("account-a")
    .with_thread("thread-a")
    .with_repository("repository-a");
    record.event = Some(format!("{kind}_started"));
    record.started_at_ms = Some(at_ms);
    record.phase = Some("implementation".into());
    record.activity = Some("coding".into());
    record.classification = Some("agent_declared".into());
    record.coverage = Some("capture_started".into());
    record
}

fn finished(start: &UsageRecord, at_ms: i64, duration_ms: u64) -> UsageRecord {
    let mut record = start.clone();
    record.id = format!(
        "{}:finished",
        start.operation_id.as_deref().expect("operation")
    );
    record.observed_at = at_ms.div_euclid(1_000);
    record.observed_at_ms = Some(at_ms);
    record.ended_at_ms = Some(at_ms);
    record.duration_ms = Some(duration_ms);
    record.outcome = Some(UsageOutcome::Completed);
    record.coverage = Some("recorded".into());
    record.event = start
        .event
        .as_ref()
        .map(|event| event.replace("_started", "_finished"));
    record
}

fn all_operations(root: &Path, descriptor: &ReviewProjectionDescriptor) -> Vec<ReviewOperation> {
    if descriptor.partitions.is_empty() {
        return Vec::new();
    }
    let connection = crate::duckdb_connection::open_in_memory().expect("connection");
    let source = parquet_source(
        root,
        &descriptor
            .partitions
            .iter()
            .map(|partition| partition.file.clone())
            .collect::<Vec<_>>(),
    )
    .expect("current files");
    query_rows_with_provenance(
        &connection,
        &format!("SELECT * FROM {source} ORDER BY operation_id"),
        REVIEW_PARTITION_SIZE as usize,
    )
    .expect("persisted operation states")
}

fn descriptor(root: &Path, manifest: &UsageManifest) -> ReviewProjectionDescriptor {
    load_review_projection(root, manifest)
        .expect("descriptor metadata")
        .expect("published projection")
}

fn assert_private_projection(root: &Path, manifest: &UsageManifest) {
    let descriptor = descriptor(root, manifest);
    let mut files = vec![
        manifest
            .review_projection_file
            .as_ref()
            .expect("descriptor file")
            .clone(),
    ];
    if let Some(file) = &descriptor.operation_id_index_file {
        files.push(file.clone());
        for entry in operation_id_index::load(root, &descriptor)
            .expect("operation index")
            .expect("indexed projection")
            .runs
        {
            files.extend([entry.run.data_file, entry.run.fence_file]);
            files.extend(entry.run.bloom_file);
        }
    }
    for partition in descriptor.partitions {
        files.extend([
            partition.file,
            partition.membership_file,
            partition.operation_index_file,
        ]);
    }
    for fragment in descriptor.contribution_fragments {
        files.extend([fragment.file, fragment.membership_file]);
    }
    files.extend(descriptor.classification_files);
    files.extend(descriptor.counts_file);
    for file in files {
        codex_private_storage::verify_private_file(&root.join("segments").join(file))
            .expect("private immutable review file");
    }
}

#[test]
fn provider_total_coverage_uses_either_identity_and_preserves_scoped_unknowns() -> Result<()> {
    const HOUR: i64 = 3_600_000;
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut facts = Vec::new();
    for (id, response, kind) in [
        ("direct", Some("direct-response"), "model_request"),
        ("response", Some("known-response"), "model_request"),
        ("both", Some("both-response"), "model_request"),
        ("zero", None, "model_request"),
        ("null-total", Some("null-total-response"), "model_request"),
        ("missing", None, "model_request"),
        ("other-account", None, "model_request"),
        ("other-thread", None, "model_request"),
        ("outside-window", None, "model_request"),
        ("tool", Some("ambiguous-response"), "tool"),
        ("other-tool", Some("ambiguous-response"), "tool"),
    ] {
        let mut begin = started(id, kind, /*at_ms*/ 1000);
        begin.response_id = response.map(str::to_owned);
        facts.extend([
            begin.clone(),
            finished(&begin, /*at_ms*/ 2000, /*duration_ms*/ 1000),
        ]);
    }
    for (id, operation, response, total, account, thread, at) in [
        (
            "direct-total",
            Some("direct"),
            Some("known-response"),
            Some(7),
            "account-a",
            "thread-a",
            1500,
        ),
        (
            "response-total",
            Some("provider-alias"),
            Some("known-response"),
            Some(8),
            "account-a",
            "thread-a",
            1500,
        ),
        (
            "both-total",
            Some("both"),
            Some("both-response"),
            Some(9),
            "account-a",
            "thread-a",
            1500,
        ),
        (
            "both-duplicate",
            Some("both"),
            Some("both-response"),
            Some(9),
            "account-a",
            "thread-a",
            1500,
        ),
        (
            "zero-total",
            Some("zero"),
            None,
            Some(0),
            "account-a",
            "thread-a",
            1500,
        ),
        (
            "null-total-fact",
            Some("null-total"),
            Some("null-total-response"),
            None,
            "account-a",
            "thread-a",
            1500,
        ),
        (
            "orphan-total",
            None,
            Some("ambiguous-response"),
            Some(11),
            "account-a",
            "thread-a",
            1500,
        ),
        (
            "other-account-total",
            Some("other-account"),
            None,
            Some(12),
            "account-b",
            "thread-a",
            1500,
        ),
        (
            "other-thread-total",
            Some("other-thread"),
            None,
            Some(13),
            "account-a",
            "thread-b",
            1500,
        ),
        (
            "outside-window-total",
            Some("outside-window"),
            None,
            Some(14),
            "account-a",
            "thread-a",
            2500,
        ),
    ] {
        let mut token =
            UsageRecord::new_millis(id, at, /*input_tokens*/ 0, /*output_tokens*/ 0)
                .with_account(account)
                .with_thread(thread)
                .with_repository("repository-a");
        token.operation_id = operation.map(str::to_owned);
        token.response_id = response.map(str::to_owned);
        token.provider_total_tokens = total;
        token.event = Some("token_observation".into());
        token.coverage = Some("recorded".into());
        facts.push(token);
    }
    let scoped = |id: &str, at: i64, input: u64| {
        UsageRecord::new_millis(id, at, input, /*output_tokens*/ 0)
            .with_account("account-a")
            .with_thread("thread-a")
            .with_repository("repository-a")
    };
    let mut zero =
        scoped("measured-zero", 2 * HOUR, /*input*/ 0).with_activity("unit_testing", "testing");
    zero.event = Some("token_observation".into());
    zero.provider_total_tokens = Some(0);
    facts.push(zero);
    // Component-only observations belong to the total, but do not change
    // the historical activity facet's event predicate.
    facts.push(scoped("component-only", 4 * HOUR, /*input*/ 3));
    let mut correction = scoped("reclassify-response", 5 * HOUR, /*input*/ 0)
        .with_operation("response")
        .with_activity("refactoring", "implementation");
    correction.event = Some("classification_correction".into());
    correction.classification = Some("agent_corrected".into());
    facts.push(correction);
    journal
        .append_batch(facts.into_iter().map(JournalPayload::Record).collect())
        .expect("capture identities");
    let range = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 2200).expect("window");
    let filter = UsageFilter::default()
        .for_account("account-a")
        .for_thread("thread-a")
        .for_repository("repository-a");
    for phase in ["journal-tail", "published"] {
        if phase == "published" {
            UsagePublisher::open_at(&root)
                .expect("publisher")
                .publish_batch(limits())
                .expect("publish fixture");
        }
        let reader = crate::UsageReader::open_at(&root).expect("reader");
        let report = reader
            .performance_review(range, &filter)
            .expect("public scoped review");
        assert_eq!(
            report["providerTokenHours"],
            serde_json::json!([
                {"startMs":0,"measuredTokens":44,"observationCount":7,"unknownObservations":1,
                 "phases":{"implementation":33}}
            ]),
            "{phase}"
        );
        assert_eq!(
            report["coverage"]["modelRequestsWithoutProviderTotal"],
            serde_json::json!(5),
            "{phase}"
        );
        let all = reader
            .performance_review(TimeRange::all(), &UsageFilter::default())
            .expect("global review");
        assert!(all.get("providerTokenHours").is_none());
        assert_eq!(
            all["coverage"]["modelRequestsWithoutProviderTotal"],
            serde_json::json!(2),
            "{phase}"
        );
        // Compare both the journal overlay and the indexed late lookup with
        // the independent small-window report. Conflicting identities still
        // cover model requests, but cannot supply a captured work assignment.
        // The operation ends exactly at the lower bound. It can supply
        // late work, but must not supply in-window activity.
        let late = TimeRange::from_millis(/*start_ms*/ 2000, /*end_ms*/ 2600)?;
        for (window, expected, links) in [
            (range, report, (2, 1, 0)),
            (late, reader.performance_review(late, &filter)?, (0, 0, 1)),
        ] {
            let query = crate::report_query::ReportQuery::with_connection(
                &reader,
                window,
                &filter,
                crate::duckdb_connection::open_read_in_memory(
                    crate::duckdb_connection::ReadBudget::Report,
                )
                .map_err(query_error)?,
                crate::report_query::Materialization::Background,
                Some(crate::global_review_cancel::GlobalReviewCancellation::for_store(&root)),
            )?;
            assert!(query.compressed_metrics);
            assert_eq!(
                reader.review_from_query(window, &filter, &query)?,
                expected,
                "{phase}"
            );
            let actual: (u64, u64, u64) = query.connection.query_row(
                &format!(
                    "SELECT count(*) FILTER (WHERE work_operation_id IS NULL),
                            count(*) FILTER (WHERE work_operation_id='response'
                                AND activity='refactoring' AND classification='agent_corrected'),
                            count(*) FILTER (WHERE work_operation_id='outside-window' AND activity='unknown')
                     FROM ({})",
                    query.work_measurements(),
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            ).map_err(query_error)?;
            assert_eq!(actual, links, "{phase}");
            if phase == "published" {
                // Every operation is in the first window. Even the unknown
                // provider alias needs no probe. The narrow window still
                // needs its one out-of-window operation.
                let counts: (u64, u64) = query
                    .connection
                    .query_row(
                        "SELECT (SELECT count(*) FROM work_operation_references),
                            (SELECT count(*) FROM work_operation_lookup)",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(query_error)?;
                assert_eq!(counts, if window == range { (0, 0) } else { (1, 1) });
            }
        }
    }
    let reader = crate::UsageReader::open_at(&root).expect("reader");
    let report = |from, to| {
        reader
            .performance_review(TimeRange::from_millis(from, to).expect("window"), &filter)
            .expect("bounded review")
    };
    let limit = 112 * 24 * HOUR;
    let sparse = serde_json::json!([
        {"startMs":0,"measuredTokens":58,"observationCount":8,"unknownObservations":1,"phases":{"implementation":47}},
        {"startMs":2*HOUR,"measuredTokens":0,"observationCount":1,"unknownObservations":0,"phases":{"testing":0}},
        {"startMs":4*HOUR,"measuredTokens":0,"observationCount":1,"unknownObservations":1}
    ]);
    assert_eq!(report(0, 4 * HOUR + 1)["providerTokenHours"], sparse);
    assert_eq!(report(0, limit)["providerTokenHours"], sparse);
    assert_eq!(
        report(HOUR, 2 * HOUR)["providerTokenHours"],
        serde_json::json!([])
    );
    assert!(report(0, limit + 1).get("providerTokenHours").is_none());
    assert!(report(1, limit).get("providerTokenHours").is_none());
    // The other thread has a token explicitly referring to an operation
    // owned by thread-a. Probe it alongside more than 256 unmatched aliases,
    // then make one of those aliases a real operation on the next frontier.
    let aliases = (0..300)
        .map(|index| {
            let mut token = scoped(&format!("alias-record-{index}"), 1_500, /*input*/ 1)
                .with_thread("thread-b")
                .with_operation(format!("alias-{index}"));
            token.event = Some("token_observation".into());
            JournalPayload::Record(token)
        })
        .collect();
    journal.append_batch(aliases)?;
    let other = UsageFilter::default().for_thread("thread-b");
    for (publish, expected) in [(false, (1, 0, 300)), (true, (1, 1, 299))] {
        if publish {
            journal.append_record(
                started("alias-299", "tool", /*at_ms*/ 1_000).with_thread("thread-b"),
            )?;
        }
        UsagePublisher::open_at(&root)?.publish_batch(limits())?;
        let reader = crate::UsageReader::open_at(&root)?;
        let query = crate::report_query::ReportQuery::with_connection(
            &reader,
            range,
            &other,
            crate::duckdb_connection::open_read_in_memory(
                crate::duckdb_connection::ReadBudget::Report,
            )
            .map_err(query_error)?,
            crate::report_query::Materialization::Background,
            Some(crate::global_review_cancel::GlobalReviewCancellation::for_store(&root)),
        )?;
        assert_eq!(
            reader.review_from_query(range, &other, &query)?,
            reader.performance_review(range, &other)?
        );
        let actual: (u64, u64, u64) = query.connection.query_row(
            &format!(
                "SELECT count(*) FILTER (WHERE work_operation_id='other-thread' AND activity='unknown'),
                        count(*) FILTER (WHERE work_operation_id='alias-299' AND activity='coding'),
                        count(*) FILTER (WHERE work_operation_id IS NULL) FROM ({})",
                query.work_measurements()
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).map_err(query_error)?;
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[test]
fn spanning_operations_tokens_and_late_classification_survive_publication_and_restart() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root).expect("publisher");
    let mut stale = UsagePublisher::open_at(root).expect("independent publisher");
    let mut start = started("model-op", "model_request", /*at_ms*/ 100);
    start.turn_id = Some("turn-a".into());
    start.worktree_key = Some("checkout-a".into());
    start.model = Some("model-a".into());
    start.attempt_number = Some(2);
    start.rework_of_operation_id = Some("previous-operation".into());
    journal.append_record(start.clone()).expect("capture start");
    let open_manifest = publisher
        .publish_batch(limits())
        .expect("publish open operation");
    let open_descriptor = descriptor(root, &open_manifest);
    let open_index = operation_id_index::load(root, &open_descriptor)
        .expect("first index")
        .expect("fresh index");
    let pinned_reader = crate::UsageReader::open_at(root).expect("pin open summary");
    let open_summary = pinned_reader
        .summary(TimeRange::all(), &UsageFilter::default())
        .expect("public open summary");
    assert_eq!(
        read_review_counts(root, &open_descriptor, &ReviewCountScope::Global)
            .expect("open operation summary"),
        ReviewCounts {
            operations: 1,
            model_requests: 1,
            unfinished: 1,
            unknown_intervals: 1,
            ..ReviewCounts::default()
        }
    );
    let pinned_bytes = fs::read(
        root.join("segments")
            .join(&open_descriptor.partitions[0].file),
    )
    .expect("pinned operation bytes");
    let mut terminal = finished(&start, /*at_ms*/ 10_100, /*duration_ms*/ 10_000);
    terminal.response_id = Some("provider-response".into());
    let mut tokens = UsageRecord::new_millis(
        "tokens-once",
        /*observed_at_ms*/ 4_500,
        /*input_tokens*/ 7,
        /*output_tokens*/ 3,
    )
    .with_operation("provider-response")
    .with_thread("thread-a")
    .with_account("account-a")
    .with_repository("repository-a");
    tokens.response_id = Some("provider-response".into());
    tokens.event = Some("token_observation".into());
    tokens.coverage = Some("recorded".into());
    tokens.provider_total_tokens = Some(10);
    let mut duplicate = tokens.clone();
    duplicate.input_tokens = 900;
    journal
        .append_batch(vec![
            JournalPayload::Record(tokens.clone()),
            JournalPayload::Record(duplicate),
            JournalPayload::Record(terminal),
        ])
        .expect("durable bounded observations and terminal");
    let closed_manifest = stale
        .publish_batch(limits())
        .expect("stale publisher merges current state");
    let restarted = ManifestStore::new(root.join("manifest.json"))
        .load()
        .expect("restart metadata");
    assert_eq!(restarted, closed_manifest);
    let closed_summary = crate::UsageReader::open_at(root)
        .expect("restart public reader")
        .summary(TimeRange::all(), &UsageFilter::default())
        .expect("public closed summary");
    assert_eq!(
        closed_summary["counts"],
        serde_json::json!({"operations": 1, "modelRequests": 1, "tools": 0,
            "warmups": 0, "unfinished": 0, "unknownIntervals": 0,
            "unclassified": 0, "missingRepository": 0})
    );
    assert_eq!(
        pinned_reader
            .summary(TimeRange::all(), &UsageFilter::default())
            .expect("pinned summary"),
        open_summary
    );
    let closed = descriptor(root, &restarted);
    let closed_index = operation_id_index::load(root, &closed)
        .expect("advanced index")
        .expect("fresh index");
    assert_eq!(
        closed_index.runs, open_index.runs,
        "late facts retain the original first-sequence address"
    );
    assert_eq!(closed_index.watermark.sequence, restarted.watermark);
    assert_eq!(
        (closed.complete_from_sequence, closed.watermark),
        (1, journal.checkpoint().expect("head"))
    );
    let window = TimeRange::from_millis(/*start_ms*/ 4_000, /*end_ms*/ 5_000).expect("window");
    let filter = UsageFilter::default().for_repository("repository-a");
    assert_eq!(
        select_review_files(root, &closed, window, &filter).expect("interval selection"),
        vec![closed.partitions[0].file.clone()]
    );
    let current = all_operations(root, &closed);
    assert_eq!(
        current,
        vec![ReviewOperation {
            operation_id: "model-op".into(),
            kind: crate::ReviewOperationKind::ModelRequest,
            first_sequence: 1,
            source_sequence: 4,
            observed_at_ms: 10_100,
            start_observed: true,
            terminal_observed: true,
            started_at_ms: Some(100),
            ended_at_ms: Some(10_100),
            duration_ms: Some(10_000),
            outcome: Some(UsageOutcome::Completed),
            account_id: Some("account-a".into()),
            thread_id: Some("thread-a".into()),
            repository_id: Some("repository-a".into()),
            worktree_key: Some("checkout-a".into()),
            turn_id: Some("turn-a".into()),
            model: Some("model-a".into()),
            tool: None,
            response_id: Some("provider-response".into()),
            phase: Some("implementation".into()),
            activity: Some("coding".into()),
            classification: Some("agent_declared".into()),
            coverage: Some("recorded".into()),
            attempt_number: Some(2),
            rework_of_operation_id: Some("previous-operation".into()),
            process_id: None,
            agent_id: None,
            retry_of_operation_id: None,
            work_native_project_id: None,
            workstream_id: None,
            work_outcome_id: None,
            work_binding_start_sequence: Some(1),
            context_size: None,
            cost_provenance: None,
            actual_billing_micros: None,
        }]
    );
    assert_eq!(closed.partitions[0].open_operations, 0);
    for scope in [
        ReviewCountScope::Global,
        ReviewCountScope::Account("account-a".into()),
        ReviewCountScope::Thread("thread-a".into()),
        ReviewCountScope::Repository("repository-a".into()),
    ] {
        assert_eq!(
            read_review_counts(root, &closed, &scope).expect("exact dimension summary"),
            ReviewCounts {
                operations: 1,
                model_requests: 1,
                ..ReviewCounts::default()
            }
        );
    }
    assert_eq!(
        closed.partitions[0].operation_index_file,
        open_descriptor.partitions[0].operation_index_file
    );
    assert_eq!(all_operations(root, &open_descriptor)[0].ended_at_ms, None);
    assert_eq!(
        fs::read(
            root.join("segments")
                .join(&open_descriptor.partitions[0].file)
        )
        .expect("unchanged pinned bytes"),
        pinned_bytes
    );
    let files = select_review_contribution_files(root, &closed, window, &filter)
        .expect("indexed record coverage files");
    let connection = crate::duckdb_connection::open_in_memory().expect("connection");
    let source = parquet_source(root, &files).expect("contribution source");
    let rows: Vec<ReviewContribution> = query_rows_with_provenance(
        &connection,
        &format!("SELECT * FROM {source} WHERE observed_at_ms >= 4000 AND observed_at_ms < 5000"),
        /*max_rows*/ 4,
    )
    .expect("exact observation window");
    assert_eq!(
        rows,
        vec![ReviewContribution::from_fact(/*sequence*/ 2, &tokens)]
    );
    let mut correction = UsageRecord::new_millis(
        "late-classification",
        /*observed_at_ms*/ 86_400_001,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_operation("model-op");
    correction.event = Some("classification_correction".into());
    correction.phase = Some("testing".into());
    correction.activity = Some("integration_testing".into());
    correction.classification = Some("agent_corrected".into());
    journal
        .append_record(correction)
        .expect("late correction for old window");
    let corrected = publisher
        .publish_batch(limits())
        .expect("publish append-only classification");
    let corrected = descriptor(root, &corrected);
    assert_eq!(corrected.partitions, closed.partitions);
    assert_eq!(
        corrected.membership_index_file,
        closed.membership_index_file
    );
    let classifications =
        parquet_source(root, &corrected.classification_files).expect("all classification files");
    let rows: Vec<ReviewClassification> = query_rows(
        &connection,
        &format!("SELECT * FROM {classifications} WHERE operation_id = 'model-op'"),
        /*max_rows*/ 1,
    )
    .expect("correction selected by operation, independent of window");
    assert_eq!(
        (rows[0].observed_at_ms, rows[0].phase.as_deref()),
        (86_400_001, Some("testing"))
    );
    assert_eq!(
        select_review_files(root, &corrected, window, &filter).expect("same operation files"),
        vec![closed.partitions[0].file.clone()]
    );
    assert_private_projection(
        root,
        &ManifestStore::new(root.join("manifest.json"))
            .load()
            .expect("manifest"),
    );
}

#[test]
fn known_terminal_replaces_unknown_open_revision_before_interval_pruning() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root).expect("publisher");
    let known = started("late-start-time", "tool", /*at_ms*/ 20_000);
    let mut unknown = known.clone();
    unknown.started_at_ms = None;
    journal
        .append_record(unknown)
        .expect("start observed with missing timing");
    let before = publisher
        .publish_batch(limits())
        .expect("publish honest unknown interval");
    let before = descriptor(root, &before);
    let old_window = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 1_000).expect("window");
    assert_eq!(
        select_review_files(root, &before, old_window, &UsageFilter::default())
            .expect("unknown start cannot exclude old window"),
        vec![before.partitions[0].file.clone()]
    );
    journal
        .append_record(finished(
            &known, /*at_ms*/ 30_000, /*duration_ms*/ 10_000,
        ))
        .expect("terminal supplies factual start and end");
    let after = publisher
        .publish_batch(limits())
        .expect("replace current canonical partition");
    let after = descriptor(root, &after);
    assert_eq!(
        select_review_files(root, &after, old_window, &UsageFilter::default())
            .expect("closed interval excludes old window"),
        Vec::<String>::new()
    );
    assert_eq!(all_operations(root, &before)[0].started_at_ms, None);
    let state = all_operations(root, &after).remove(0);
    assert_eq!(
        (
            state.started_at_ms,
            state.ended_at_ms,
            state.start_observed,
            state.terminal_observed
        ),
        (Some(20_000), Some(30_000), true, true)
    );
    let mut terminal_only = finished(
        &started("terminal-only", "model_warmup", /*at_ms*/ 40_000),
        /*at_ms*/ 50_000,
        /*duration_ms*/ 10_000,
    );
    terminal_only.started_at_ms = None;
    terminal_only.ended_at_ms = None;
    terminal_only.duration_ms = None;
    terminal_only.outcome = None;
    terminal_only.phase = None;
    terminal_only.activity = None;
    journal
        .append_record(terminal_only)
        .expect("terminal fact with incomplete measurements");
    let incomplete = publisher
        .publish_batch(limits())
        .expect("retain unknown measurements");
    let rows = all_operations(root, &descriptor(root, &incomplete));
    let row = rows
        .iter()
        .find(|row| row.operation_id == "terminal-only")
        .expect("terminal-only row");
    assert_eq!(
        (
            row.start_observed,
            row.terminal_observed,
            row.started_at_ms,
            row.ended_at_ms,
            row.duration_ms,
            row.outcome
        ),
        (false, true, None, None, None, None)
    );
    let before_correction = descriptor(root, &incomplete);
    assert_eq!(
        read_review_counts(root, &before_correction, &ReviewCountScope::Global)
            .expect("unknown measurements and classification counted"),
        ReviewCounts {
            operations: 2,
            tools: 1,
            warmups: 1,
            unknown_intervals: 1,
            unclassified: 1,
            tool_completed: 1,
            ..ReviewCounts::default()
        }
    );
    let mut classification = UsageRecord::new_millis(
        "terminal-only-classification",
        /*observed_at_ms*/ 90_000,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_operation("terminal-only");
    classification.event = Some("classification_correction".into());
    classification.phase = Some("testing".into());
    classification.activity = Some("verification_review".into());
    journal
        .append_record(classification)
        .expect("late classification without lifecycle update");
    let corrected = publisher
        .publish_batch(limits())
        .expect("correction-only summary delta");
    let corrected = descriptor(root, &corrected);
    assert_eq!(corrected.partitions, before_correction.partitions);
    let expected = ReviewCounts {
        operations: 2,
        tools: 1,
        warmups: 1,
        unknown_intervals: 1,
        tool_completed: 1,
        ..ReviewCounts::default()
    };
    assert_eq!(
        read_review_counts(root, &corrected, &ReviewCountScope::Global)
            .expect("late classification included exactly once"),
        expected
    );
    assert_eq!(
        read_review_counts(root, &before_correction, &ReviewCountScope::Global)
            .expect("prior summary remains pinned")
            .unclassified,
        1
    );
}

#[test]
fn finite_dimension_selection_and_id_lookup_do_not_open_unrelated_operation_data() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut records = vec![JournalPayload::Record(started(
        "first-partition",
        "tool",
        /*at_ms*/ 5_000,
    ))];
    // Cross the bulk publication threshold, then publish a single new
    // operation. Cached summaries must advance even on the small batch.
    records.extend((1..=REVIEW_PARTITION_SIZE).map(|sequence| {
        JournalPayload::Record(UsageRecord::new_millis(
            format!("coverage-{sequence}"),
            /*observed_at_ms*/ 5_000,
            /*input_tokens*/ 0,
            /*output_tokens*/ 0,
        ))
    }));
    journal
        .append_batch(records)
        .expect("real sequence boundary");
    let mut publisher = UsagePublisher::open_at(root).expect("publisher");
    let mut manifest = publisher
        .publish_batch(JournalReadLimits {
            max_entries: REVIEW_PARTITION_SIZE as usize + 1,
            ..limits()
        })
        .expect("first bounded partition");
    let first = descriptor(root, &manifest);
    assert!(first.operation_id_index_file.is_some());
    assert!(first.partitions[0].operation_id_bloom.is_empty());
    // Start the next publication from an older indexed snapshot carrying
    // both representations. Pin it while appending to a different partition.
    let mut prior = first.clone();
    prior.partitions[0].operation_id_bloom = operation_bloom(&all_operations(root, &first));
    let fixture = "review-projection-with-hints.json";
    crate::review_storage::write_json(root, fixture, &prior).expect("prior indexed projection");
    manifest.review_projection_file = Some(fixture.into());
    ManifestStore::new(root.join("manifest.json"))
        .save(&manifest)
        .expect("select prior indexed projection");
    let pinned = crate::UsageReader::open_at(root).expect("pin prior projection");
    // Subsequent publication must reuse the consolidated index for unchanged
    // partitions, rather than reopening their individual membership fragments.
    let first_membership = root
        .join("segments")
        .join(&first.partitions[0].membership_file);
    let unavailable_membership = first_membership.with_extension("unavailable");
    fs::rename(&first_membership, &unavailable_membership)
        .expect("make unrelated fragment unavailable");
    let old_address = root
        .join("segments")
        .join(&first.partitions[0].operation_index_file);
    let unavailable_address = old_address.with_extension("unavailable");
    fs::rename(&old_address, &unavailable_address)
        .expect("publication must use the global exact index");
    let mut unrelated = started("second-partition", "tool", /*at_ms*/ 6_000);
    unrelated.repository_id = Some("repository-b".into());
    unrelated.thread_id = Some("thread-b".into());
    journal
        .append_record(unrelated)
        .expect("next fixed sequence partition");
    let second = publisher
        .publish_batch(limits())
        .expect("only new partition added");
    fs::rename(&unavailable_membership, &first_membership)
        .expect("restore unrelated fragment for pinned readers");
    fs::rename(&unavailable_address, &old_address).expect("restore legacy fixture");
    assert_eq!(second.review_counts_watermark, Some(second.watermark));
    assert_eq!(
        crate::UsageReader::open_at(root)
            .expect("restart after small publication")
            .summary(TimeRange::all(), &UsageFilter::default())
            .expect("public summary after small publication")["counts"],
        serde_json::json!({"operations": 2, "modelRequests": 0, "tools": 2,
            "warmups": 0, "unfinished": 2, "unknownIntervals": 2,
            "unclassified": 0, "missingRepository": 0})
    );
    assert_private_projection(root, &second);
    let second = descriptor(root, &second);
    assert_eq!(second.partitions.len(), 2);
    assert_eq!(second.partitions[0], first.partitions[0]);
    assert!(second.partitions[1].operation_id_bloom.is_empty());
    assert_eq!(descriptor(root, pinned.manifest()), prior);
    drop(pinned);
    // An unrelated operation body is deliberately unavailable. Membership and
    // id indexes must still make the selected repository usable after restart.
    fs::remove_file(root.join("segments").join(&second.partitions[1].file))
        .expect("unavailable unrelated data");
    assert_eq!(
        read_review_counts(root, &second, &ReviewCountScope::Global)
            .expect("global summary needs no operation data")
            .operations,
        2
    );
    assert_eq!(
        read_review_counts(root, &second, &ReviewCountScope::Thread("thread-a".into()))
            .expect("one indexed summary row")
            .operations,
        1
    );
    let filter = UsageFilter::default()
        .for_repository("repository-a")
        .for_thread("thread-a");
    let range =
        TimeRange::from_millis(/*start_ms*/ 4_000, /*end_ms*/ 9_000).expect("finite window");
    assert_eq!(
        select_review_files(root, &second, range, &filter).expect("metadata-only finite selection"),
        vec![first.partitions[0].file.clone()]
    );
    let requested = BTreeSet::from([
        "first-partition".to_string(),
        "not-yet-captured".to_string(),
    ]);
    let connection = crate::duckdb_connection::open_in_memory().expect("connection");
    // Even valid Bloom words cannot rescue an advertised but broken index.
    // Omitting the pointer explicitly selects the Parquet fallback instead.
    prior.operation_id_index_file = Some("missing-index.json".into());
    assert!(load_review_operations(root, &prior, &requested, &connection).is_err());
    prior.operation_id_index_file = None;
    let expected = all_operations(root, &first);
    assert_eq!(
        load_review_operations(root, &prior, &requested, &connection)
            .expect("hinted Parquet lookup"),
        expected
    );
    let mut legacy = second.clone();
    legacy.operation_id_index_file = None;
    // A missing hint must scan the exact Parquet addresses conservatively.
    assert_eq!(
        load_review_operations(root, &legacy, &requested, &connection)
            .expect("optional legacy fallback"),
        expected
    );
    for partition in &second.partitions {
        fs::remove_file(root.join("segments").join(&partition.operation_index_file))
            .expect("global exact lookup must not open legacy Parquet indexes");
    }
    let rows = load_review_operations(
        root,
        &second,
        &BTreeSet::from([
            "first-partition".to_string(),
            "not-yet-captured".to_string(),
        ]),
        &crate::duckdb_connection::open_in_memory().expect("connection"),
    )
    .expect("indexed canonical operation lookup");
    assert_eq!(rows, expected);
    assert_eq!(
        select_review_files(
            root,
            &second,
            range,
            &UsageFilter::default()
                .for_repository("repository-b")
                .for_thread("thread-a")
        )
        .expect("dimension intersection"),
        Vec::<String>::new()
    );

    // A retention-invalidated index can span many more files than one
    // publication. Add matching fragments on both sides of the statement
    // boundary and select them through the rebuilt combined file.
    let mut previous = ManifestStore::new(root.join("manifest.json"))
        .load()
        .expect("published manifest");
    let mut rebuilding = second.clone();
    rebuilding.membership_index_file = None;
    let mut expected = vec![second.partitions[0].file.clone()];
    for index in 2..=crate::review_storage::MAX_PARQUET_FILES {
        let mut partition = second.partitions[0].clone();
        partition.partition = index as u64;
        partition.file = format!("prior-{index:04}.parquet");
        partition.membership_file = format!("membership-{index:04}.parquet");
        partition.bounds = write_membership(
            root,
            &partition.membership_file,
            &partition.file,
            [IndexedInterval {
                account_id: None,
                thread_id: Some("thread-a"),
                repository_id: Some("repository-a"),
                model: None,
                start: Some(5_000),
                end: None,
            }],
        )
        .expect("extra published membership");
        expected.push(partition.file.clone());
        rebuilding.partitions.push(partition);
    }
    rebuilding.dimension_partitions.clear();
    let slot = ProjectionSlot::reserve(root, &previous).expect("replacement slot");
    previous.review_projection_file =
        Some(slot.write(root, rebuilding).expect("invalidated index"));
    let connection = crate::duckdb_connection::open_maintenance().expect("publication connection");
    let rebuilt = publish_review_projection(
        root,
        &previous,
        second.watermark,
        "membership-rebuilt",
        &[],
        &connection,
    )
    .expect("rebuild every membership");
    previous.review_projection_file = Some(rebuilt.file);
    let renewed = descriptor(root, &previous);
    check_indexed_routing_pages(root, &previous, &renewed).expect("indexed routing pages");
    // The rebuilt combined file must answer the lookup independently.
    for partition in renewed.partitions.iter().skip(2) {
        fs::remove_file(root.join("segments").join(&partition.membership_file))
            .expect("remove original membership");
    }
    expected.sort_unstable();
    assert_eq!(
        select_review_files(root, &renewed, range, &filter).expect("all membership batches"),
        expected
    );
}

fn check_indexed_routing_pages(
    root: &Path,
    manifest: &UsageManifest,
    review: &ReviewProjectionDescriptor,
) -> Result<()> {
    use crate::metadata_pages;

    let names = |file: &str| -> Result<Vec<String>> {
        let mut header: serde_json::Value =
            serde_json::from_slice(&fs::read(segment_path(root, file)?)?)?;
        Ok(serde_json::from_value(header["metadataPages"][1].take())?)
    };
    let file = manifest.review_projection_file.as_deref().unwrap();
    let before = names(file)?;
    let mut large = None;
    for name in &before {
        let path = root.join(metadata_pages::REVIEW_PAGES).join(name);
        let page: Vec<ReviewPartition> = serde_json::from_slice(&fs::read(&path)?)?;
        assert!((1..=64).contains(&page.len()));
        if page.len() > 16 {
            large = Some(path);
        }
    }
    let path = large.expect("indexed pages can exceed the Parquet routing limit");
    assert_eq!(
        metadata_pages::review_header(root, file)?.0.partitions,
        review.partitions
    );
    // A cached larger page must still reject valid JSON with a changed digest.
    let bytes = fs::read(&path)?;
    fs::write(&path, [bytes.as_slice(), b" "].concat())?;
    assert!(matches!(
        metadata_pages::review_header(root, file),
        Err(StorageError::InvalidData(message)) if message == "usage page checksum mismatch"
    ));
    fs::write(path, bytes)?;

    // Replacing only the final routing row must preserve earlier page names
    // and leave both versions readable, including the restored large page.
    let mut update = review.clone();
    update.partitions.last_mut().unwrap().open_operations = 0;
    let replacement = ProjectionSlot::reserve(root, manifest)?.write(root, update.clone())?;
    let after = names(&replacement)?;
    let (old_tail, old_prefix) = before.split_last().unwrap();
    let (new_tail, new_prefix) = after.split_last().unwrap();
    assert_eq!(new_prefix, old_prefix);
    assert_ne!(new_tail, old_tail);
    assert_eq!(
        metadata_pages::review_header(root, &replacement)?
            .0
            .partitions,
        update.partitions
    );
    assert_eq!(
        metadata_pages::review_header(root, file)?.0.partitions,
        review.partitions
    );
    Ok(())
}

#[test]
fn finite_review_after_raw_retirement_bounds_historical_operation_selection() -> Result<()> {
    use crate::report_query::operation_batch_size;

    // Test the production row and file caps independently of the size of
    // the historical fixture. Sparse files can fill the remaining budget.
    let partition = REVIEW_PARTITION_SIZE as usize;
    let tail = crate::reader::REPORT_TAIL_LIMITS.max_entries;
    assert_eq!(operation_batch_size(0, [None; 9]), 8);
    assert_eq!(operation_batch_size(tail, [None; 8]), 7);
    assert_eq!(operation_batch_size(tail, [Some(1); 9]), 8);
    assert_eq!(
        operation_batch_size(7 * partition - 1, [None, Some(1), Some(1)]),
        2
    );
    check_retained_window(RetainedWindow::HistoricalOperations)
}

#[test]
fn finite_review_after_raw_retirement_bounds_contribution_selection() -> Result<()> {
    check_retained_window(RetainedWindow::CurrentContributions)
}

enum RetainedWindow {
    HistoricalOperations,
    CurrentContributions,
}

fn check_retained_window(workload: RetainedWindow) -> Result<()> {
    let directory = tempdir()?;
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root)?;
    const DAY: i64 = 86_400_000;
    journal.append_record(UsageRecord::new_millis(
        "expired", DAY, /*input_tokens*/ 10, /*output_tokens*/ 0,
    ))?;
    publisher.publish_batch(limits())?;

    // A single unresolved operation keeps the partition in the candidate set.
    // Exercise both old completions and a busy window of provider observations.
    let mut history = vec![JournalPayload::Record(started("open", "tool", 8 * DAY))];
    let mut observations = 0;
    for index in 0..8_192 {
        let mut record = match workload {
            RetainedWindow::HistoricalOperations => {
                let start = started(&format!("old-{index}"), "model_request", 8 * DAY);
                finished(&start, 8 * DAY + 1, /*duration_ms*/ 1)
            }
            RetainedWindow::CurrentContributions => {
                let mut token = UsageRecord::new_millis(
                    format!("token-{index}"),
                    9 * DAY + index,
                    /*input_tokens*/ 3,
                    /*output_tokens*/ 2,
                )
                .with_repository("repository-a");
                token.event = Some("token_observation".into());
                token.provider_total_tokens = Some(5);
                observations += 1;
                token
            }
        };
        record.response_id = Some(match workload {
            RetainedWindow::HistoricalOperations => format!("response-{index:02048}"),
            RetainedWindow::CurrentContributions => {
                // Keep the 2 KiB IDs, but give each a deterministic high-
                // entropy suffix. The real Parquet fragment must cross the
                // batch size threshold even with Zstd compression.
                let mut bytes = [0_u8; 1024];
                blake3::Hasher::new()
                    .update(&index.to_le_bytes())
                    .finalize_xof()
                    .fill(&mut bytes);
                let suffix: String = bytes
                    .into_iter()
                    .map(|byte| char::from(b'@' + byte % 64))
                    .collect();
                format!("response-{index:01024}{suffix}")
            }
        });
        history.push(JournalPayload::Record(record));
    }
    journal.append_batch(history)?;
    publisher.publish_batch(JournalReadLimits {
        max_bytes: 32 * 1024 * 1024,
        ..limits()
    })?;
    let current = started("current", "tool", 9 * DAY);
    journal.append_record(finished(&current, 9 * DAY + 1, /*duration_ms*/ 1))?;
    publisher.publish_batch(limits())?;
    let policy = crate::RetentionPolicy::default();
    crate::detail_retention::Maintenance::default().advance_admission(root, policy, 10 * DAY)?;
    crate::token_rollup::compact_one(root, policy, 10 * DAY)?;
    let reader = crate::UsageReader::open_at(root)?;
    assert_eq!(reader.manifest().retired_observations, 1);
    assert_eq!(reader.manifest().retired_review_operations, 0);

    // Scale down the engine budget with the fixture. The selected rows fit,
    // but sorting a second wide copy of every row exhausts the budget.
    let connection =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(query_error)?;
    connection
        .execute_batch("SET memory_limit='32MiB'")
        .map_err(query_error)?;
    let filter = UsageFilter::default().for_repository("repository-a");
    let range = TimeRange::from_millis(9 * DAY, 10 * DAY)?;
    let query = crate::report_query::ReportQuery::with_connection(
        &reader,
        range,
        &filter,
        connection,
        crate::report_query::Materialization::Foreground,
        /*background_cancellation*/ None,
    )?;
    let summary = reader.summary_from_query(range, &filter, &query)?;
    assert_eq!(summary["records"], observations + 1);
    assert_eq!(summary["inputTokens"], observations * 3);
    assert_eq!(summary["outputTokens"], observations * 2);
    let observed: (u64, u64) = query
        .connection
        .query_row(
            "SELECT count(*), coalesce(sum(provider_total_tokens), 0)::UBIGINT FROM selected_contributions",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(query_error)?;
    assert_eq!(observed, (observations + 1, observations * 5));
    assert_eq!(
        summary["counts"],
        serde_json::json!({"operations":2, "modelRequests":0, "tools":2,
            "warmups":0, "unfinished":1, "unknownIntervals":1,
            "unclassified":0, "missingRepository":0})
    );
    drop(query);
    drop(reader);
    let start = 9 * DAY + 3_600_000;
    match workload {
        RetainedWindow::CurrentContributions => {
            check_retained_costs(root, &journal, &mut publisher, &filter, start)
        }
        RetainedWindow::HistoricalOperations => {
            // Advance past the partition boundary without another wide
            // projection. Replayed observations retain a single identity.
            let replay = UsageRecord::new_millis(
                "replay", start, /*input_tokens*/ 0, /*output_tokens*/ 0,
            );
            journal.append_batch(vec![
                JournalPayload::Record(replay);
                REVIEW_PARTITION_SIZE as usize / 2
            ])?;
            publisher.publish_batch(limits())?;
            check_unsigned_tail(root, &journal, &filter, start)
        }
    }
}

fn check_unsigned_tail(
    root: &Path,
    journal: &UsageJournal,
    filter: &UsageFilter,
    start: i64,
) -> Result<()> {
    // The journal can carry an unsigned component that the signed summary
    // cannot represent. Preserve it exactly up to the final checked cast.
    let mut token = UsageRecord::new_millis("wide", start, u64::MAX, u64::MAX - 2)
        .with_repository("repository-a");
    token.cached_input_tokens = u64::MAX - 1;
    token.reasoning_output_tokens = u64::MAX - 3;
    journal.append_record(token)?;
    let reader = crate::UsageReader::open_at(root)?;
    let range = TimeRange::from_millis(start, start + 1)?;
    let query = crate::report_query::ReportQuery::new(&reader, range, filter)?;
    assert!(query.compressed_metrics && query.complete_observations);
    for (table, kind) in [
        ("report_slice.token_facts", "UBIGINT"),
        ("report_slice.token_metrics", "UBIGINT"),
        ("selected_contributions", "HUGEINT"),
    ] {
        let row: (String, u64, u64, u64, u64) = query.connection.query_row(
            &format!(
                "SELECT typeof(input_tokens),input_tokens::UBIGINT,cached_input_tokens::UBIGINT, \
                 output_tokens::UBIGINT,reasoning_output_tokens::UBIGINT FROM {table}"
            ),
            [],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)),
        ).map_err(query_error)?;
        assert_eq!(
            row,
            (
                kind.to_owned(),
                u64::MAX,
                u64::MAX - 1,
                u64::MAX - 2,
                u64::MAX - 3
            )
        );
    }
    assert!(reader.summary_from_query(range, filter, &query).is_err());
    Ok(())
}

fn check_retained_costs(
    root: &Path,
    journal: &UsageJournal,
    publisher: &mut UsagePublisher,
    filter: &UsageFilter,
    start: i64,
) -> Result<()> {
    // Cross a partition boundary and use the normal foreground budget. The
    // first token names an earlier operation, the rest share one response.
    let observations = REVIEW_PARTITION_SIZE / 2;
    let mut request = started("priced", "model_request", start);
    request.response_id = Some("priced-response".into());
    let adjacent = started("adjacent", "tool", start - 1);
    let instant = started("instant", "tool", start);
    let outside = started("outside", "tool", start + 3);
    let mut batch = vec![
        JournalPayload::Record(request.clone()),
        JournalPayload::Record(adjacent.clone()),
        JournalPayload::Record(finished(&instant, start, /*duration_ms*/ 0)),
        JournalPayload::Record(finished(&outside, start + 3, /*duration_ms*/ 0)),
    ];
    // Two overlapping operations share the request's first millisecond.
    // Only the second thread contributes another concurrent owner.
    for (id, thread) in [("same", "thread-a"), ("concurrent", "thread-b")] {
        let operation = started(id, "tool", start).with_thread(thread);
        batch.push(JournalPayload::Record(finished(
            &operation,
            start + 2,
            /*duration_ms*/ 2,
        )));
    }
    let wait = started("delay", "retry_wait", start + 1);
    batch.push(JournalPayload::Record(finished(
        &wait,
        start + 2,
        /*duration_ms*/ 1,
    )));
    for index in 0..observations {
        let mut token = UsageRecord::new_millis(
            format!("priced-{index}"),
            start + 2,
            /*input_tokens*/ 3,
            /*output_tokens*/ 2,
        )
        .with_repository("repository-a");
        token.event = Some("token_observation".into());
        token.provider_total_tokens = Some(5);
        // The account-scoped window below has no evidence in its first
        // batch (which includes the journal), only in later publications.
        if index + 1 < observations {
            token.account_id = Some("account-a".into());
        }
        if index == 0 {
            token.operation_id = Some("current".into());
        } else {
            token.response_id.clone_from(&request.response_id);
        }
        token.context_size = Some(crate::UsageContextSize {
            context_tokens: Some(3),
            ..Default::default()
        });
        token.cost_provenance = Some(crate::UsageCostProvenance {
            rate_card: Some("fixture".into()),
            estimated_api_equivalent_cost_micros: Some(7),
            ..Default::default()
        });
        token.actual_billing_micros = Some(6);
        batch.push(JournalPayload::Record(token));
    }
    // Both published starts are replaced by the journal. Only one merged
    // operation overlaps. Keep a response-linked measurement and a pure
    // coverage gap in the same tail, alongside the lifecycle-only records.
    let tail = batch.pop().expect("last priced observation");
    journal.append_batch(batch)?;
    publisher.publish_batch(limits())?;
    let mut gap = UsageRecord::new_millis(
        "priced-gap",
        start + 2,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_repository("repository-a");
    gap.event = Some("coverage_gap".into());
    gap.missing_observations = Some(3);
    journal.append_batch(vec![
        JournalPayload::Record(finished(&request, start + 1, /*duration_ms*/ 1)),
        JournalPayload::Record(finished(&adjacent, start, /*duration_ms*/ 1)),
        JournalPayload::Record(gap),
        tail,
    ])?;
    let reader = crate::UsageReader::open_at(root)?;
    assert_eq!(reader.pending_entries(), 0);
    assert!(reader.manifest().watermark > REVIEW_PARTITION_SIZE);
    let range = TimeRange::from_millis(start, start + 3)?;
    let query = crate::report_query::ReportQuery::new(&reader, range, filter)?;
    assert!(query.compressed_metrics);
    let cache_enabled: bool = query
        .connection
        .query_row(
            "SELECT current_setting('enable_external_file_cache')",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    assert!(!cache_enabled);
    let compressed_in_memory: bool = query
        .connection
        .query_row(
            "SELECT path IS NULL AND EXISTS ( \
                SELECT 1 FROM pragma_storage_info('report_slice.main.token_facts') \
                WHERE segment_type <> 'VALIDITY' AND compression <> 'Uncompressed' \
             ) FROM duckdb_databases() WHERE database_name = 'report_slice'",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    assert!(compressed_in_memory);
    let stored: u64 = query
        .connection
        .query_row(
            "SELECT count(*) FROM duckdb_columns() \
             WHERE table_name IN ('selected_contributions','token_facts') \
             AND column_name IN ('context_size','cost_provenance','actual_billing_micros')",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    assert_eq!(stored, 0);
    let linked: (u64, u64) = query.connection.query_row(
        &format!(
            "SELECT count(*) FILTER (WHERE record_id='priced-0' AND work_operation_id='current'), \
                    count(*) FILTER (WHERE response_id='priced-response' AND work_operation_id='priced') \
             FROM ({})",
            query.work_contributions()
        ), [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).map_err(query_error)?;
    assert_eq!(linked, (1, observations - 1));
    let summary = reader.summary_from_query(range, filter, &query)?;
    // The adjacent completion is a record in the window, while its
    // nonzero interval ends exactly at the lower bound and is excluded.
    assert_eq!(summary["records"], observations + 8);
    assert_eq!(summary["counts"]["operations"], 5);
    assert_eq!(summary["counts"]["unfinished"], 1);
    let page = reader.operation_page_from_query(
        crate::OperationSelection::All,
        /*after*/ None,
        /*limit*/ 50,
        &query,
    )?;
    assert_eq!(
        page.data
            .iter()
            .map(|row| row.operation_id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["open", "instant", "priced", "same", "concurrent", "delay"])
    );
    let report = reader.review_from_query(range, filter, &query)?;
    assert_eq!(
        report["coverage"]["coverageEvents"][0]["missingObservations"],
        3
    );
    assert_eq!(
        report["providerTokenHours"],
        serde_json::json!([
            {"startMs":start,"measuredTokens":observations*5,"observationCount":observations,
             "unknownObservations":0,"phases":{"implementation":(observations-1)*5}}
        ])
    );
    let exact = |value: u64| serde_json::json!({"measured":value,"exact":value,"unknown":0});
    assert_eq!(report["timing"]["elapsedMs"]["measured"], 2);
    assert_eq!(report["timing"]["activeMs"]["measured"], 4);
    assert_eq!(report["timing"]["waitMs"], exact(1));
    assert_eq!(report["timing"]["unknownReasons"]["tool:missing_end"], 1);
    let overrides = [
        ("priced", "a"),
        ("same", "a"),
        ("concurrent", "b"),
        ("delay", "a"),
    ]
    .into_iter()
    .map(|(id, outcome)| {
        (
            id.to_string(),
            crate::OutcomeTimingContext {
                native_project_id: Some("fixture".into()),
                workstream_id: Some("stream".into()),
                outcome_id: Some(outcome.into()),
            },
        )
    })
    .collect();
    let mut streamed = serde_json::json!({"totals":{},"attributed":{},"unattributed":{},"rows":[
        {"nativeProjectId":"fixture","workstreamId":"stream","outcomeId":"a","effort":{}},
        {"nativeProjectId":"fixture","workstreamId":"stream","outcomeId":"b","effort":{}}
    ]});
    crate::outcome_timing::from_query(&query, range, &overrides, Some("stream"))?
        .apply(&mut streamed);
    assert_eq!(streamed["attributed"]["activeAgentMs"], exact(4));
    assert_eq!(
        streamed["rows"][0]["effort"]["elapsedExecutionMs"],
        exact(2)
    );
    // Apply the fixture's exceptional bindings independently in the SQL
    // reference, using the same pinned operation slice.
    let reference = crate::report_metrics::grouped_interval_metrics(
        &query.connection,
        "SELECT CASE WHEN operation_id='concurrent' THEN 'b' ELSE 'a' END timing_group,
            1::UBIGINT observation_weight,false retired_interval,*
         FROM selected_operations WHERE operation_id IN ('priced','same','concurrent','delay')",
        range.start_ms(),
        range.end_ms(),
    )?;
    for (index, outcome) in ["a", "b"].into_iter().enumerate() {
        let effort = &streamed["rows"][index]["effort"];
        let timing = reference[outcome].value();
        assert_eq!(
            (
                &effort["activeAgentMs"],
                &effort["elapsedExecutionMs"],
                &effort["recordedWaitMs"]
            ),
            (&timing["activeMs"], &timing["elapsedMs"], &timing["waitMs"])
        );
    }
    assert_eq!(
        report["contextSize"]["contextTokens"],
        exact(observations * 3)
    );
    assert_eq!(
        report["cost"]["estimatedApiEquivalentCostMicros"],
        exact(observations * 7)
    );
    assert_eq!(
        report["cost"]["actualBillingMicros"],
        exact(observations * 6)
    );
    drop(query);
    check_retained_batches(&reader, filter, start, observations)?;
    drop(reader);

    // Retirement defers a journal correction until its target is resolved
    // by the publisher. Both facts and cost metrics must retain signed rows.
    let mut correction = crate::UsageCorrection::new(
        "priced-adjustment",
        "priced-0",
        start / 1_000,
        /*input_tokens_delta*/ -7,
        /*output_tokens_delta*/ -5,
        "provider adjustment",
    );
    correction.cached_input_tokens_delta = -2;
    correction.reasoning_output_tokens_delta = -1;
    journal.append_correction(correction)?;
    publisher.publish_batch(limits())?;
    let reader = crate::UsageReader::open_at(root)?;
    let query = crate::report_query::ReportQuery::new(&reader, range, filter)?;
    assert!(query.compressed_metrics);
    let corrected: (i64, i64, i64, i64) = query
        .connection
        .query_row(
            "SELECT input_tokens::BIGINT,cached_input_tokens::BIGINT,output_tokens::BIGINT, \
         reasoning_output_tokens::BIGINT FROM selected_contributions WHERE record_id='priced-0'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(query_error)?;
    assert_eq!(corrected, (-4, -2, -3, -1));
    let corrected = reader.review_from_query(range, filter, &query)?;
    assert_eq!(
        corrected["providerTokenHours"],
        report["providerTokenHours"]
    );
    assert_eq!(corrected["cost"]["inputTokens"], observations * 3 - 7);
    assert_eq!(corrected["cost"]["cachedInputTokens"], -2);
    assert_eq!(corrected["cost"]["outputTokens"], observations * 2 - 5);
    assert_eq!(corrected["cost"]["reasoningTokens"], -1);
    let cost = &corrected["cost"];
    assert_eq!(
        (
            cost["estimatedUsdMicros"].as_u64(),
            cost["unavailableReasons"]["token_components_corrected"].as_u64(),
            cost["actualBillingMicros"].clone()
        ),
        (
            Some((observations - 1) * 7),
            Some(1),
            exact(observations * 6)
        )
    );
    Ok(())
}

fn check_retained_batches(
    reader: &crate::UsageReader,
    filter: &UsageFilter,
    start: i64,
    observations: u64,
) -> Result<()> {
    // Cover both the exact-ID count and the independent older-window key
    // pass. The former spans two measured hours. The latter includes only
    // lifecycle rows in the first batch and priced tokens in the next.
    let first_hour = start - 3_600_000;
    for (since, scope, tokens, hours) in [
        (first_hour, filter.clone(), 2 * observations, 2),
        (
            0,
            filter.clone().for_account("account-a"),
            observations - 1,
            1,
        ),
    ] {
        let range = TimeRange::from_millis(since, start + 3)?;
        // Run the unbatched selection on the exact same pinned snapshot.
        // Both readers use the foreground memory budget with no spill.
        let baseline = crate::report_query::ReportQuery::with_connection(
            reader,
            range,
            &scope,
            crate::duckdb_connection::open_read_in_memory(
                crate::duckdb_connection::ReadBudget::Report,
            )
            .map_err(query_error)?,
            crate::report_query::Materialization::Background,
            /*background_cancellation*/ None,
        )?;
        assert!(!baseline.compressed_metrics);
        let expected_summary = reader.summary_from_query(range, &scope, &baseline)?;
        let expected_report = reader.review_from_query(range, &scope, &baseline)?;
        drop(baseline);
        let query = crate::report_query::ReportQuery::new(reader, range, &scope)?;
        assert!(query.compressed_metrics && query.contribution_batch_count > 1);
        let summary = reader.summary_from_query(range, &scope, &query)?;
        let report = reader.review_from_query(range, &scope, &query)?;
        assert_eq!(summary["records"], tokens + 10);
        assert_eq!(summary["counts"]["operations"], 7);
        assert_eq!(summary["inputTokens"], tokens * 3);
        assert_eq!(summary["outputTokens"], tokens * 2);
        assert_eq!(report["tokens"][0]["observations"], tokens);
        assert_eq!(report["tokens"][0]["measuredTokens"], tokens * 5);
        assert_eq!(
            report["providerTokenHours"].as_array().map(Vec::len),
            Some(hours)
        );
        assert_eq!(summary, expected_summary);
        assert_eq!(report, expected_report);
    }
    Ok(())
}

#[test]
fn finite_review_deduplicates_reused_ids_before_selecting_token_and_gap_evidence() -> Result<()> {
    check_reused_ids(/*retire_review*/ false)?;
    check_reused_ids(/*retire_review*/ true)
}

fn check_reused_ids(retire_review: bool) -> Result<()> {
    const DAY: i64 = 86_400_000;
    let directory = tempdir()?;
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root)?;
    let token = |id: &str, at: i64, input: u64| {
        let mut row = UsageRecord::new_millis(id, at, input, /*output_tokens*/ 0)
            .with_repository("repository-a");
        row.event = Some("token_observation".into());
        row.provider_total_tokens = Some(input);
        row.coverage = Some("recorded".into());
        row
    };
    journal.append_record(token("reused", DAY, /*input*/ 10))?;
    journal.append_record(token("different", DAY, /*input*/ 4))?;
    let mut old = started("old", "tool", DAY);
    old.thread_id = None;
    journal.append_record(finished(&old, DAY + 1, /*duration_ms*/ 1))?;
    publisher.publish_batch(limits())?;
    let policy = crate::RetentionPolicy::default();
    let mut maintenance = crate::detail_retention::Maintenance::default();
    maintenance.advance_admission(root, policy, 10 * DAY)?;
    crate::token_rollup::compact_one(root, policy, 10 * DAY)?;
    if retire_review {
        crate::review_retention::maintain(
            root,
            policy.raw_cutoff(10 * DAY),
            policy.inactive_cutoff(10 * DAY),
        )?;
    }
    maintenance.step_index(root, /*max_entries*/ 64)?;
    journal.append_record(token("reused", 9 * DAY, /*input*/ 21))?;
    journal.append_record(token("other", 9 * DAY, /*input*/ 5))?;
    let mut gap = UsageRecord::new_millis(
        "gap",
        9 * DAY,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_repository("repository-a");
    gap.event = Some("coverage_gap".into());
    gap.missing_observations = Some(3);
    journal.append_record(gap)?;
    journal.append_record(started("unresolved", "tool", 9 * DAY))?;
    publisher.publish_batch(limits())?;
    let reader = crate::UsageReader::open_at(root)?;
    assert_eq!(reader.manifest().retired_review_operations, 1);
    assert_eq!(
        reader.manifest().retired_review_contributions,
        if retire_review { 3 } else { 0 }
    );
    let filter = UsageFilter::default().for_repository("repository-a");
    // Raw aggregates preserve the retired total. Review evidence keeps the
    // first selected version of a repeated record ID. Once rolled up, the
    // old tokens have no record IDs and contribute their full totals.
    for (from, records, input, provider) in [
        (0, 7, 40, if retire_review { 40 } else { 19 }),
        (2 * DAY, 4, 26, 26),
        (9 * DAY, 4, 26, 26),
    ] {
        let range = TimeRange::from_millis(from, 10 * DAY)?;
        let window = reader.prepare_window(range, &filter)?;
        let summary = window.summary()?;
        assert_eq!(summary, reader.summary(range, &filter)?);
        assert_eq!(summary["records"], records);
        assert_eq!(summary["inputTokens"], input);
        assert_eq!(
            summary["counts"]["operations"],
            if from == 0 { 2 } else { 1 }
        );
        assert_eq!(summary["counts"]["unfinished"], 1);
        let review = window.performance_review()?;
        assert_eq!(review["tokens"][0]["measuredTokens"], provider);
        let mut hours = Vec::new();
        if from == 0 {
            hours.push(serde_json::json!({"startMs":DAY,"measuredTokens":14,"observationCount":2,"unknownObservations":0}));
        }
        let reused = from != 0 || retire_review;
        hours.push(
            serde_json::json!({"startMs":9*DAY,"measuredTokens":if reused {26} else {5},
            "observationCount":if reused {2} else {1},"unknownObservations":0}),
        );
        assert_eq!(review["providerTokenHours"], serde_json::json!(hours));
        assert_eq!(
            review["coverage"]["coverageEvents"][0]["missingObservations"],
            3
        );
        assert_eq!(
            review["timing"]["unknownReasons"],
            serde_json::json!({"tool:retired_interval":1,"tool:missing_end":1})
        );
    }
    let clipped = reader.performance_review(TimeRange::from_millis(DAY, DAY + 100)?, &filter)?;
    assert_eq!(clipped.get("providerTokenHours").is_none(), retire_review);
    // The global builder must choose the same first surviving observation
    // across a raw-ID reuse and retain all weights once detail has retired.
    let expected = reader.performance_review(TimeRange::all(), &UsageFilter::default())?;
    let mut builder = crate::GlobalReviewPublisher::open_at(root)?.expect("new global snapshot");
    assert_eq!(
        builder.publish()?,
        crate::GlobalReviewPublication::Published
    );
    let published = crate::GlobalReviewReader::open_at(root)?.expect("complete global review");
    assert_eq!(published.report(), &expected);
    Ok(())
}

#[test]
fn explicit_operation_conflicts_leave_published_frontier_and_canonical_journal_intact() {
    for conflict in ["kind", "identity", "timing", "terminal"] {
        let directory = tempdir().expect("directory");
        let root = directory.path();
        let journal = UsageJournal::new(root.join("events.jsonl"));
        let start = started("operation", "tool", /*at_ms*/ 100);
        journal
            .append_batch(vec![
                JournalPayload::Record(start.clone()),
                JournalPayload::Record(finished(
                    &start, /*at_ms*/ 500, /*duration_ms*/ 400,
                )),
            ])
            .expect("canonical lifecycle");
        let mut publisher = UsagePublisher::open_at(root).expect("publisher");
        let before = publisher.publish_batch(limits()).expect("valid projection");
        let mut fact = finished(&start, /*at_ms*/ 500, /*duration_ms*/ 400);
        fact.id = format!("conflict-{conflict}");
        match conflict {
            "kind" => fact.event = Some("model_request_finished".into()),
            "identity" => fact.repository_id = Some("other-repository".into()),
            "timing" => fact.started_at_ms = Some(101),
            "terminal" => fact.outcome = Some(UsageOutcome::Failed),
            _ => unreachable!("declared test cases"),
        }
        journal
            .append_record(fact)
            .expect("retain conflicting acknowledged fact");
        assert!(matches!(
            publisher.publish_batch(limits()),
            Err(crate::StorageError::InvalidData(_))
        ));
        assert_eq!(
            ManifestStore::new(root.join("manifest.json"))
                .load()
                .expect("restart"),
            before
        );
        assert_eq!(journal.checkpoint().expect("canonical head").sequence, 3);
        assert_eq!(all_operations(root, &descriptor(root, &before)).len(), 1);
    }
}

#[test]
fn classification_for_an_unknown_operation_remains_joinable_after_later_lifecycle_facts() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut correction = UsageRecord::new_millis(
        "unknown-target-classification",
        /*observed_at_ms*/ 1_000,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_operation("later-operation");
    correction.event = Some("classification_correction".into());
    correction.phase = Some("testing".into());
    correction.activity = Some("verification_review".into());
    correction.classification = Some("agent_corrected".into());
    journal
        .append_record(correction)
        .expect("retain explicit unknown target");
    let before = UsagePublisher::open_at(root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("classification may precede target capture");
    let before = descriptor(root, &before);
    assert!(before.partitions.is_empty());
    let mut start = started("later-operation", "tool", /*at_ms*/ 2_000);
    start.phase = None;
    start.activity = None;
    start.classification = None;
    journal
        .append_batch(vec![
            JournalPayload::Record(start.clone()),
            JournalPayload::Record(finished(
                &start, /*at_ms*/ 3_000, /*duration_ms*/ 1_000,
            )),
        ])
        .expect("later canonical lifecycle");
    let after = UsagePublisher::open_at(root)
        .expect("restart publisher")
        .publish_batch(limits())
        .expect("operation becomes resolvable");
    let after = descriptor(root, &after);
    assert_eq!(after.classification_files, before.classification_files);
    let source =
        parquet_source(root, &after.classification_files).expect("retained classification sidecar");
    let rows: Vec<ReviewClassification> = query_rows(
        &crate::duckdb_connection::open_in_memory().expect("connection"),
        &format!("SELECT * FROM {source} WHERE operation_id = 'later-operation'"),
        /*max_rows*/ 1,
    )
    .expect("unknown target remains available for operation join");
    assert_eq!(
        (rows[0].phase.as_deref(), rows[0].activity.as_deref()),
        (Some("testing"), Some("verification_review"))
    );
    let state = all_operations(root, &after).remove(0);
    assert_eq!((state.phase, state.activity), (None, None));
    assert_eq!(
        read_review_counts(root, &after, &ReviewCountScope::Global)
            .expect("earlier unknown-target correction classifies later canonical operation"),
        ReviewCounts {
            operations: 1,
            tools: 1,
            tool_completed: 1,
            ..ReviewCounts::default()
        }
    );
}
