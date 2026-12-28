#[path = "review_retention_work_tests.rs"]
mod work_tests;

use pretty_assertions::assert_eq;
use tempfile::tempdir;

use super::*;
use crate::JournalPayload;
use crate::JournalReadLimits;
use crate::RetentionPolicy;
use crate::TimeRange;
use crate::UsageCorrection;
use crate::UsageFilter;
use crate::UsageOutcome;
use crate::UsagePublisher;
use crate::UsageReader;
use crate::UsageRecord;
use crate::review_projection::load_review_operations;
use crate::review_state::ReviewClassification;
use crate::review_state::ReviewContribution;
use crate::review_storage::query_rows;

const DAY: i64 = 86_400_000;

fn publish(root: &Path) -> UsageManifest {
    UsagePublisher::open_at(root)
        .expect("publisher")
        .publish_batch(JournalReadLimits {
            max_bytes: 16 * 1024 * 1024,
            max_entries: REVIEW_PARTITION_SIZE as usize,
        })
        .expect("publish real journal")
}

fn token(id: &str, at: i64, thread: &str, input: u64) -> UsageRecord {
    let mut record = UsageRecord::new_millis(id, at, input, /*output_tokens*/ 1)
        .with_thread(thread)
        .with_repository("repository-a")
        .with_model("model-a");
    record.event = Some("token_observation".into());
    record.provider_total_tokens = Some(input + 1);
    record.coverage = Some("recorded".into());
    record
}

fn started(id: &str, at: i64, thread: &str) -> UsageRecord {
    let mut record = token(&format!("{id}:started"), at, thread, /*input*/ 0).with_operation(id);
    record.output_tokens = 0;
    record.provider_total_tokens = None;
    record.event = Some("tool_started".into());
    record.started_at_ms = Some(at);
    record.tool = Some("shell".into());
    record
}

fn finished(start: &UsageRecord) -> UsageRecord {
    let mut record = start.clone();
    record.id = record.id.replace(":started", ":finished");
    record.event = Some("tool_finished".into());
    record.ended_at_ms = record.started_at_ms.map(|at| at + 1_000);
    record.observed_at_ms = record.ended_at_ms;
    record.observed_at = record.ended_at_ms.expect("terminal time") / 1_000;
    record.duration_ms = Some(1_000);
    record.outcome = Some(UsageOutcome::Completed);
    record
}

fn descriptor(root: &Path) -> crate::review_projection::ReviewProjectionDescriptor {
    let manifest = ManifestStore::new(root.join("manifest.json"))
        .load()
        .expect("manifest");
    load_review_projection(root, &manifest)
        .expect("projection")
        .expect("published projection")
}

#[test]
fn advances_review_cutoff_without_a_projection() {
    let directory = tempdir().expect("directory");
    let mut manifest = UsageManifest::default();
    assert_eq!(
        retire(directory.path(), &mut manifest, 123, 456, "cutoff-test").expect("cutoff metadata"),
        (false, None)
    );
    assert_eq!(manifest.review_retention_cutoff_at_ms, Some(123));
}

#[test]
fn raw_index_origins_survive_mixed_retirement_and_cumulative_republication() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    for records in [
        vec![token("history", DAY, "active", /*input*/ 3)],
        vec![
            token("mixed-inactive", 11 * DAY, "inactive", /*input*/ 5),
            token("mixed-active", 11 * DAY + 1_000, "active", /*input*/ 7),
        ],
        vec![token("now", 14 * DAY, "active", /*input*/ 11)],
    ] {
        journal
            .append_batch(records.into_iter().map(JournalPayload::Record).collect())
            .expect("capture");
        publish(&root);
    }
    let before = UsageReader::open(home.path()).expect("pin before retirement");
    let mut maintenance = Default::default();
    for _ in 0..24 {
        crate::retention::maintain(
            &root,
            RetentionPolicy {
                raw_retention_days: 7,
                inactive_chat_days: 1,
            },
            14 * DAY,
            &mut maintenance,
        )
        .expect("retire real mixed data");
    }
    let retired = UsageReader::open(home.path()).expect("pin retirement");
    assert!(retired.manifest().retired_observations >= 2);
    assert!(retired.manifest().retired_review_contributions >= 2);
    let filter = UsageFilter::default().for_repository("repository-a");
    let recent = TimeRange::from_millis(11 * DAY, 12 * DAY).expect("recent window");
    assert_eq!(
        before.totals(recent, &filter).expect("earlier pin"),
        crate::UsageTotals {
            input_tokens: 12,
            output_tokens: 2,
            records: 2,
            ..Default::default()
        }
    );
    assert_eq!(
        retired.totals(recent, &filter).expect("retained detail"),
        crate::UsageTotals {
            input_tokens: 12,
            output_tokens: 2,
            records: 2,
            ..Default::default()
        }
    );
    journal
        .append_batch(vec![JournalPayload::Correction(UsageCorrection::new(
            "late-fix",
            "mixed-active",
            14 * DAY / 1_000 + 1,
            /*input_tokens_delta*/ 2,
            /*output_tokens_delta*/ 0,
            "retained target",
        ))])
        .expect("late correction");
    publish(&root);
    journal
        .append_batch(vec![JournalPayload::Record(token(
            "resumed",
            14 * DAY + 2_000,
            "active",
            /*input*/ 13,
        ))])
        .expect("new facts");
    publish(&root);
    let resumed = UsageReader::open(home.path()).expect("pin republication");
    for (range, expected) in [
        (
            recent,
            crate::UsageTotals {
                input_tokens: 14,
                output_tokens: 2,
                records: 2,
                ..Default::default()
            },
        ),
        (
            TimeRange::from_millis(11 * DAY + 500, 11 * DAY + 1_500)
                .expect("partial retained hour"),
            crate::UsageTotals {
                input_tokens: 9,
                output_tokens: 1,
                records: 1,
                ..Default::default()
            },
        ),
        (
            TimeRange::from_millis(14 * DAY, 15 * DAY).expect("current window"),
            crate::UsageTotals {
                input_tokens: 24,
                output_tokens: 2,
                records: 2,
                ..Default::default()
            },
        ),
        (
            TimeRange::all(),
            crate::UsageTotals {
                input_tokens: 41,
                output_tokens: 5,
                records: 5,
                ..Default::default()
            },
        ),
    ] {
        assert_eq!(
            resumed.totals(range, &filter).expect("selected totals"),
            expected
        );
        assert_eq!(
            crate::reader_query::tests::full_index_totals(&resumed, range, &filter)
                .expect("full raw index"),
            expected
        );
        assert_eq!(
            resumed
                .prepare_window(range, &filter)
                .expect("prepared")
                .summary()
                .expect("summary"),
            resumed.summary(range, &filter).expect("raw summary")
        );
    }
    crate::reader_query::tests::assert_generation_bounds(&resumed).expect("retained shard bounds");
    assert_eq!(
        retired
            .totals(recent, &filter)
            .expect("earlier retirement pin"),
        crate::UsageTotals {
            input_tokens: 12,
            output_tokens: 2,
            records: 2,
            ..Default::default()
        }
    );
}

#[test]
fn mixed_detail_retires_without_losing_live_membership_or_resumed_chat_totals() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let old = started("old", DAY, "active");
    let idle = started("idle", 9 * DAY, "idle");
    let recent = started("recent", 11 * DAY, "active");
    let open = started("open", DAY, "active");
    let mut retired_classification =
        token("class-old", 11 * DAY, "active", /*input*/ 0).with_operation("old");
    retired_classification.event = Some("classification_correction".into());
    retired_classification.activity = Some("diagnosis".into());
    retired_classification.output_tokens = 0;
    retired_classification.provider_total_tokens = None;
    let mut live_classification = retired_classification.clone();
    live_classification.id = "class-recent".into();
    live_classification.operation_id = Some("recent".into());
    live_classification.observed_at_ms = Some(DAY);
    live_classification.observed_at = DAY / 1_000;
    UsageJournal::new(root.join("events.jsonl"))
        .append_batch(
            [
                old.clone(),
                finished(&old),
                idle.clone(),
                finished(&idle),
                recent.clone(),
                finished(&recent),
                open,
                token("old-token", DAY, "active", /*input*/ 10),
                token("idle-token-a", 9 * DAY, "idle", /*input*/ 20),
                token(
                    "idle-token-b",
                    9 * DAY + 3_600_000,
                    "idle",
                    /*input*/ 30,
                ),
                token("recent-token", 11 * DAY, "active", /*input*/ 40),
                retired_classification,
                live_classification,
            ]
            .into_iter()
            .map(JournalPayload::Record)
            .collect(),
        )
        .expect("mixed captures");
    let initial = publish(&root);
    let pinned = UsageReader::open_at(&root).expect("pin original detail");
    let filter = UsageFilter::default().for_repository("repository-a");
    let expected = pinned
        .totals(TimeRange::all(), &filter)
        .expect("original totals");
    let expected_report = pinned
        .performance_review(TimeRange::all(), &filter)
        .expect("original operation statistics");
    let policy = RetentionPolicy {
        raw_retention_days: 7,
        inactive_chat_days: 2,
    };
    let mut maintenance = Default::default();
    for _ in 0..4 {
        crate::retention::maintain(&root, policy, 12 * DAY, &mut maintenance)
            .expect("background retention");
    }
    let retained = descriptor(&root);
    let connection = crate::duckdb_connection::open_in_memory().expect("query connection");
    let operations = load_review_operations(
        &root,
        &retained,
        &BTreeSet::from([
            "old".to_string(),
            "idle".to_string(),
            "recent".to_string(),
            "open".to_string(),
        ]),
        &connection,
    )
    .expect("rewritten operation lookup");
    assert!(retained.operation_id_index_file.is_some());
    assert!(retained.partitions[0].operation_id_bloom.is_empty());
    assert_eq!(
        retained.partitions[0].operation_sequences,
        Some(crate::operation_id_index::live_sequences(&operations))
    );
    assert_eq!(
        operations
            .iter()
            .map(|row| row.operation_id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["open", "recent"])
    );
    assert_eq!(
        (
            retained.retired_operation_rows,
            retained.partitions[0].operation_count,
            retained.partitions[0].open_operations
        ),
        (2, 2, 1)
    );
    let range = TimeRange::new(11 * DAY / 1_000, 12 * DAY / 1_000).expect("recent interval");
    let files = crate::review_index::select_review_files(&root, &retained, range, &filter)
        .expect("fresh membership routing");
    assert_eq!(files, vec![retained.partitions[0].file.clone()]);
    let classification_source =
        parquet_source(&root, &retained.classification_files).expect("live classification");
    let classes = query_rows::<ReviewClassification>(
        &connection,
        &format!("SELECT * FROM {classification_source}"),
        /*max_rows*/ 10,
    )
    .expect("classification targets");
    assert_eq!(
        classes
            .iter()
            .map(|row| row.operation_id.as_str())
            .collect::<Vec<_>>(),
        vec!["recent"]
    );
    let contribution_source = parquet_source(
        &root,
        &retained
            .contribution_fragments
            .iter()
            .map(|row| row.file.clone())
            .collect::<Vec<_>>(),
    )
    .expect("recent detail");
    let rows = query_rows_with_provenance::<ReviewContribution>(
        &connection,
        &format!("SELECT * FROM {contribution_source}"),
        /*max_rows*/ 20,
    )
    .expect("retained contributions");
    assert!(
        rows.iter()
            .all(|row| row.observed_at_ms >= 5 * DAY && row.thread_id.as_deref() != Some("idle"))
    );
    let restarted = UsageReader::open_at(&root).expect("restart retained reader");
    assert_eq!(
        restarted
            .totals(TimeRange::all(), &filter)
            .expect("summary totals"),
        expected
    );
    assert_eq!(
        pinned
            .totals(TimeRange::all(), &filter)
            .expect("pinned totals"),
        expected
    );
    assert_eq!(
        pinned.manifest().review_projection_file,
        initial.review_projection_file
    );
    let report = restarted
        .performance_review(TimeRange::all(), &filter)
        .expect("weighted old and current contributions");
    for section in [
        "counts",
        "operations",
        "operationsByActivity",
        "tools",
        "tokens",
    ] {
        assert_eq!(report[section], expected_report[section], "{section}");
    }
    assert_eq!(
        (
            &report["coverage"]["rawTokenObservations"],
            &report["coverage"]["collectionCompleteness"]
        ),
        (&serde_json::json!(4), &serde_json::json!("partial"))
    );
    let rollup_source =
        parquet_source(&root, &retained.contribution_rollup_files).expect("weighted rollups");
    let idle_rows = query_rows_with_provenance::<ReviewContribution>(
        &connection,
        &format!(
            "SELECT * FROM {rollup_source} WHERE thread_id = 'idle' AND event = 'token_observation'"
        ),
        /*max_rows*/ 10,
    )
    .expect("inactive lifetime rows");
    assert_eq!(idle_rows.len(), 1);
    assert_eq!(
        (idle_rows[0].observation_count, idle_rows[0].input_tokens),
        (Some(2), 50)
    );
    assert!(idle_rows[0].record_id.starts_with("review-lifetime:"));
    // Clip the inactive chat's grouped history between its two observations.
    // Only the summary needs the separate raw rollup to prove coverage.
    let tree = UsageFilter::default().for_threads(["idle".into(), "active".into()]);
    let clipped = TimeRange::from_millis(9 * DAY, 9 * DAY + 3_600_000).expect("first hour");
    let window = restarted
        .prepare_window(clipped, &tree)
        .expect("retained tree");
    let review = window.performance_review().expect("prepared review");
    assert_eq!(review["coverage"]["tokenTotals"], "partial_retention");
    let mut missing = UsageReader::open_at(&root).expect("independent reader");
    std::sync::Arc::make_mut(&mut missing.manifest).token_rollup_files =
        vec!["missing-rollup.parquet".into()];
    assert_eq!(
        missing
            .performance_review(clipped, &tree)
            .expect("review facts"),
        review
    );
    assert!(missing.prepare_window(clipped, &tree).is_err());
    assert!(missing.summary(clipped, &tree).is_err());
    assert_eq!(
        window.summary().expect("clipped summary"),
        restarted.summary(clipped, &tree).expect("raw summary")
    );
    UsageJournal::new(root.join("events.jsonl"))
        .append_record(token("resumed", 12 * DAY + 1, "idle", /*input*/ 7))
        .expect("resume chat");
    publish(&root);
    crate::retention::maintain(&root, policy, 12 * DAY + 1, &mut maintenance)
        .expect("retain resumed totals");
    let resumed = UsageReader::open_at(&root).expect("resumed reader");
    assert_eq!(
        resumed
            .totals(TimeRange::all(), &UsageFilter::default().for_thread("idle"))
            .expect("old plus new usage")
            .input_tokens,
        57
    );
    let after_resume = descriptor(&root);
    let source = parquet_source(&root, &after_resume.contribution_rollup_files)
        .expect("retained lifetime state");
    let rows = query_rows_with_provenance::<ReviewContribution>(
        &connection,
        &format!("SELECT * FROM {source} WHERE thread_id = 'idle' AND event = 'token_observation'"),
        /*max_rows*/ 10,
    )
    .expect("no hourly resurrection");
    assert_eq!(rows, idle_rows);
    // The same explicit ID may reappear after its earlier canonical row retired.
    // Raw observation IDs stay distinct and the original reader remains pinned.
    let mut reappeared = started("old", 12 * DAY + 2, "active");
    reappeared.id = "old:resumed:started".into();
    UsageJournal::new(root.join("events.jsonl"))
        .append_record(reappeared.clone())
        .expect("new incarnation");
    let latest = publish(&root);
    let reappeared_descriptor = descriptor(&root);
    let ids = BTreeSet::from(["old".to_string()]);
    assert_eq!(
        load_review_operations(&root, &reappeared_descriptor, &ids, &connection)
            .expect("new live incarnation"),
        vec![
            crate::ReviewOperation::from_fact(latest.watermark, &reappeared)
                .expect("new first sequence")
        ]
    );
    let original = load_review_projection(&root, &initial)
        .expect("pinned metadata")
        .expect("original projection");
    let old_rows = load_review_operations(&root, &original, &ids, &connection)
        .expect("pinned old incarnation");
    assert_eq!(
        (old_rows[0].first_sequence, old_rows[0].terminal_observed),
        (1, true)
    );
    assert_eq!(
        crate::review_counts::read_review_counts(
            &root,
            &reappeared_descriptor,
            &crate::review_counts::ReviewCountScope::Global
        )
        .expect("all-time count unchanged by index")
        .operations,
        5
    );
}

#[test]
fn retention_resolves_late_targets_before_opening_unneeded_history() -> Result<()> {
    let home = tempdir()?;
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut model = started("model", DAY, "active");
    model.event = Some("model_request_started".into());
    model.response_id = Some("late-response".into());
    let mut terminal = finished(&model);
    terminal.event = Some("model_request_finished".into());
    let mut class = started("model", DAY, "active").with_activity("coding", "implementation");
    class.id = "old-class".into();
    class.event = Some("classification_correction".into());
    journal.append_batch(vec![
        JournalPayload::Record(model),
        JournalPayload::Record(terminal),
        JournalPayload::Record(class.clone()),
        JournalPayload::Record(token("early", DAY, "active", /*input*/ 3)),
    ])?;
    let first = publish(&root).segment_files[0].clone();
    let mut late = token("late", 2 * DAY, "active", /*input*/ 7);
    late.response_id = Some("late-response".into());
    class.id = "new-class".into();
    class.observed_at_ms = Some(2 * DAY);
    class.observed_at = 2 * DAY / 1_000;
    class = class.with_activity("integration_testing", "testing");
    journal.append_batch(vec![
        JournalPayload::Record(late),
        JournalPayload::Record(class),
        JournalPayload::Correction(UsageCorrection::new(
            "a",
            "early",
            3 * DAY / 1_000,
            /*input_tokens_delta*/ 2,
            /*output_tokens_delta*/ 0,
            "early target",
        )),
        JournalPayload::Correction(UsageCorrection::new(
            "b",
            "late",
            3 * DAY / 1_000,
            /*input_tokens_delta*/ -4,
            /*output_tokens_delta*/ 0,
            "late target",
        )),
    ])?;
    let mut manifest = publish(&root);
    let mut projection = descriptor(&root);
    let width = crate::review_storage::MAX_PARQUET_FILES;
    // Repeat immutable inputs to span batches without hundreds of publications.
    // The final file has metadata but no readable schema. Binding all inputs
    // up front fails even though both targets are known after the second group.
    let unused = "unused.parquet";
    std::fs::write(root.join("segments").join(unused), b"unreadable")?;
    let second = manifest
        .segment_files
        .iter()
        .find(|file| **file != first)
        .expect("late raw file")
        .clone();
    manifest.segment_files = vec![second; 2 * width + 1];
    manifest.segment_files[width] = first;
    manifest.segment_files.push(unused.into());
    manifest.review_segment_contributions.clear();
    manifest.raw_admission_cutoff_at_ms = Some(5 * DAY);
    let late = projection
        .contribution_fragments
        .pop()
        .expect("late fragment");
    projection.contribution_fragments =
        vec![projection.contribution_fragments[0].clone(); 2 * width + 2];
    projection.contribution_fragments[width] = late;
    projection.contribution_fragments[2 * width + 1].file = unused.into();
    let latest = projection.classification_files.pop().expect("new taxonomy");
    projection.classification_files = vec![projection.classification_files[0].clone(); width];
    projection.classification_files.push(latest);
    let store = ManifestStore::new(root.join("manifest.json"));
    crate::review_storage::write_json(&root, "wide.json", &projection)?;
    manifest.review_projection_file = Some("wide.json".into());
    store.save(&manifest)?;
    let mut corrections = crate::correction_retention::Maintenance::default();
    assert!(!corrections.step(&root)?);
    maintain(&root, 5 * DAY, /*inactive_cutoff*/ 0)?;
    let mut manifest = store.load()?;
    assert_eq!(
        (
            manifest.retired_review_operations,
            manifest.retired_review_contributions
        ),
        (0, 0)
    );
    manifest.segment_files.clear();
    store.save(&manifest)?;
    assert!(!corrections.step(&root)?);
    assert_eq!(store.load()?.correction_files, manifest.correction_files);

    // Fold the second fragment with copies of the same corrections in a
    // later batch. Inherit the latest taxonomy and apply each delta once.
    projection.retention_scan_offset = width;
    projection.retention_scan_remaining = 1;
    crate::review_storage::write_json(&root, "late.json", &projection)?;
    manifest.review_projection_file = Some("late.json".into());
    manifest.correction_files = vec![manifest.correction_files[0].clone(); width + 1];
    store.save(&manifest)?;
    assert!(maintain(&root, 5 * DAY, /*inactive_cutoff*/ 0)?);
    let retained = descriptor(&root);
    let rollup = parquet_source(&root, &retained.contribution_rollup_files)?;
    let connection = crate::duckdb_connection::open_in_memory().map_err(query_error)?;
    let actual: (i64, String, u64) = connection.query_row(
        &format!("SELECT input_tokens, activity, provider_total_tokens FROM {rollup} WHERE event='token_observation'"),
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).map_err(query_error)?;
    assert_eq!(actual, (3, "integration_testing".into(), 8));
    Ok(())
}

#[test]
fn pending_correction_in_last_batch_keeps_only_its_target_until_resolved() -> Result<()> {
    let home = tempdir()?;
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal.append_batch(vec![
        JournalPayload::Record(token("ready", DAY, "old", /*input*/ 3)),
        JournalPayload::Record(token("waiting", DAY + 1, "old", /*input*/ 5)),
        JournalPayload::Correction(UsageCorrection::new(
            "settled",
            "ready",
            DAY / 1_000,
            /*input_tokens_delta*/ -1,
            /*output_tokens_delta*/ 2,
            "applied",
        )),
        JournalPayload::Correction(UsageCorrection::new(
            "last",
            "waiting",
            2 * DAY / 1_000,
            /*input_tokens_delta*/ 4,
            /*output_tokens_delta*/ -1,
            "delayed",
        )),
    ])?;
    let mut manifest = publish(&root);
    let expected = manifest.snapshot_totals.clone();
    let last = manifest
        .correction_files
        .pop()
        .expect("second correction hour");
    manifest.correction_files =
        vec![manifest.correction_files[0].clone(); crate::review_storage::MAX_PARQUET_FILES];
    manifest.correction_files.push(last);
    manifest.applied_correction_ids.remove("last");
    manifest.add_pending_correction("last");
    manifest.summaries_include_corrections = false;
    let store = ManifestStore::new(root.join("manifest.json"));
    store.save(&manifest)?;
    let policy = RetentionPolicy::default();
    for waiting in [true, false] {
        assert!(crate::token_rollup::compact_one(&root, policy, 12 * DAY)?);
        let reader = UsageReader::open_at(&root)?;
        let filter = UsageFilter::default();
        let page = reader.page(
            TimeRange::all(),
            &filter,
            crate::RecordKind::All,
            /*after*/ None,
            /*limit*/ 10,
        )?;
        assert_eq!(
            page.records
                .into_iter()
                .map(|record| record.id)
                .collect::<Vec<_>>(),
            if waiting {
                vec!["waiting".to_string()]
            } else {
                Vec::new()
            }
        );
        let rows = reader.repositories(
            TimeRange::all(),
            &filter,
            /*after*/ None,
            /*limit*/ 1,
        )?;
        assert_eq!(rows[0].totals, expected);
        if waiting {
            let mut manifest = store.load()?;
            assert!(manifest.acknowledge_correction("last"));
            manifest.applied_correction_ids.insert("last".into());
            manifest.summaries_include_corrections = true;
            store.save(&manifest)?;
        }
    }
    Ok(())
}

#[test]
fn signed_tokens_and_inherited_activity_survive_retirement_restart_and_chat_resume() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut model = started("model", DAY + 1_000, "idle").with_activity("coding", "implementation");
    model.event = Some("model_request_started".into());
    model.response_id = Some("provider-response".into());
    model.classification = Some("agent_declared".into());
    let mut model_end = finished(&model);
    model_end.event = Some("model_request_finished".into());
    let mut tool = started("tool", DAY + 2_000, "idle").with_activity("coding", "implementation");
    tool.classification = Some("agent_declared".into());
    tool.rework_of_operation_id = Some("earlier-operation".into());
    let mut observed = token("corrected-token", DAY + 1_500, "idle", /*input*/ 5)
        .with_operation("provider-response");
    observed.response_id = Some("provider-response".into());
    observed.output_tokens = 2;
    observed.cached_input_tokens = 3;
    observed.reasoning_output_tokens = 1;
    observed.provider_total_tokens = Some(7);
    observed.cost_provenance = Some(crate::UsageCostProvenance {
        estimated_api_equivalent_cost_micros: Some(23),
        input_cost_micros: Some(5),
        cached_input_cost_micros: Some(2),
        cache_write_cost_micros: Some(0),
        output_cost_micros: Some(16),
        reasoning_cost_micros: Some(8),
        ..Default::default()
    });
    let mut billed = token("billing-known", DAY + 700, "billing-only", /*input*/ 0);
    billed.actual_billing_micros = Some(11);
    let missing_bill = token(
        "billing-missing",
        DAY + 3_600_800,
        "billing-only",
        /*input*/ 0,
    );
    journal
        .append_batch(
            [
                model,
                model_end,
                tool.clone(),
                finished(&tool),
                observed,
                billed,
                missing_bill,
            ]
            .into_iter()
            .map(JournalPayload::Record)
            .collect(),
        )
        .expect("capture completed operations and provider usage");
    publish(&root);
    maintain(&root, 5 * DAY, /*inactive_cutoff*/ 0)
        .expect("review waits for raw observation retirement");
    let guarded = descriptor(&root);
    assert_eq!(guarded.retired_contribution_rows, 0);
    assert!(guarded.contribution_rollup_files.is_empty());
    assert!(!guarded.contribution_fragments.is_empty());
    let mut correction = UsageCorrection::new(
        "signed-adjustment",
        "corrected-token",
        2 * DAY / 1_000,
        /*input_tokens_delta*/ -9,
        /*output_tokens_delta*/ -4,
        "provider adjustment",
    );
    correction.cached_input_tokens_delta = -5;
    correction.reasoning_output_tokens_delta = -3;
    let mut classification = token("taxonomy", 2 * DAY, "idle", /*input*/ 0)
        .with_operation("model")
        .with_activity("integration_testing", "testing");
    classification.output_tokens = 0;
    classification.provider_total_tokens = None;
    classification.event = Some("classification_correction".into());
    classification.classification = Some("agent_corrected".into());
    journal
        .append_batch(vec![
            JournalPayload::Correction(correction),
            JournalPayload::Record(classification),
        ])
        .expect("late token and taxonomy corrections");
    publish(&root);
    let filter = UsageFilter::default()
        .for_repository("repository-a")
        .for_thread("idle");
    let before = UsageReader::open_at(&root).expect("before reader");
    let expected = before
        .performance_review(TimeRange::all(), &filter)
        .expect("original report");
    let expected_summary = before
        .summary(TimeRange::all(), &filter)
        .expect("original summary");
    let billing_filter = UsageFilter::default().for_thread("billing-only");
    let hours = TimeRange::from_millis(DAY, 3 * DAY).expect("retained hours");
    let original = before
        .performance_review(hours, &filter)
        .expect("original hourly evidence");
    assert_eq!(
        original["providerTokenHours"],
        serde_json::json!([
            {"startMs":DAY,"measuredTokens":7,"observationCount":1,"unknownObservations":0,"phases":{"testing":7}}
        ])
    );
    let billing_before = before
        .performance_review(TimeRange::all(), &billing_filter)
        .expect("individual billing observations");
    assert_eq!(
        billing_before["cost"]["actualBillingMicros"],
        serde_json::json!({"measured":11,"exact":null,"unknown":1})
    );
    let policy = RetentionPolicy::default();
    let mut maintenance = Default::default();
    for _ in 0..6 {
        crate::retention::maintain(&root, policy, 12 * DAY, &mut maintenance)
            .expect("retire original detail");
    }
    let retained = descriptor(&root);
    assert!(retained.partitions.is_empty());
    assert!(retained.contribution_fragments.is_empty());
    assert!(!retained.operation_rollup_files.is_empty());
    let after = UsageReader::open_at(&root).expect("restart retained reader");
    let actual = after
        .performance_review(TimeRange::all(), &filter)
        .expect("retained report");
    let billing_after = after
        .performance_review(TimeRange::all(), &billing_filter)
        .expect("retained mixed billing availability");
    let lifetime = after
        .performance_review(hours, &billing_filter)
        .expect("lifetime token group");
    assert_eq!(lifetime["tokens"][0]["measuredTokens"], 2);
    assert!(lifetime.get("providerTokenHours").is_none());
    assert_eq!(
        billing_after["cost"]["actualBillingMicros"],
        serde_json::json!({"measured":11,"exact":null,"unknown":2})
    );
    for report in [&billing_before, &billing_after] {
        assert_eq!(
            serde_json::json!({"observations":report["contextSize"]["observations"],
            "estimate":report["cost"]["estimatedApiEquivalentCostMicros"],
            "unknownObservations":report["cost"]["unknownObservations"]}),
            serde_json::json!({"observations":2,"estimate":{"measured":0,"exact":null,"unknown":2},
                "unknownObservations":2})
        );
    }
    for report in [&expected, &actual] {
        let cost = &report["cost"];
        assert_eq!(
            serde_json::json!({
                "estimate":cost["estimatedUsdMicros"],"price":cost["inputUsdMicros"],
                "output":cost["outputUsdMicros"],"reasoning":cost["reasoningUsdMicros"],
                "reason":cost["unavailableReasons"]["token_components_corrected"],
                "observations":cost["unknownObservations"],"tokens":cost["unknownTokens"]
            }),
            serde_json::json!({"estimate":null,"price":null,"output":null,"reasoning":null,
                "reason":1,"observations":1,"tokens":7})
        );
        assert_eq!(
            serde_json::json!({"input":report["cost"]["inputTokens"],
                "cached":report["cost"]["cachedInputTokens"],"output":report["cost"]["outputTokens"],
                "reasoning":report["cost"]["reasoningTokens"],"uncached":report["cost"]["uncachedInputTokens"]}),
            serde_json::json!({"input":-4,"cached":-2,"output":-2,"reasoning":-2,"uncached":-2})
        );
    }
    for section in [
        "counts",
        "operations",
        "operationsByActivity",
        "tools",
        "tokens",
        "tokensByActivity",
    ] {
        assert_eq!(actual[section], expected[section], "{section}");
    }
    assert_eq!(
        actual["coverage"]["retainedAggregateOperations"],
        serde_json::json!(2)
    );
    assert_eq!(
        actual["counts"]["interval_sum_ms"],
        serde_json::json!(2_000)
    );
    assert_eq!(actual["links"]["reworkOperations"], serde_json::json!(1));
    assert_eq!(actual["links"]["omittedOperations"], serde_json::json!(1));
    let summary = after
        .summary(TimeRange::all(), &filter)
        .expect("intersected retained totals");
    for section in [
        "inputTokens",
        "cachedInputTokens",
        "outputTokens",
        "reasoningOutputTokens",
        "counts",
    ] {
        assert_eq!(summary[section], expected_summary[section], "{section}");
    }
    assert_eq!(
        (
            summary["inputTokens"].clone(),
            summary["cachedInputTokens"].clone(),
            summary["outputTokens"].clone(),
            summary["reasoningOutputTokens"].clone()
        ),
        (
            serde_json::json!(-4),
            serde_json::json!(-2),
            serde_json::json!(-2),
            serde_json::json!(-2)
        )
    );
    assert!(
        after
            .operation_page(
                TimeRange::all(),
                &filter,
                crate::OperationSelection::All,
                /*after*/ None,
                /*limit*/ 20
            )
            .expect("retained operation page")
            .data
            .is_empty()
    );
    let connection = crate::duckdb_connection::open_in_memory().expect("inspect aggregates");
    let source = parquet_source(&root, &retained.operation_rollup_files).expect("aggregate files");
    let rows = query_rows::<serde_json::Value>(
        &connection,
        &format!("SELECT * FROM {source}"),
        /*max_rows*/ 10,
    )
    .expect("id-free grouped statistics");
    assert!(rows.iter().all(|row| row.get("operation_id").is_none()
        && row.get("response_id").is_none()
        && row["bucket_at_ms"].is_null()));
    let finite = after
        .performance_review(
            TimeRange::from_millis(DAY, 3 * DAY).expect("old interval"),
            &filter,
        )
        .expect("truthful discarded interval");
    assert_eq!(
        finite["coverage"]["operationStatistics"],
        serde_json::json!("partial_retention")
    );
    let resumed =
        started("resumed-tool", 12 * DAY + 1_000, "idle").with_activity("coding", "implementation");
    journal
        .append_batch(vec![
            JournalPayload::Record(resumed.clone()),
            JournalPayload::Record(finished(&resumed)),
        ])
        .expect("resume original chat");
    publish(&root);
    crate::retention::maintain(&root, policy, 12 * DAY + 2_000, &mut maintenance)
        .expect("maintain resumed chat");
    let resumed = UsageReader::open_at(&root)
        .expect("restart resumed reader")
        .performance_review(TimeRange::all(), &filter)
        .expect("old plus new statistics");
    assert_eq!(resumed["counts"]["operations"], serde_json::json!(3));
    assert_eq!(
        resumed["counts"]["interval_sum_ms"],
        serde_json::json!(3_000)
    );
    assert_eq!(resumed["tokens"], actual["tokens"]);
    assert_eq!(resumed["tokensByActivity"], actual["tokensByActivity"]);
}

#[test]
fn scan_revisits_old_fragments_while_publication_keeps_adding_work() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    for (id, at) in [("first", DAY), ("second", 2 * DAY)] {
        journal
            .append_record(token(id, at, "active", /*input*/ 1))
            .expect("capture");
        publish(&root);
    }
    assert!(!maintain(&root, /*cutoff*/ 0, /*inactive_cutoff*/ 0).expect("initial scan"));
    assert_eq!(descriptor(&root).retention_scan_remaining, 1);
    let policy = RetentionPolicy {
        raw_retention_days: 7,
        inactive_chat_days: 30,
    };
    let mut maintenance = Default::default();
    for id in ["third", "fourth"] {
        let before = descriptor(&root);
        journal
            .append_record(token(id, 12 * DAY, "active", /*input*/ 1))
            .expect("ongoing capture");
        publish(&root);
        let published = descriptor(&root);
        assert_eq!(
            (
                published.retention_scan_offset,
                published.retention_scan_remaining
            ),
            (
                before.retention_scan_offset,
                before.retention_scan_remaining
            ),
            "new contributions must preserve the frozen scan"
        );
        crate::retention::maintain(&root, policy, 12 * DAY, &mut maintenance)
            .expect("resume frozen scan after publication");
    }
    // A time-sliced wake can end after one step. Review rows stay protected
    // until raw retirement, so allow a second scan to revisit those rows.
    let mut retained = descriptor(&root);
    for _ in 0..2 * retained.contribution_fragments.len() {
        if retained.retired_contribution_rows >= 2 {
            break;
        }
        crate::retention::maintain(&root, policy, 12 * DAY, &mut maintenance)
            .expect("revisit contributions after raw retirement");
        retained = descriptor(&root);
    }
    assert_eq!(retained.retired_contribution_rows, 2);
    assert_eq!(retained.contribution_fragments.len(), 2);
}

#[test]
fn prepared_retirement_rejects_unpublished_corrections_and_same_generation_changes() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(token("old", DAY, "active", /*input*/ 10))
        .expect("capture");
    let original = publish(&root);
    let guard = crate::storage_file::open_read_write(&root.join("events.lock")).expect("writer");
    guard.lock().expect("capture in progress");
    let job = ReviewRetentionJob::prepare(&root, 5 * DAY, /*inactive_cutoff*/ 0)
        .expect("prepare during capture")
        .expect("old detail");
    assert!(!job.install().expect("yield to the active journal writer"));
    drop(guard);
    let store = ManifestStore::new(root.join("manifest.json"));
    assert_eq!(store.load().expect("original remains installed"), original);
    assert!(
        std::fs::read_dir(&root)
            .expect("staged files")
            .all(|entry| !entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .starts_with("manifest.tmp-"))
    );
    let job = ReviewRetentionJob::prepare(&root, 5 * DAY, /*inactive_cutoff*/ 0)
        .expect("prepare pinned retirement")
        .expect("old detail");
    journal
        .append_correction(UsageCorrection::new(
            "late",
            "old",
            12 * DAY / 1_000,
            /*input_tokens_delta*/ 5,
            /*output_tokens_delta*/ 0,
            "captured during preparation",
        ))
        .expect("pending correction");
    assert!(!job.install().expect("reject unpublished correction race"));
    assert_eq!(
        ManifestStore::new(root.join("manifest.json"))
            .load()
            .expect("unchanged publication"),
        original
    );
    assert!(
        ReviewRetentionJob::prepare(&root, 5 * DAY, /*inactive_cutoff*/ 0)
            .expect("defer for backlog")
            .is_none()
    );
    publish(&root);
    let job = ReviewRetentionJob::prepare(&root, 5 * DAY, /*inactive_cutoff*/ 0)
        .expect("prepare again")
        .expect("old detail remains");
    let mut changed = store.load().expect("source");
    changed.correction_retention_cutoff_at_ms = Some(7 * DAY);
    store
        .save(&changed)
        .expect("same generation metadata change");
    assert!(!job.install().expect("reject stale metadata"));
    assert_eq!(store.load().expect("preserved concurrent change"), changed);
}

#[test]
fn large_publication_fragments_retire_without_a_partition_sized_decode_limit() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let count = REVIEW_PARTITION_SIZE + 1;
    let mut records = vec![JournalPayload::Record(token(
        "old", DAY, "active", /*input*/ 1,
    ))];
    for index in 0..count {
        records.push(JournalPayload::Record(token(
            &format!("recent-{index}"),
            11 * DAY,
            "active",
            /*input*/ 1,
        )));
        let mut classification = started(&format!("unknown-{index}"), DAY, "active");
        classification.event = Some("classification_correction".into());
        records.push(JournalPayload::Record(classification));
    }
    UsageJournal::new(root.join("events.jsonl"))
        .append_batch(records)
        .expect("large capture batch");
    UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(JournalReadLimits {
            max_entries: (2 * count + 1) as usize,
            max_bytes: 64 * 1024 * 1024,
        })
        .expect("larger bounded publication");
    let mut maintenance = Default::default();
    for _ in 0..3 {
        crate::retention::maintain(
            &root,
            RetentionPolicy {
                raw_retention_days: 7,
                inactive_chat_days: 30,
            },
            12 * DAY,
            &mut maintenance,
        )
        .expect("SQL retirement after raw detail expires");
    }
    let retained = descriptor(&root);
    assert!(retained.classification_files.is_empty());
    let source = parquet_source(
        &root,
        &retained
            .contribution_fragments
            .iter()
            .map(|row| row.file.clone())
            .collect::<Vec<_>>(),
    )
    .expect("retained large fragment");
    let connection = crate::duckdb_connection::open_in_memory().expect("connection");
    let (rows, minimum): (u64, i64) = connection
        .query_row(
            &format!("SELECT count(*), min(observed_at_ms) FROM {source}"),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("remaining contribution bounds");
    assert_eq!(
        (rows, minimum, retained.retired_contribution_rows),
        (count, 11 * DAY, count + 1)
    );
}

#[test]
fn retry_waits_and_attempt_counts_survive_retention_without_inflating_execution() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let mut first = started("first-attempt", DAY, "retrying");
    first.event = Some("model_request_started".into());
    first.tool = None;
    first.attempt_number = Some(1);
    let mut first_finished = finished(&first);
    first_finished.event = Some("model_request_finished".into());
    first_finished.outcome = Some(UsageOutcome::Failed);
    let mut wait = started("retry-timer", DAY + 1_000, "retrying");
    wait.event = Some("retry_wait_started".into());
    wait.tool = Some("http_retry".into());
    wait.retry_of_operation_id = first.operation_id.clone();
    let mut wait_finished = finished(&wait);
    wait_finished.event = Some("retry_wait_finished".into());
    let mut second = started("second-attempt", DAY + 2_000, "retrying");
    second.event = Some("model_request_started".into());
    second.tool = None;
    second.attempt_number = Some(2);
    second.retry_of_operation_id = first.operation_id.clone();
    second.rework_of_operation_id = Some("prior-explicit-redo".into());
    let mut second_finished = finished(&second);
    second_finished.event = Some("model_request_finished".into());
    second_finished.response_id = Some("recovered-response".into());
    let mut usage = token("tokens", DAY + 3_000, "retrying", /*input*/ 10);
    usage.response_id = second_finished.response_id.clone();
    UsageJournal::new(root.join("events.jsonl"))
        .append_batch(
            [
                first,
                first_finished,
                wait,
                wait_finished,
                second,
                second_finished,
                usage,
            ]
            .into_iter()
            .map(JournalPayload::Record)
            .collect(),
        )
        .expect("capture retry chain");
    publish(&root);
    let filter = UsageFilter::default();
    let summary = UsageReader::open_at(&root)
        .expect("reader")
        .summary(TimeRange::all(), &filter)
        .expect("cached summary counts");
    assert_eq!(
        (
            &summary["counts"]["operations"],
            &summary["counts"]["modelRequests"],
            &summary["counts"]["tools"]
        ),
        (
            &serde_json::json!(2),
            &serde_json::json!(2),
            &serde_json::json!(0)
        )
    );
    let initial = UsageReader::open_at(&root)
        .expect("reader")
        .performance_review(TimeRange::all(), &filter)
        .expect("retry report");
    assert_eq!(
        (
            &initial["counts"]["operations"],
            &initial["counts"]["model_requests"],
            &initial["counts"]["interval_sum_ms"],
            &initial["links"]["retryOperations"],
            &initial["links"]["observedAttempts"],
            &initial["links"]["reworkOperations"],
        ),
        (
            &serde_json::json!(2),
            &serde_json::json!(2),
            &serde_json::json!(2_000),
            &serde_json::json!(1),
            &serde_json::json!(2),
            &serde_json::json!(1)
        )
    );
    assert_eq!(
        initial["waits"],
        serde_json::json!([
            {"reason":"http_retry","outcome":"completed","count":1,"measuredWaitMs":1_000,"unknownIntervals":0}
        ])
    );
    assert_eq!(
        initial["outcomes"]["totals"]["recordedWaitMs"]["measured"],
        serde_json::json!(1_000)
    );
    let clipped = UsageReader::open_at(&root)
        .expect("reader")
        .performance_review(
            TimeRange::from_millis(DAY + 1_250, DAY + 1_750).expect("timer interval"),
            &filter,
        )
        .expect("clipped retry wait");
    assert_eq!(
        (
            &clipped["counts"]["operations"],
            &clipped["counts"]["interval_sum_ms"],
            &clipped["outcomes"]["totals"]["recordedWaitMs"]["measured"]
        ),
        (
            &serde_json::json!(0),
            &serde_json::json!(0),
            &serde_json::json!(500)
        )
    );
    let mut maintenance = Default::default();
    for _ in 0..4 {
        crate::retention::maintain(
            &root,
            RetentionPolicy {
                raw_retention_days: 7,
                inactive_chat_days: 2,
            },
            12 * DAY,
            &mut maintenance,
        )
        .expect("retain operation statistics");
    }
    let retained_summary = UsageReader::open_at(&root)
        .expect("reader")
        .summary(TimeRange::all(), &filter)
        .expect("retained cached counts");
    assert_eq!(retained_summary["counts"], summary["counts"]);
    let retained = UsageReader::open_at(&root)
        .expect("retained reader")
        .performance_review(TimeRange::all(), &filter)
        .expect("retained retry report");
    assert_eq!(retained["counts"], initial["counts"]);
    assert_eq!(retained["waits"], initial["waits"]);
    assert_eq!(retained["links"]["retryOperations"], serde_json::json!(1));
    assert_eq!(retained["links"]["observedAttempts"], serde_json::json!(2));
    assert_eq!(retained["links"]["sample"], serde_json::json!([]));
    assert_eq!(retained["links"]["omittedOperations"], serde_json::json!(1));
    assert_eq!(retained["coverage"]["waits"], serde_json::json!("partial"));
    assert!(retained["outcomes"]["totals"]["recordedWaitMs"]["exact"].is_null());
    // Retain a separate pre-extension Parquet fixture; never rewrite a published segment.
    let connection = crate::duckdb_connection::open_in_memory().expect("legacy fixture connection");
    let mut legacy = descriptor(&root);
    let source =
        parquet_source(&root, &legacy.operation_rollup_files).expect("retained aggregates");
    let legacy_rollup = "legacy-operation-rollup.parquet";
    crate::review_storage::write_query(
        &connection,
        &root,
        legacy_rollup,
        &format!(
            "SELECT * EXCLUDE (retry_operations,observed_attempts,linked_operations) FROM {source}"
        ),
    )
    .expect("pre-extension aggregate columns");
    legacy.operation_rollup_files = vec![legacy_rollup.into()];
    let legacy_descriptor = "review-projection-legacy-fixture.json";
    crate::review_storage::write_json(&root, legacy_descriptor, &legacy)
        .expect("legacy descriptor");
    let store = ManifestStore::new(root.join("manifest.json"));
    let mut manifest = store.load().expect("manifest");
    manifest.review_projection_file = Some(legacy_descriptor.into());
    store
        .save(&manifest)
        .expect("select isolated legacy fixture");
    let legacy_report = UsageReader::open_at(&root)
        .expect("legacy reader")
        .performance_review(TimeRange::all(), &filter)
        .expect("legacy aggregates remain readable");
    assert_eq!(
        legacy_report["links"]["reworkOperations"],
        serde_json::json!(1)
    );
    assert_eq!(
        legacy_report["links"]["omittedOperations"],
        serde_json::json!(1)
    );
    assert_eq!(
        legacy_report["links"]["retryCoverage"],
        serde_json::json!("unobserved")
    );
    assert_eq!(
        legacy_report["links"]["unknownAttemptOperations"],
        serde_json::json!(2)
    );
    assert!(legacy_report["links"]["retryOperations"].is_null());
}

#[test]
fn whole_partition_retirement_and_reappearance_keep_old_index_addresses_dead() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let old = started("repeat", DAY, "active");
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_batch(vec![
            JournalPayload::Record(old.clone()),
            JournalPayload::Record(finished(&old)),
        ])
        .expect("old incarnation");
    let initial = publish(&root);
    let pinned = UsageReader::open_at(&root).expect("pin original index graph");
    let policy = RetentionPolicy {
        raw_retention_days: 7,
        inactive_chat_days: 7,
    };
    // Exercise real raw/review retirement while deliberately leaving the
    // independent index-maintenance step pending, as a publisher can observe.
    for _ in 0..4 {
        crate::token_rollup::compact_one(&root, policy, 12 * DAY).expect("bounded retirement");
    }
    let retired = descriptor(&root);
    assert!(retired.partitions.is_empty());
    let stale = crate::operation_id_index::load(&root, &retired)
        .expect("index")
        .expect("fresh format");
    assert_eq!(stale.runs.len(), 1);
    let mut next = started("repeat", 12 * DAY, "active");
    next.id = "repeat:resumed:started".into();
    journal
        .append_record(next.clone())
        .expect("new observation identity");
    let latest = publish(&root);
    let current = descriptor(&root);
    let connection = crate::duckdb_connection::open_in_memory().expect("connection");
    let ids = BTreeSet::from(["repeat".to_string()]);
    let expected =
        vec![crate::ReviewOperation::from_fact(latest.watermark, &next).expect("new incarnation")];
    assert_eq!(
        load_review_operations(&root, &current, &ids, &connection)
            .expect("no old address resurrection"),
        expected
    );
    let mut maintenance = crate::operation_id_maintenance::Maintenance::default();
    for _ in 0..4 {
        maintenance
            .step(&root, /*max_entries*/ 1)
            .expect("bounded empty-run retirement");
    }
    let compacted = descriptor(&root);
    assert_eq!(
        crate::operation_id_index::load(&root, &compacted)
            .expect("index")
            .expect("indexed")
            .runs
            .len(),
        1
    );
    assert_eq!(
        load_review_operations(&root, &compacted, &ids, &connection).expect("after prune"),
        expected
    );
    let original = load_review_projection(&root, &initial)
        .expect("metadata")
        .expect("pinned projection");
    assert_eq!(
        load_review_operations(&root, &original, &ids, &connection).expect("old view survives")[0]
            .first_sequence,
        1
    );
    drop(pinned);
}
