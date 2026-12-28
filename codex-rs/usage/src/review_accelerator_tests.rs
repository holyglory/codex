use std::fs;
use std::fs::File;
use std::sync::Arc;

use pretty_assertions::assert_eq;

use super::*;
use crate::Result;
use crate::UsageJournal;
use crate::UsagePublisher;
use crate::UsageReader;
use crate::operation_id_index;
use crate::review_compaction::tests::publish;
use crate::review_projection::load_review_projection;

type Observer = Box<dyn FnOnce() -> Result<()>>;
thread_local! {
    // Pause only the maintenance pass on this test's own thread.
    pub(super) static AFTER_PRIMARY: std::cell::Cell<Option<Observer>> = const {
        std::cell::Cell::new(None)
    };
    pub(super) static INDEXED_OBSERVATIONS: std::cell::Cell<Option<u64>> = const {
        std::cell::Cell::new(None)
    };
}

#[test]
fn global_analytics_only_reopens_a_replaced_partition_for_an_exact_journal_hit() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut start = crate::UsageRecord::new_millis(
        "start", /*observed_at_ms*/ 1_000, /*input_tokens*/ 0, /*output_tokens*/ 0,
    )
    .with_operation("ongoing")
    .with_thread("thread");
    start.event = Some("model_request_started".into());
    start.started_at_ms = Some(1_000);
    journal.append_record(start.clone())?;
    let manifest =
        UsagePublisher::open_at(root)?.publish_batch(crate::reader::REPORT_TAIL_LIMITS)?;
    let descriptor = load_review_projection(root, &manifest)?.unwrap();
    assert!(descriptor.operation_id_index_file.is_some());
    let file = &descriptor.partitions[0].file;
    let original = root.join("segments").join(file);
    let saved = fs::read(&original)?;
    let range = TimeRange::all();
    let filter = UsageFilter::default();
    let expected = UsageReader::open_at(root)?.performance_review(range, &filter)?;

    // Use the real marker, checksum and pin path for a one-row run without
    // manufacturing hundreds of thousands of records to trigger maintenance.
    let mut index = Index::default();
    {
        let mut writer = storage::Writer::acquire(root)?.unwrap();
        index.operations.push(writer.write_run(
            storage::Contents::Parquet,
            &mut [file.clone()],
            /*rows*/ 1,
            i64::MIN,
            i64::MAX,
            |path| fs::write(path, &saved).map_err(Into::into),
        )?);
        // The first complete claim wins in index order. A lost marker and
        // a competing merge must leave the other source available verbatim.
        let competing = writer.write_run(
            storage::Contents::Parquet,
            &mut [file.clone(), "other".into()],
            /*rows*/ 2,
            i64::MIN,
            i64::MAX,
            |path| fs::write(path, &saved).map_err(Into::into),
        )?;
        let mut lost = competing.clone();
        lost.file = "missing.parquet".into();
        let mut candidates = vec![lost, index.operations[0].clone(), competing];
        // Cancel after the first valid marker. Even a ready sibling must
        // not enter the caller's selection, or hold the join open.
        let (ready, started) = std::sync::mpsc::sync_channel(/*bound*/ 0);
        let (resume, wait) = std::sync::mpsc::sync_channel(/*bound*/ 0);
        let inputs = &candidates;
        let (guard, read) = crate::cancellable_read(move || {
            let mut visits = 0;
            let result = storage::read_source_markers(root, inputs, |_, _, _| {
                visits += 1;
                if visits == 1 {
                    ready.send(()).unwrap();
                    wait.recv().unwrap();
                }
            });
            (visits, result)
        });
        let (visits, result) = std::thread::scope(|scope| {
            scope.spawn(move || {
                started.recv().unwrap();
                drop(guard);
                resume.send(()).unwrap();
            });
            read().unwrap()
        });
        assert_eq!(visits, 1);
        assert!(
            matches!(result, Err(crate::StorageError::InvalidData(message)) if message == "usage read cancelled")
        );
        let mut verified = pins::Primaries::new();
        let remaining = reconcile(
            root,
            &mut candidates,
            [file.as_str(), "other"].into_iter(),
            &mut verified,
        )?;
        assert_eq!(remaining, HashSet::from(["other"]));
        assert_eq!(
            candidates.iter().map(|run| &run.file).collect::<Vec<_>>(),
            vec![&index.operations[0].file]
        );
        assert_eq!(
            verified.keys().collect::<Vec<_>>(),
            vec![&index.operations[0].file]
        );
        writer.publish(&mut index)?;
    }
    let publish_report = || {
        crate::GlobalReviewPublisher::open_at(root)?
            .unwrap()
            .publish()
    };
    let report = || crate::GlobalReviewReader::open_at(root).map(Option::unwrap);
    fs::write(&original, b"invalid unused footer")?;
    assert_eq!(publish_report()?, crate::GlobalReviewPublication::Published);
    assert_eq!(report()?.report(), &expected);

    // A new lifecycle ID misses the exact index. The old file is still
    // unnecessary. If the run loses its proof the original is required.
    start.id = "new-start".into();
    journal.append_record(start.with_operation("new"))?;
    let marker = root
        .join("clustered-review")
        .join(&index.operations[0].file);
    let held = root.join("held-marker");
    fs::rename(&marker, &held)?;
    assert!(matches!(
        publish_report(),
        Err(crate::StorageError::InvalidData(_))
    ));
    assert_eq!(report()?.report(), &expected);
    fs::rename(&held, &marker)?;
    assert_eq!(publish_report()?, crate::GlobalReviewPublication::Published);
    let previous = fs::read(root.join(crate::global_review::PUBLICATION))?;

    // A late completion of the original operation must use its exact
    // canonical state. Fail before opening DuckDB and retain the prior result.
    let mut finish = crate::UsageRecord::new_millis(
        "finish", /*observed_at_ms*/ 2_000, /*input_tokens*/ 7, /*output_tokens*/ 2,
    )
    .with_operation("ongoing");
    finish.event = Some("model_request_finished".into());
    finish.ended_at_ms = Some(2_000);
    journal.append_record(finish)?;
    {
        let mut publisher = crate::GlobalReviewPublisher::open_at(root)?.unwrap();
        assert!(matches!(
            publisher.publish(),
            Err(crate::StorageError::InvalidData(_))
        ));
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with("global-review-work-")
            {
                assert!(!entry.path().join("report.duckdb").exists());
            }
        }
    }
    assert_eq!(
        fs::read(root.join(crate::global_review::PUBLICATION))?,
        previous
    );
    fs::write(&original, saved)?;
    fs::rename(&marker, &held)?;
    let expected = UsageReader::open_at(root)?.performance_review(range, &filter)?;
    fs::rename(&held, &marker)?;
    assert_eq!(publish_report()?, crate::GlobalReviewPublication::Published);
    assert_eq!(report()?.report(), &expected);
    assert_eq!(report()?.snapshot().included_journal_watermark, 3);
    Ok(())
}

#[test]
fn typed_measurements_match_canonical_rates_context_and_late_deltas() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root)?;
    let at = 1_796_947_200_000i64;
    let limits = crate::reader::REPORT_TAIL_LIMITS;
    let token = |id: &str| {
        let mut row = crate::UsageRecord::new_millis(
            id, at, /*input_tokens*/ 5, /*output_tokens*/ 2,
        )
        .with_thread("priced");
        row.event = Some("token_observation".into());
        row.provider_total_tokens = Some(7);
        row.cache_write_input_tokens = Some(0);
        row.actual_billing_micros = Some(1);
        row.context_size = Some(crate::UsageContextSize {
            context_tokens: Some(5),
            context_window_tokens: Some(16),
            window_class: Some("short".into()),
            ..Default::default()
        });
        row.cost_provenance = Some(crate::UsageCostProvenance {
            model: Some("gpt-6.3-astra".into()),
            priced_model: Some("gpt-6.3-astra".into()),
            provider: Some("OpenAI".into()),
            service_tier: Some("standard".into()),
            context_class: Some("short".into()),
            rate_context_class: Some("short".into()),
            pricing_basis: Some("api_equivalent_rate_card".into()),
            pricing_calculation: Some("token-components-v2".into()),
            unavailable_reason: Some("rate_card_missing".into()),
            ..Default::default()
        });
        row
    };
    let mut gap = crate::UsageRecord::new_millis(
        "empty", at, /*input_tokens*/ 0, /*output_tokens*/ 0,
    )
    .with_thread("priced");
    journal.append_record(gap.clone())?;
    gap.id = "gap".into();
    gap.event = Some("coverage_gap".into());
    gap.missing_observations = Some(3);
    journal.append_record(gap)?;
    for index in 0..8 {
        let mut row = token(&format!("published-{index}"));
        if index == 7 {
            row = row.with_operation("live-request");
        }
        journal.append_record(row)?;
        publisher.publish_batch(limits)?;
    }
    // The operation scan needs the live journal and its latest activity,
    // even when a sibling connection is reading the published measurement.
    let mut request = crate::UsageRecord::new_millis(
        "request-start",
        at,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_thread("priced")
    .with_operation("live-request")
    .with_activity("coding", "implementation");
    request.event = Some("model_request_started".into());
    request.started_at_ms = Some(at);
    journal.append_record(request)?;
    let mut correction = crate::UsageRecord::new_millis(
        "request-correction",
        at + 1,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_operation("live-request")
    .with_activity("integration_testing", "testing");
    correction.event = Some("classification_correction".into());
    correction.classification = Some("agent_corrected".into());
    journal.append_record(correction)?;
    let range = TimeRange::all();
    let thread = UsageFilter::default().for_thread("priced");
    let report = || UsageReader::open_at(root)?.performance_review(range, &thread);
    let expected = report()?;
    assert_eq!(expected["cost"]["pricedObservations"], 8);
    assert_eq!(expected["contextSize"]["contextTokens"]["measured"], 40);
    assert_eq!(
        expected["operationsByActivity"][0]["activity"],
        "integration_testing"
    );
    assert!(!maintain(root)?);
    let index = storage::load(root).unwrap();
    let file = &index.contributions[0].file;
    let db =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(crate::review_storage::query_error)?;
    let rows = crate::review_storage::parquet_source(root, std::slice::from_ref(file))?;
    let stored: (u64, u64, u64, u64, u64) = db.query_row(
        &format!(
            "SELECT count(*) FILTER (WHERE has_measurement), count(metric_context.contextTokens), \
                    count(*) FILTER (WHERE metric_provenance.unavailableReason = 'rate_card_missing' \
                      AND metric_provenance.rateCard IS NULL), \
                    count(*) FILTER (WHERE metric_price.pricingBasis='api_equivalent_rate_card_reconstructed' \
                      AND metric_price.rateCard || '@' || metric_price.rateCardVersion = ? \
                      AND metric_price.rateSourceSha256 = ?), \
                    sum(metric_price.estimatedApiEquivalentCostMicros)::UBIGINT \
             FROM (SELECT *,row_number() OVER () position_in_run FROM {rows}) \
             WHERE has_measurement = (position_in_run <= 9)"
        ),
        [
            expected["cost"]["rateCardRefs"][0].as_str().unwrap(),
            expected["cost"]["provenance"][0]["rateSourceSha256"].as_str().unwrap(),
        ],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    ).map_err(crate::review_storage::query_error)?;
    assert_eq!(
        stored,
        (
            9,
            8,
            8,
            8,
            expected["cost"]["estimatedUsdMicros"].as_u64().unwrap()
        )
    );
    let supplement = index.measurements.values().next().unwrap();
    let projected =
        crate::review_storage::parquet_source(root, std::slice::from_ref(&supplement.file))?;
    let measurements: (u64, bool, u64, u64) = db
        .query_row(
            &format!(
                "SELECT count(*), bool_and(has_measurement), count(metric_context.contextTokens), \
                    sum(metric_price.estimatedApiEquivalentCostMicros)::UBIGINT FROM {projected}"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(crate::review_storage::query_error)?;
    assert_eq!(measurements, (stored.0, true, stored.1, stored.4));
    assert_eq!(report()?, expected);
    // Mix a prepriced run, an unpriced append and a priceable journal row.
    // Compare the entire report against ordinary first-write selection.
    let mut append = token("append");
    append.cache_write_input_tokens = Some(1);
    journal.append_record(append)?;
    let publish_global = || -> Result<_> {
        assert_eq!(
            crate::GlobalReviewPublisher::open_at(root)?
                .expect("advanced global prefix")
                .publish()?,
            crate::GlobalReviewPublication::Published,
        );
        Ok(crate::GlobalReviewReader::open_at(root)?.expect("complete global publication"))
    };
    // The first append has no fresh Parquet files. Its journal still
    // carries the request, its correction and the unpriced observation.
    let journal_only = publish_global()?;
    assert_eq!(
        journal_only.report(),
        &UsageReader::open_at(root)?.performance_review(range, &UsageFilter::default())?
    );
    assert_eq!(journal_only.report()["cost"]["unknownObservations"], 1);
    publisher.publish_batch(limits)?;
    journal.append_record(token("tail"))?;
    // The historical endpoint includes every published contribution.
    // The journal can also include later, non-token lifecycle records.
    journal.append_record(
        crate::UsageRecord::new_millis(
            "outside",
            at + 2,
            /*input_tokens*/ 0,
            /*output_tokens*/ 0,
        )
        .with_thread("priced"),
    )?;
    {
        let reader = UsageReader::open_at(root)?;
        let historical = TimeRange::from_millis(/*start_ms*/ 0, at + 2)?;
        let slice = reader.prepare_window(historical, &thread)?;
        let summary = slice.summary()?;
        let totals = reader.totals(range, &thread)?;
        assert_eq!(summary["records"], totals.records - 1);
        assert_eq!(summary["inputTokens"], totals.input_tokens);
        let historical_report = slice.performance_review()?;
        assert_eq!(historical_report["cost"]["pricedObservations"], 9);
        // All ten observations contribute context, including the unpriced
        // cache write in the fresh append.
        assert_eq!(
            historical_report["contextSize"]["contextTokens"]["measured"],
            50
        );
        assert_eq!(
            historical_report["operationsByActivity"],
            expected["operationsByActivity"]
        );
        let empty = TimeRange::from_millis(/*start_ms*/ 0, at)?;
        let earlier = reader.prepare_window(empty, &thread)?;
        assert_eq!(earlier.summary()?["records"], 0);
    }
    let combined = report()?;
    assert_eq!(combined["cost"]["pricedObservations"], 9);
    assert_eq!(combined["cost"]["unknownObservations"], 1);
    {
        let reader = UsageReader::open_at(root)?;
        let canonical = crate::report_query::ReportQuery::from_sources(
            &reader,
            range,
            &thread,
            db,
            crate::report_query::Materialization::Foreground,
            /*background_cancellation*/ None,
            crate::report_sources::Sources {
                descriptor: crate::review_projection::load_review_projection_shared(
                    root,
                    reader.manifest(),
                )?,
                clustered: None,
                ..Default::default()
            },
        )?;
        assert_eq!(
            combined,
            reader.review_from_query(range, &thread, &canonical)?
        );
    }
    // Resolve the same mixed immutable, appended and journal evidence in
    // the background, where repeated scans cannot rely on Parquet row order.
    {
        // These are distinct operation identities even where a UUID parser
        // accepts two spellings for the same value. Retry links expose them.
        let identities = [
            "f1000000-1212-4000-8023-0000000000ab",
            "F1000000-1212-4000-8023-0000000000aB",
            "f1000000-1212-4000-8023-0000000000zz",
            "opaque/π",
        ];
        for (index, id) in identities.iter().enumerate() {
            let started = at + index as i64;
            let mut row = crate::UsageRecord::new_millis(
                format!("retry-{index}"),
                started,
                /*input_tokens*/ 0,
                /*output_tokens*/ 0,
            )
            .with_thread("retry-links")
            .with_operation(*id);
            row.event = Some("model_request_started".into());
            row.started_at_ms = Some(started);
            row.retry_of_operation_id = Some("live-request".into());
            journal.append_record(row)?;
        }
        let reader = UsageReader::open_at(root)?;
        let filter = UsageFilter::default();
        let range = TimeRange::all();
        let expected = reader.performance_review(range, &filter)?;
        // Replace the previous publication with the same append now on
        // disk plus a new journal tail. Reopen and compare every facet.
        let current = publish_global()?;
        assert_eq!(
            current.snapshot().source_watermark,
            journal_only.snapshot().included_journal_watermark
        );
        assert_eq!(
            current.snapshot().included_journal_watermark,
            reader.journal_watermark()
        );
        assert_eq!(current.report(), &expected);
        assert_eq!(
            current.report()["links"]["sample"]
                .as_array()
                .unwrap()
                .iter()
                .map(|link| link["operationId"].as_str().unwrap())
                .collect::<Vec<_>>(),
            identities
        );
        let spill = root.join("spill");
        fs::create_dir(&spill)?;
        let db =
            crate::duckdb_connection::open_background_report(&root.join("test.duckdb"), &spill)
                .map_err(crate::review_storage::query_error)?;
        let query = crate::report_query::ReportQuery::with_connection(
            &reader,
            range,
            &filter,
            db,
            crate::report_query::Materialization::Background,
            Some(crate::global_review_cancel::GlobalReviewCancellation::for_store(root)),
        )?;
        let key: String = query
            .connection
            .query_row(
                "SELECT typeof(rowid) FROM report_slice.token_metrics LIMIT 1",
                [],
                |row| row.get(0),
            )
            .map_err(crate::review_storage::query_error)?;
        assert_eq!(key, "VARCHAR");
        let fresh: String = query
            .connection
            .query_row(
                "SELECT string_agg(record_id, ',' ORDER BY record_id) FROM report_slice.fresh_measurements",
                [],
                |row| row.get(0),
            )
            .map_err(crate::review_storage::query_error)?;
        assert_eq!(fresh, "append,tail");
        let buffered: u64 = query
            .connection
            .query_row(
                "SELECT count(*) FROM duckdb_tables() t JOIN duckdb_databases() d USING(database_oid)
                 WHERE t.table_name IN ('fresh_measurements','token_links','operation_facts')
                   AND NOT t.temporary AND d.path IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(crate::review_storage::query_error)?;
        assert_eq!(buffered, 3);
        // Compare every cost group, including unknown components and card
        // identities, against the independently grouped SQL report.
        let mut costs = crate::report_metrics::Costs::default();
        let source = format!(
            "SELECT * FROM report_slice.evidence WHERE ({})",
            crate::review_aggregate::TOKEN_PREDICATE,
        );
        crate::report_query::packed_metrics::fresh(
            &query.connection,
            &source,
            &mut |_, metric| {
                costs.observe(
                    &metric,
                    &crate::report_query::TokenDimensions {
                        phase: "testing",
                        activity: "integration_testing",
                        classification: "recorded",
                        work_native_project_id: Some("project"),
                        workstream_id: Some("stream"),
                        work_outcome_id: (metric.cache_write_input_tokens != Some(1))
                            .then_some("outcome"),
                    },
                )
            },
        )?;
        let sql = r#"SELECT * EXCLUDE(phase,activity), 'testing' AS phase,
                     'integration_testing' AS activity,
                     CASE WHEN cache_write_input_tokens=1 THEN 'unattributed'
                          ELSE 'group:["project","stream","outcome"]' END AS bucket
                     FROM report_slice.token_metrics"#;
        let packed = costs.finish()?;
        let grouped = crate::report_metrics::grouped_costs(&query.connection, sql)?;
        assert_eq!(packed, grouped);
        for (key, total) in packed.iter() {
            assert_eq!(total.value(), grouped[key].value());
        }
        assert_eq!(reader.review_from_query(range, &filter, &query)?, expected);
    }
    // Corrections may create new measurements or leave an estimate intact.
    journal.append_correction(crate::UsageCorrection::new(
        "remove",
        "published-0",
        at / 1000,
        /*input_tokens_delta*/ -7,
        /*output_tokens_delta*/ -3,
        "provider adjustment",
    ))?;
    publisher.publish_batch(limits)?;
    for (id, record, delta) in [
        ("added", "empty", 1),
        ("first", "published-1", 1),
        ("reverse", "published-1", -1),
    ] {
        journal.append_correction(crate::UsageCorrection::new(
            id,
            record,
            at / 1000,
            delta,
            /*output_tokens_delta*/ 0,
            "provider adjustment",
        ))?;
    }
    let mixed = report()?;
    assert_eq!(mixed["cost"]["inputTokens"], 44);
    assert_eq!(mixed["cost"]["outputTokens"], 17);
    assert_eq!(mixed["cost"]["pricedObservations"], 8);
    assert_eq!(mixed["cost"]["actualBillingMicros"]["measured"], 10);
    assert_eq!(
        mixed["cost"]["unavailableReasons"]["token_components_corrected"],
        2
    );
    fs::write(root.join("segments").join(file), b"truncated")?;
    assert_eq!(report()?, mixed);
    Ok(())
}

#[test]
fn clustered_id_proof_preserves_scoped_winners_across_retirement_and_reuse() -> Result<()> {
    const DAY: i64 = 86_400_000;
    const HISTORY: usize = 16_384;
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root)?;
    let limits = crate::reader::REPORT_TAIL_LIMITS;
    let token = |id: &str, at: i64, thread: &str| {
        let mut row = crate::UsageRecord::new_millis(
            id, at, /*input_tokens*/ 5, /*output_tokens*/ 0,
        )
        .with_repository("repo-a")
        .with_thread(thread);
        row.event = Some("token_observation".into());
        row.provider_total_tokens = Some(5);
        row.coverage = Some("recorded".into());
        row
    };
    journal.append_record(token("reused", DAY, "first"))?;
    // Cross the old proof limit with real retired rows from a single
    // publication. They still participate in record-ID winner selection.
    journal.append_batch(
        (0..HISTORY)
            .map(|n| {
                crate::JournalPayload::Record(
                    crate::UsageRecord::new_millis(
                        format!("history-{n}"),
                        DAY,
                        /*input_tokens*/ 0,
                        /*output_tokens*/ 0,
                    )
                    .with_repository("repo-a")
                    .with_thread("first"),
                )
            })
            .collect(),
    )?;
    publisher.publish_batch(crate::JournalReadLimits {
        max_entries: HISTORY + 1,
        max_bytes: 32 << 20,
    })?;
    for n in 1..8 {
        journal.append_record(token(&format!("current-{n}"), 9 * DAY, "first"))?;
        publisher.publish_batch(limits)?;
    }
    let policy = crate::RetentionPolicy::default();
    let mut retention = crate::detail_retention::Maintenance::default();
    retention.advance_admission(root, policy, 10 * DAY)?;
    crate::token_rollup::compact_one(root, policy, 10 * DAY)?;
    retention.step_index(root, HISTORY + 2)?;
    journal.append_correction(crate::UsageCorrection::new(
        "adjustment",
        "current-1",
        9 * DAY / 1_000,
        /*input_tokens_delta*/ -2,
        /*output_tokens_delta*/ 0,
        "provider adjustment",
    ))?;
    publisher.publish_batch(limits)?;
    assert!(!maintain(root)?);

    // Compare the entire returned review to the same pinned snapshot with
    // its canonical files and normal winner selection, including corrections.
    let compare = |filter: &UsageFilter| -> Result<bool> {
        let reader = UsageReader::open_at(root)?;
        assert_eq!(reader.manifest().retired_observations, HISTORY as u64 + 1);
        let range = TimeRange::from_millis(/*start_ms*/ 0, 11 * DAY)?;
        let db = crate::duckdb_connection::open_read_in_memory(
            crate::duckdb_connection::ReadBudget::Report,
        )
        .map_err(crate::review_storage::query_error)?;
        let sources = crate::report_sources::Sources::for_window(&reader, range, filter)?;
        let proven = exact_record_ids(&reader, sources.clustered.as_ref().unwrap());
        let actual = reader.performance_review(range, filter)?;
        let canonical = crate::report_query::ReportQuery::from_sources(
            &reader,
            range,
            filter,
            db,
            crate::report_query::Materialization::Foreground,
            /*background_cancellation*/ None,
            crate::report_sources::Sources {
                descriptor: crate::review_projection::load_review_projection_shared(
                    root,
                    reader.manifest(),
                )?,
                clustered: None,
                ..Default::default()
            },
        )?;
        assert_eq!(actual, reader.review_from_query(range, filter, &canonical)?);
        Ok(proven)
    };
    let both = UsageFilter::default().for_repository("repo-a");
    assert!(compare(&both)?);
    // Exercise the same physical split as a volume rebuild, with a
    // smaller part size so that every test run covers the report path.
    let mut index = storage::load(root).unwrap();
    let mut writer = storage::Writer::acquire(root)?.unwrap();
    writer.sweep(&index)?;
    index.proof = proof::RecordProof::build(
        &mut writer,
        &index.contributions,
        std::time::Instant::now(),
        /*part_rows*/ 8_192,
    );
    writer.publish(&mut index)?;
    writer.sweep(&index)?;
    drop(writer);
    assert!(compare(&both)?);
    // A fully checked history remains unique when the admission floor
    // advances. A damaged filter disables the shortcut, and reclamation
    // must keep its file until the last pin is released.
    let proof = storage::load(root).unwrap().proof.unwrap();
    assert!(proof.covers(11 * DAY));
    assert_eq!(proof.parts.len(), 3);
    let mut missing = proof.clone();
    missing.parts.pop();
    assert!(!missing.covers(11 * DAY));
    let mut reordered = proof.clone();
    reordered.parts.reverse();
    assert!(!reordered.covers(11 * DAY));
    let mut queries = (0..HISTORY)
        .map(|n| crate::id_hash(&format!("history-{n}")))
        .collect::<Vec<_>>();
    queries.sort_unstable();
    let mut hits = Vec::new();
    proof::Proof::probe(root, proof::Ids::Record, &proof.parts, &queries, |hash| {
        hits.push(hash);
        Some(())
    })
    .unwrap();
    hits.sort_unstable();
    assert_eq!(hits, queries);
    let paths = proof
        .parts
        .iter()
        .map(|part| root.join("segments").join(&part.filter.file))
        .collect::<Vec<_>>();
    let selected = proof.select(root, &[]).unwrap();
    fs::write(&paths[1], b"incomplete")?;
    assert!(!compare(&both)?);
    assert!(!maintain(root)?);
    assert!(paths.iter().all(|path| path.is_file()));
    assert!(compare(&both)?);
    drop(selected);
    assert!(!maintain(root)?);
    assert!(paths.iter().all(|path| !path.exists()));
    // A replay of an admitted ID is already reconciled by the journal.
    journal.append_record(token("current-1", 8 * DAY, "second"))?;
    journal.append_record(token("late", 4 * DAY, "second"))?;
    // This distinct append shares its low word and page with a retired
    // record. It must keep scoped counts before and after publication.
    let alias = "append-58a2682f";
    let older = crate::id_hash("history-5548");
    let newer = crate::id_hash(alias);
    assert_eq!(older as u32, newer as u32);
    assert_ne!(older, newer);
    assert!(queries[8_192] < newer && newer < queries[HISTORY - 1]);
    journal.append_record(token(alias, 9 * DAY, "second"))?;
    assert!(compare(&both)?);
    publisher.publish_batch(limits)?;
    assert!(compare(&both)?);
    // At this earlier, fixed endpoint the newest publication disappears
    // from the scan. Count reuse must still check its IDs against history.
    let before_append = || -> Result<bool> {
        let reader = UsageReader::open_at(root)?;
        let range = TimeRange::from_millis(/*start_ms*/ 0, 10 * DAY)?;
        let sources = crate::report_sources::Sources::for_window(&reader, range, &both)?;
        let selected = sources.clustered.unwrap();
        let excluded = selected
            .bounded_contribution_tail()
            .unwrap()
            .last()
            .unwrap();
        assert_eq!(excluded.min_observed_at_ms, range.end_ms());
        assert!(!selected.contributions.contains(&excluded.file));
        Ok(exact_record_ids(&reader, &selected))
    };
    journal.append_record(token("fresh", 10 * DAY, "second"))?;
    publisher.publish_batch(limits)?;
    assert!(before_append()?);
    // An expired ID can legitimately be admitted again. Its newer copy
    // only wins where the older copy is outside the requested dimensions.
    journal.append_record(token("reused", 10 * DAY, "second"))?;
    assert!(!compare(&both)?);
    publisher.publish_batch(limits)?;
    assert!(!compare(&UsageFilter::default().for_thread("second"))?);
    assert!(!before_append()?);
    for n in 0..5 {
        journal.append_record(token(&format!("more-{n}"), 8 * DAY, "first"))?;
        publisher.publish_batch(limits)?;
    }
    assert!(!maintain(root)?);
    assert!(!compare(&both)?);
    assert!(!compare(&UsageFilter::default().for_thread("second"))?);
    Ok(())
}

#[test]
fn clustered_reports_survive_restart_append_retirement_and_interrupted_rebuild() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path().join("usage-v2");
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(&root)?;
    for index in 0..8 {
        publish(&journal, &mut publisher, index)?;
    }
    let thread = UsageFilter {
        thread_id: Some("thread-1".into()),
        ..Default::default()
    };
    let window = TimeRange::from_millis(/*start_ms*/ 1_110, /*end_ms*/ 1_160)?;
    let shifted = TimeRange::from_millis(/*start_ms*/ 1_115, /*end_ms*/ 1_165)?;
    let all = TimeRange::all();
    let pinned = UsageReader::open_at(&root)?;
    let descriptor = load_review_projection(&root, pinned.manifest())?.unwrap();
    let canonical = fs::read(root.join("manifest.json"))?;
    let before = pinned.performance_review(window, &thread)?;
    let singleton = UsageFilter::default()
        .for_threads(pinned.thread_scope("thread-1", crate::ThreadLineageScope::Descendants)?);
    let tree_before = pinned.performance_review(window, &singleton)?;
    let shifted_before = pinned.performance_review(shifted, &thread)?;
    let window_counts = pinned.prepare_window(window, &thread)?.summary()?;
    let lifetime_before = pinned.performance_review(all, &thread)?;
    let lifetime_counts = pinned.prepare_window(all, &thread)?.summary()?;
    let total = pinned.performance_review(all, &UsageFilter::default())?;
    let another = UsageFilter::default().for_thread("thread-0");
    let later = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 1_500)?;
    let another_before = pinned.performance_review(later, &another)?;
    assert!(!maintain(&root)?);
    let first = selection(&root, &descriptor, all, &thread).unwrap();
    assert_eq!(first.contributions.len(), 1);
    assert!(first.full_contribution_window());
    assert!(
        !selection(&root, &descriptor, window, &thread)
            .unwrap()
            .full_contribution_window()
    );
    let projected = first.measurement_files(&first.contributions).unwrap();
    assert_ne!(projected, first.contributions);
    let old_measurements = root.join("segments").join(&projected[0]);
    let old = root.join("segments").join(&first.contributions[0]);
    // The first request cuts through the run. No lifetime read can pin
    // the index for this lease before the append and rebuild below.
    let leased = UsageReader::open_for_review(directory.path())?;
    INDEXED_OBSERVATIONS.set(None);
    assert_eq!(leased.performance_review(window, &thread)?, before);
    assert_eq!(INDEXED_OBSERVATIONS.take(), Some(3));
    assert!(leased.review_index.as_ref().unwrap().get().is_some());
    // A descendant request with no children still gets timestamp pruning
    // and its own lease. The evidence describes the original set request.
    {
        let reader = UsageReader::open_for_review(directory.path())?;
        assert_eq!(reader.performance_review(window, &singleton)?, tree_before);
        assert_eq!(INDEXED_OBSERVATIONS.take(), Some(3));
        assert!(reader.review_index.as_ref().unwrap().get().is_some());
        let single = UsageReader::open_for_single_review(directory.path())?;
        assert_eq!(single.performance_review(window, &singleton)?, tree_before);
        assert_eq!(INDEXED_OBSERVATIONS.take(), Some(3));
        assert!(single.review_index.is_none());
    }
    // Independent leases of the same store must not retain four copies
    // of every marker. Each still selects its own time and thread scope.
    #[cfg(unix)]
    let mut peers = {
        let held = leased.review_index.as_ref().unwrap().get().unwrap();
        // The selection predates the lease. Its primary and its lazy
        // supplement must already be using the same two locked markers.
        for file in [&first.contributions[0], &projected[0]] {
            let (_, lock) = held
                .index
                .runs()
                .zip(&held.pins)
                .find(|(run, _)| &run.file == file)
                .unwrap();
            assert!(Arc::strong_count(lock) > 1);
        }
        // Watch the directories and their entries for chmod, including
        // mode-preserving writes that a permission check cannot distinguish.
        #[cfg(target_os = "linux")]
        let attributes = {
            use rustix::fs::inotify;
            let watch =
                inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC)
                    .expect("watch repeated review opens");
            for path in [&root, &root.join("segments")] {
                inotify::add_watch(&watch, path, inotify::WatchFlags::ATTRIB)
                    .expect("watch private usage metadata");
            }
            watch
        };
        let mut readers = Vec::new();
        for _ in 0..3 {
            let peer = UsageReader::open_for_review(directory.path())?;
            let sources = crate::report_sources::Sources::for_window(&peer, later, &another)?;
            let selected = sources.clustered.as_ref().unwrap();
            assert!(!selected.pins.is_empty());
            assert!(
                selected
                    .pins
                    .values()
                    .all(|pin| held.pins.iter().any(|other| Arc::ptr_eq(pin, other)))
            );
            let shared = peer.review_index.as_ref().unwrap().get().unwrap();
            assert_eq!(held.pins.len(), shared.pins.len());
            assert!(
                held.pins
                    .iter()
                    .zip(&shared.pins)
                    .all(|(a, b)| Arc::ptr_eq(a, b))
            );
            readers.push(peer);
        }
        #[cfg(target_os = "linux")]
        assert_eq!(
            rustix::io::read(&attributes, &mut [0_u8; 1024]),
            Err(rustix::io::Errno::AGAIN),
            "reopening a private review must leave the storage metadata alone"
        );
        readers
    };
    assert_eq!(fs::read(root.join("manifest.json"))?, canonical);
    assert_eq!(
        UsageReader::open_at(&root)?.performance_review(window, &thread)?,
        before
    );
    assert_eq!(
        pinned.performance_review(all, &UsageFilter::default())?,
        total
    );
    for (range, summary, review) in [
        (window, window_counts, &before),
        (all, lifetime_counts, &lifetime_before),
    ] {
        let view = pinned.prepare_window(range, &thread)?;
        assert_eq!(view.summary()?, summary);
        assert_eq!(&view.performance_review()?, review);
    }

    // Both lifecycle records count at the same instant. Thread and turn
    // starts preserve the 15 published operations replayed by the worker.
    for (id, event) in [("start-a", "thread_started"), ("start-b", "turn_started")] {
        let mut row = crate::UsageRecord::new_millis(
            id, /*observed_at_ms*/ 1_180, /*input_tokens*/ 0, /*output_tokens*/ 0,
        )
        .with_thread("thread-1")
        .with_operation(id);
        row.event = Some(event.into());
        row.started_at_ms = Some(1_180);
        journal.append_record(row)?;
    }
    // One publication with enough distinct chats to put the beginning of
    // the second measurement directory outside the initial tail read.
    journal.append_batch(
        (0..320)
            .map(|index| {
                let id = format!("other-{index}");
                let mut row = crate::UsageRecord::new_millis(
                    id.clone(),
                    /*observed_at_ms*/ 1_180,
                    /*input_tokens*/ 1,
                    /*output_tokens*/ 0,
                )
                .with_thread(id);
                row.event = Some("token_observation".into());
                row.provider_total_tokens = Some(1);
                crate::JournalPayload::Record(row)
            })
            .collect(),
    )?;
    publisher.publish_batch(crate::reader::REPORT_TAIL_LIMITS)?;
    for index in 9..16 {
        publish(&journal, &mut publisher, index)?;
    }
    let reader = UsageReader::open_at(&root)?;
    let mut current = load_review_projection(&root, reader.manifest())?.unwrap();
    let expected = reader.performance_review(all, &thread)?;
    let crossing = TimeRange::from_millis(/*start_ms*/ 1_115, /*end_ms*/ 1_250)?;
    INDEXED_OBSERVATIONS.set(None);
    let mixed = reader.prepare_window(crossing, &thread)?;
    let crossing_summary = mixed.summary()?;
    let crossing_report = mixed.performance_review()?;
    assert_eq!(crossing_summary["records"], 8);
    // Only three of the eight rows come from the original clustered run.
    assert_eq!(INDEXED_OBSERVATIONS.take(), Some(3));
    drop(mixed);
    let appended = selection(&root, &current, all, &thread).unwrap();
    assert_eq!(appended.contributions.len(), 9);
    // The first read ends exactly where the append starts. Retain the
    // immutable generation even though all eight new files were pruned.
    let fixed = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 1_180)?;
    let bounded = UsageReader::open_for_review(directory.path())?;
    let check_fixed = || -> Result<()> {
        let sources = crate::report_sources::Sources::for_window(&bounded, fixed, &thread)?;
        let selected = sources.clustered.unwrap();
        assert!(!selected.full_contribution_window());
        assert_eq!(selected.contributions, first.contributions);
        assert_eq!(
            selected.bounded_contribution_tail(),
            Some(&current.contribution_fragments[8..])
        );
        Ok(())
    };
    check_fixed()?;
    assert!(bounded.review_index.as_ref().unwrap().get().is_some());
    let mut invalid = current.clone();
    let fragment = invalid.contribution_fragments.last_mut().unwrap();
    fragment.max_observed_at_ms = fragment.min_observed_at_ms - 1;
    let invalid = selection(&root, &invalid, fixed, &thread).unwrap();
    assert_eq!(invalid.bounded_contribution_tail(), None);
    drop(invalid);
    let mut mixed = projected;
    mixed.extend_from_slice(&appended.contributions[1..]);
    assert_eq!(
        appended.measurement_files(&appended.contributions),
        Some(mixed)
    );
    assert_eq!(
        appended.measurement_files(&appended.contributions[1..]),
        None
    );
    // Open a first-time reader after the new primary file was written,
    // before its matching measurement and block files have been built.
    let published = fs::read(root.join("clustered-review.json"))?;
    let previous = appended.contributions.clone();
    drop(appended);
    {
        let reader_root = root.clone();
        let thread = thread.clone();
        let expected = expected.clone();
        AFTER_PRIMARY.set(Some(Box::new(move || {
            let mid = UsageReader::open_review_at(reader_root)?;
            let sources = crate::report_sources::Sources::for_window(&mid, all, &thread)?;
            let selected = sources.clustered.unwrap();
            assert_eq!(selected.contributions, previous);
            assert!(
                selected
                    .measurement_files(&selected.contributions)
                    .is_some()
            );
            assert_eq!(mid.performance_review(all, &thread)?, expected);
            Err(crate::review_state::invalid("interrupted append"))
        })));
        assert!(matches!(
            maintain(&root),
            Err(crate::StorageError::InvalidData(message)) if message == "interrupted append"
        ));
    }
    assert_eq!(fs::read(root.join("clustered-review.json"))?, published);
    assert!(!maintain(&root)?);
    check_fixed()?;
    // The same lease must recompute bounds when a different window cuts
    // into the first run. A new reader sees the newly clustered append.
    let narrower = crate::report_sources::Sources::for_window(&bounded, window, &thread)?;
    assert_eq!(
        narrower.clustered.unwrap().bounded_contribution_tail(),
        None
    );
    assert_eq!(
        bounded.performance_review(fixed, &thread)?,
        reader.performance_review(fixed, &thread)?
    );
    drop(bounded);
    assert_eq!(
        UsageReader::open_at(&root)?.performance_review(all, &thread)?,
        expected
    );
    assert_eq!(pinned.performance_review(window, &thread)?, before);
    let both = selection(&root, &current, all, &thread).unwrap();
    assert_eq!(both.contributions.len(), 2);
    assert_eq!(both.contributions[0], first.contributions[0]);
    // On restart the same count is served entirely by the two immutable
    // runs. No index file may produce a partial answer.
    let check_crossing = |indexed| -> Result<()> {
        INDEXED_OBSERVATIONS.set(None);
        let reopened = UsageReader::open_for_review(directory.path())?;
        let view = reopened.prepare_window(crossing, &thread)?;
        assert_eq!(view.summary()?, crossing_summary);
        assert_eq!(view.performance_review()?, crossing_report);
        assert_eq!(INDEXED_OBSERVATIONS.take(), indexed);
        Ok(())
    };
    check_crossing(Some(8))?;
    let mut malformed = storage::load(&root).unwrap();
    malformed
        .observation_times
        .values_mut()
        .next()
        .unwrap()
        .rows += 1;
    let invalid = malformed
        .select(&root, &current, &[], crossing, &thread)
        .unwrap();
    assert!(invalid.observation_times.is_empty());
    drop(invalid);
    // Damage the second file after the first has contributed rows. Keep
    // the stamp unchanged so only the payload checksum catches the edit.
    let clipped = selection(&root, &current, crossing, &thread).unwrap();
    let block = &clipped.observation_times[&both.contributions[1]];
    let path = root.join("segments").join(&block.file);
    let times = fs::FileTimes::new().set_modified(path.metadata()?.modified()?);
    let mut bytes = fs::read(&path)?;
    let id = b"thread-1";
    let offset = bytes.windows(id.len()).position(|v| v == id).unwrap() + id.len();
    bytes[offset] ^= 1;
    fs::write(&path, bytes)?;
    File::options().write(true).open(&path)?.set_times(times)?;
    assert!(block.pin(&root).is_some());
    check_crossing(None)?;
    fs::remove_file(&path)?;
    check_crossing(None)?;
    drop(clipped);
    let supplements = both.measurement_files(&both.contributions).unwrap();
    // Alternate selected and unselected chats across a batch boundary.
    // Neighboring bytes can share a disk read, never an identity or a row.
    let members = (0..320)
        .step_by(2)
        .map(|id| format!("other-{id}"))
        .collect::<std::collections::BTreeSet<_>>();
    let mut seen = std::collections::BTreeSet::new();
    let tree_blocks = both.blocks(&root, "other-0", &supplements).unwrap();
    let mut streamed = Vec::new();
    tree_blocks.visit_scope(Some(&members), /*covered*/ 0, |thread, block| {
        streamed.push((thread.to_owned(), block.to_vec()));
        crate::report_query::packed_metrics::decode(block, &mut |row| {
            assert_eq!(thread, row.record_id);
            assert!(seen.insert(thread.to_owned()));
            Ok(())
        })
    })?;
    assert_eq!(seen, members);
    let ahead = tree_blocks
        .read_ahead(
            Some(&members),
            /*covered*/ 0,
            /*budget*/ 1 << 20,
            crate::read_cancel::scoped_check(),
        )?
        .expect("complete tree reads");
    assert_eq!(
        ahead
            .into_iter()
            .flatten()
            .map(|(id, bytes)| (id.to_owned(), bytes.to_vec()))
            .collect::<Vec<_>>(),
        streamed
    );
    assert!(
        tree_blocks
            .read_ahead(
                Some(&members),
                /*covered*/ 0,
                /*budget*/ 1,
                crate::read_cancel::scoped_check()
            )?
            .is_none()
    );
    // Interrupt a reader while it is validating payloads. Do not publish
    // an already completed file or silently fall back to another read.
    let (active, started) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (resume, waiting) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let waiting = std::sync::Mutex::new(waiting);
    let (guard, read) = crate::cancellable_read(move || {
        let check = crate::read_cancel::scoped_check();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        tree_blocks
            .read_ahead(
                Some(&members),
                /*covered*/ 0,
                /*budget*/ 1 << 20,
                || {
                    if calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 8 {
                        active.send(()).unwrap();
                        waiting.lock().unwrap().recv().unwrap();
                    }
                    check()
                },
            )
            .map(|rows| rows.is_some())
    });
    let cancelled = std::thread::scope(|scope| {
        let job = scope.spawn(read);
        started.recv().unwrap();
        drop(guard);
        resume.send(()).unwrap();
        job.join().unwrap().unwrap()
    });
    assert!(
        matches!(cancelled, Err(crate::StorageError::InvalidData(message)) if message == "usage read cancelled")
    );
    // Cross a full rotation of eight marker groups and end on a partial
    // group. A three-file pattern makes out-of-order groups observable.
    let files = supplements
        .iter()
        .chain(supplements.first())
        .cycle()
        .take(67)
        .cloned()
        .collect::<Vec<_>>();
    let mut serial = Vec::new();
    for file in &files {
        both.blocks(&root, "thread-1", std::slice::from_ref(file))
            .unwrap()
            .visit(|block| {
                serial.push(block.to_vec());
                Ok(())
            })?;
    }
    let parallel = both.blocks(&root, "thread-1", &files).unwrap();
    let mut observed = Vec::new();
    parallel.visit(|block| {
        observed.push(block.to_vec());
        Ok(())
    })?;
    assert_eq!(observed, serial);
    // A missing marker in the final group disqualifies the whole selection.
    let mut incomplete = files.clone();
    *incomplete.last_mut().unwrap() = "missing-supplement.parquet".into();
    assert!(both.blocks(&root, "thread-1", &incomplete).is_none());
    // An abandoned caller must stop queued reads without visiting more
    // blocks or holding up the join of a reader waiting to send.
    let (started, ready) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (resume, wait) = std::sync::mpsc::sync_channel(/*bound*/ 0);
    let (guard, read) = crate::cancellable_read(move || {
        let mut count = 0;
        let result = parallel.visit(|_| {
            count += 1;
            if count == 1 {
                started.send(()).unwrap();
                wait.recv().unwrap();
            }
            Ok(())
        });
        (count, result)
    });
    let (count, result) = std::thread::scope(|scope| {
        let handle = scope.spawn(read);
        ready.recv().unwrap();
        drop(guard);
        resume.send(()).unwrap();
        handle.join().unwrap().unwrap()
    });
    assert_eq!(count, 1);
    assert!(
        matches!(result, Err(crate::StorageError::InvalidData(message)) if message == "usage read cancelled")
    );

    // One damaged supplement disqualifies the shortcut, without affecting
    // either full cluster or the published report.
    let damaged = root.join("segments").join(&supplements[1]);
    let refreshed = UsageReader::open_for_review(directory.path())?;
    assert_eq!(refreshed.performance_review(all, &thread)?, expected);
    #[cfg(unix)]
    {
        let old = leased.review_index.as_ref().unwrap().get().unwrap();
        let new = refreshed.review_index.as_ref().unwrap().get().unwrap();
        assert!(new.pins.len() > old.pins.len());
        assert!(
            old.pins
                .iter()
                .all(|a| new.pins.iter().any(|b| Arc::ptr_eq(a, b)))
        );
    }
    fs::write(&damaged, b"truncated")?;
    let fallback = selection(&root, &current, all, &thread).unwrap();
    assert_eq!(fallback.contributions, both.contributions);
    assert_eq!(fallback.measurement_files(&fallback.contributions), None);
    // A live lock is not evidence that the file is still intact.
    let checked = UsageReader::open_for_review(directory.path())?;
    assert_eq!(checked.performance_review(all, &thread)?, expected);
    assert!(checked.review_index.as_ref().unwrap().get().is_none());
    drop(checked);
    drop(refreshed);
    drop(fallback);
    // Removing only one immutable input disqualifies exactly its whole run.
    current.contribution_fragments.remove(0);
    let mut remaining = vec![both.contributions[1].clone()];
    remaining.extend(
        current.contribution_fragments[..7]
            .iter()
            .map(|f| f.file.clone()),
    );
    assert_eq!(
        selection(&root, &current, all, &thread)
            .unwrap()
            .contributions,
        remaining
    );
    let other = root.join("segments").join(&both.contributions[1]);
    drop(both);

    // Interrupt output while its marker is durable, before publication.
    let mut abandoned = None;
    let mut writer = storage::Writer::acquire(&root)?.unwrap();
    let slots = (1..=64).rev().find(|&n| writer.can_stage(n)).unwrap();
    let result = writer.write_run(
        storage::Contents::Parquet,
        &mut [descriptor.contribution_fragments[0].file.clone()],
        /*rows*/ 1,
        /*first*/ 1_100,
        /*last*/ 1_100,
        |path| {
            fs::write(path, b"incomplete parquet")?;
            abandoned = Some(path.to_owned());
            Err(crate::review_state::invalid("interrupted writer"))
        },
    );
    assert!(result.is_err());
    assert!(!writer.can_stage(slots));
    assert!(writer.can_stage(slots - 1));
    drop(writer);

    // Interrupted metadata publication cannot authorize any substitution.
    // The pinned old run survives a rebuild while the other is reclaimed.
    // Rebuild using the existing compactor's merged input this time.
    assert!(crate::review_compaction::compact_one(&root)?);
    fs::write(root.join("clustered-review.json"), b"broken index")?;
    fs::write(root.join(".clustered-review.tmp"), b"incomplete")?;
    assert!(selection(&root, &descriptor, all, &thread).is_none());
    assert!(!maintain(&root)?);
    assert!(old.is_file());
    assert!(old_measurements.is_file());
    assert!(!other.exists());
    assert!(!damaged.exists());
    assert!(!abandoned.unwrap().exists());
    assert!(!root.join(".clustered-review.tmp").exists());
    drop(first);
    assert!(!maintain(&root)?);
    // Moving the window by five milliseconds drops the first matching
    // record. The original run must still be usable with the new bounds.
    {
        let sources = crate::report_sources::Sources::for_window(&leased, shifted, &thread)?;
        let selected = sources.clustered.unwrap();
        let (runs, tail) = selected
            .clipped_contribution_sources(&selected.contributions)
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(root.join("segments").join(&runs[0]), old);
        assert!(tail.is_empty());
        let view = leased.prepare_window(shifted, &thread)?;
        assert_eq!(view.summary()?["records"], 2);
        assert_eq!(view.performance_review()?, shifted_before);
    }
    assert_eq!(leased.performance_review(all, &thread)?, lifetime_before);
    // A different chat and fresh end time reuse the old generation but
    // still apply their own predicates. Its supplementary files stay live.
    {
        let sources = crate::report_sources::Sources::for_window(&leased, later, &another)?;
        let selected = sources.clustered.unwrap();
        assert_eq!(root.join("segments").join(&selected.contributions[0]), old);
        let files = selected.measurement_files(&selected.contributions).unwrap();
        assert!(selected.blocks(&root, "thread-0", &files).is_some());
        assert_eq!(leased.performance_review(later, &another)?, another_before);
        assert_eq!(leased.performance_review(window, &thread)?, before);
    }
    // Retaining the generation must not cache a successful stamp check.
    fs::write(&old_measurements, b"damaged")?;
    {
        let sources = crate::report_sources::Sources::for_window(&leased, later, &another)?;
        let selected = sources.clustered.unwrap();
        assert_eq!(selected.measurement_files(&selected.contributions), None);
        assert_eq!(leased.performance_review(later, &another)?, another_before);
    }
    drop(leased);
    #[cfg(unix)]
    {
        let last = peers.pop().unwrap();
        drop(peers);
        assert!(!maintain(&root)?);
        assert!(old.is_file());
        assert!(old_measurements.is_file());
        assert_eq!(last.performance_review(later, &another)?, another_before);
        drop(last);
    }
    assert!(!maintain(&root)?);
    assert!(!old.exists());
    assert!(!old_measurements.exists());
    assert_eq!(
        UsageReader::open_for_review(directory.path())?.performance_review(all, &thread)?,
        expected
    );

    // The second request has no token of its own, but makes the response
    // ambiguous. Keep the provider-only observation's declared activity
    // and honor the explicit request and correction on the other one.
    for (id, response) in [
        ("direct", "shared"),
        ("collision", "shared"),
        ("unrelated", "unused"),
        ("sole", "unique-response"),
    ] {
        let mut row = crate::UsageRecord::new_millis(
            id, /*observed_at_ms*/ 2_000, /*input_tokens*/ 0, /*output_tokens*/ 0,
        )
        .with_thread("thread-1")
        .with_operation(id)
        .with_activity("coding", "implementation");
        row.event = Some("model_request_started".into());
        row.started_at_ms = Some(2_000);
        row.response_id = Some(response.into());
        row.classification = Some("agent_declared".into());
        journal.append_record(row)?;
    }
    let mut observation = crate::UsageRecord::new_millis(
        "provider-only",
        /*observed_at_ms*/ 2_010,
        /*input_tokens*/ 7,
        /*output_tokens*/ 0,
    )
    .with_thread("thread-1")
    .with_activity("research", "planning");
    observation.event = Some("token_observation".into());
    observation.response_id = Some("shared".into());
    observation.provider_total_tokens = Some(7);
    observation.classification = Some("agent_declared".into());
    journal.append_record(observation.clone())?;
    let mut provider = observation.clone();
    provider.id = "provider-unique".into();
    provider.response_id = Some("unique-response".into());
    journal.append_record(provider.clone())?;
    // The provider link uniquely points elsewhere. The direct operation
    // still supplies the corrected activity, but neither can claim the work.
    provider.id = "conflicting-reference".into();
    journal.append_record(provider.with_operation("direct"))?;
    observation.id = "explicit".into();
    observation.input_tokens = 11;
    observation.provider_total_tokens = Some(11);
    journal.append_record(observation.with_operation("direct"))?;
    let mut correction = crate::UsageRecord::new_millis(
        "override", /*observed_at_ms*/ 2_200, /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_operation("direct")
    .with_activity("integration_testing", "testing");
    correction.event = Some("classification_correction".into());
    correction.classification = Some("agent_corrected".into());
    journal.append_record(correction)?;
    let slice = TimeRange::from_millis(/*start_ms*/ 2_000, /*end_ms*/ 2_100)?;
    let reader = UsageReader::open_at(&root)?;
    let query = crate::report_query::ReportQuery::new(&reader, slice, &thread)?;
    let link: (Option<String>, String) = query
        .connection
        .query_row(
            "SELECT work_operation_id,activity FROM report_slice.token_links
         WHERE operation_id='direct' AND response_id='unique-response'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(crate::review_storage::query_error)?;
    assert_eq!(link, (None, "integration_testing".into()));
    let report = reader.review_from_query(slice, &thread, &query)?;
    assert_eq!(
        report["tokensByActivity"],
        serde_json::json!([
            {"phase":"implementation","activity":"coding","provenance":"agent_declared",
                "measuredTokens":7,"unknownObservations":0},
            {"phase":"planning","activity":"research","provenance":"agent_declared",
                "measuredTokens":7,"unknownObservations":0},
            {"phase":"testing","activity":"integration_testing","provenance":"agent_corrected",
                "measuredTokens":18,"unknownObservations":0}
        ])
    );
    // Split the same published operations over enough real Parquet inputs
    // to span multiple worker transactions. The journal and its correction must
    // enter exactly once, including ambiguous and conflicting responses.
    let filter = UsageFilter::default();
    let expected = reader.performance_review(all, &filter)?;
    let mut sources = crate::report_sources::Sources::for_window(&reader, all, &filter)?;
    let selected = sources.clustered.as_mut().unwrap();
    let source = crate::review_storage::parquet_source(&root, &selected.operations)?;
    let operations: Vec<crate::review_state::ReviewOperation> =
        crate::review_storage::query_rows_with_provenance(
            &query.connection,
            &format!("SELECT * FROM {source}"),
            /*max_rows*/ 16,
        )?;
    assert_eq!(operations.len(), 15);
    selected.operations.clear();
    for (index, operation) in operations.iter().enumerate() {
        let file = format!("worker-operation-{index}.parquet");
        crate::review_operation_storage::write_operation_rows(
            &root,
            &file,
            std::slice::from_ref(operation),
        )?;
        selected.operations.push(file);
    }
    let spill = root.join("spill");
    fs::create_dir(&spill)?;
    let db = crate::duckdb_connection::open_background_report(&root.join("worker.duckdb"), &spill)
        .map_err(crate::review_storage::query_error)?;
    let worker = crate::report_query::ReportQuery::from_sources(
        &reader,
        all,
        &filter,
        db,
        crate::report_query::Materialization::Background,
        Some(crate::global_review_cancel::GlobalReviewCancellation::for_store(&root)),
        sources,
    )?;
    assert_eq!(reader.review_from_query(all, &filter, &worker)?, expected);
    Ok(())
}

// Give the overflow, single-chat and tree comparisons separate fixtures and
// deadlines. The single-chat group intentionally damages its final checkpoint.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PageProofCases {
    BatchOverflow,
    ChatWindows,
    ChatTrees,
}

#[test]
fn append_only_page_proof_rejects_replacements_and_damaged_outputs() -> Result<()> {
    exercise_page_proof(PageProofCases::ChatWindows)
}

#[test]
fn append_only_page_proof_preserves_packed_overflow_and_fresh_batches() -> Result<()> {
    exercise_page_proof(PageProofCases::BatchOverflow)
}

#[test]
fn append_only_page_proof_matches_explicit_chat_trees() -> Result<()> {
    exercise_page_proof(PageProofCases::ChatTrees)
}

fn exercise_page_proof(cases: PageProofCases) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path().join("usage-v2");
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(&root)?;
    for index in 0..8 {
        publish(&journal, &mut publisher, index)?;
    }
    // Keep an ordinary reader with the real journal for comparison against
    // the same operation rows once the fixture has immutable partitions.
    let original = UsageReader::open_at(&root)?;
    // Split only the operation fixture across real Parquet partitions so the
    // normal page writer and maintenance path can run without capturing over
    // a hundred thousand unrelated entries to advance the sequence.
    let store = crate::ManifestStore::new(root.join("manifest.json"));
    let mut manifest = store.load()?;
    let mut projection = load_review_projection(&root, &manifest)?.unwrap();
    // Keep a second real frontier with one batch of published observations
    // and a distinct, unpublished observation for the same operation.
    let tail = (0..=MAX_PARQUET_FILES)
        .map(|id| {
            let mut row = crate::UsageRecord::new_millis(
                format!("append-{id}"),
                /*observed_at_ms*/ 1_300,
                /*input_tokens*/ 1,
                /*output_tokens*/ 1,
            )
            .with_thread("thread-1")
            .with_operation("operation-5");
            row.event = Some("token_observation".into());
            row.provider_total_tokens = Some(2);
            if cases == PageProofCases::ChatWindows {
                // A late direct reference changes work attribution on
                // response-only observations and can conflict with a
                // different late response. Keep all three at the same cut.
                if id == 1 {
                    row.operation_id = Some("operation-3".into());
                    row.response_id = Some("late-response".into());
                } else if id == 2 {
                    row.operation_id = None;
                    row.response_id = Some("shared-response".into());
                } else if id == 3 {
                    row.response_id = Some("late-response".into());
                }
            }
            row
        })
        .collect::<Vec<_>>();
    let positions = journal.append_batch(
        tail.iter()
            .cloned()
            .map(crate::JournalPayload::Record)
            .collect(),
    )?;
    publisher.publish_batch(crate::JournalReadLimits {
        max_entries: MAX_PARQUET_FILES,
        ..crate::reader::REPORT_TAIL_LIMITS
    })?;
    let appended = UsageReader::open_at(&root)?;
    assert_eq!(appended.records.len(), 1);
    // The next publication crosses the requested end. The last token is
    // followed by a lifecycle-only row and an unrelated chat at the cutoff.
    let mut start = crate::UsageRecord::new_millis(
        "late-start",
        /*observed_at_ms*/ 1_301,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_thread("thread-1")
    .with_operation("late-operation");
    start.event = Some("tool_started".into());
    start.started_at_ms = Some(1_301);
    journal.append_record(start)?;
    journal.append_record(
        crate::UsageRecord::new_millis(
            "other-chat",
            /*observed_at_ms*/ 1_301,
            /*input_tokens*/ 9,
            /*output_tokens*/ 1,
        )
        .with_thread("thread-0"),
    )?;
    publisher.publish_batch(crate::reader::REPORT_TAIL_LIMITS)?;
    let published = UsageReader::open_at(&root)?;
    assert!(published.records.is_empty());
    let latest = load_review_projection(&root, published.manifest())?.unwrap();
    for (id, at) in [("journal-before", 1_299), ("journal-at", 1_301)] {
        let mut row = crate::UsageRecord::new_millis(
            id, at, /*input_tokens*/ 2, /*output_tokens*/ 3,
        )
        .with_thread("thread-1")
        .with_operation("operation-5");
        row.event = Some("token_observation".into());
        row.provider_total_tokens = Some(5);
        journal.append_record(row)?;
    }
    let live = UsageReader::open_at(&root)?;
    assert_eq!(live.records.len(), 2);
    // Keep the same pinned files and scope, but require a proof across
    // the raw admission cutoff when exercising failed ID coverage below.
    let mut retired = UsageReader::open_at(&root)?;
    let retired_manifest = Arc::make_mut(&mut retired.manifest);
    retired_manifest.retired_observations = 1;
    retired_manifest.raw_admission_cutoff_at_ms = Some(1_200);
    // At a clipped start, count the lifecycle row without a measurement.
    // The seconds-only row precedes the cut and the published ID wins
    // over a repeated journal entry even though its timestamp differs.
    let mut lifecycle = crate::UsageRecord::new_millis(
        "journal-start",
        /*observed_at_ms*/ 1_119,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_thread("thread-1")
    .with_operation("fresh-operation");
    lifecycle.event = Some("tool_started".into());
    lifecycle.started_at_ms = Some(1_119);
    lifecycle.response_id = Some("outside-response".into());
    journal.append_record(lifecycle)?;
    journal.append_record(
        crate::UsageRecord::new(
            "journal-seconds",
            /*observed_at*/ 1,
            /*input_tokens*/ 1,
            /*output_tokens*/ 1,
        )
        .with_thread("thread-1"),
    )?;
    journal.append_record(
        crate::UsageRecord::new_millis(
            "append-0", /*observed_at_ms*/ 1_120, /*input_tokens*/ 9,
            /*output_tokens*/ 1,
        )
        .with_thread("thread-1"),
    )?;
    let overlay = UsageReader::open_at(&root)?;
    assert_eq!(overlay.records.len(), 4);
    // Unknowns and measured zero occupy different hours. The excluded
    // upper endpoint must not introduce a third measured phase.
    for (name, at, measured) in [
        ("unknown", 3_600_000, None),
        ("zero", 7_200_000, Some(0)),
        ("outside", 7_200_001, Some(12)),
    ] {
        let mut row = crate::UsageRecord::new_millis(
            name, at, /*input_tokens*/ 0, /*output_tokens*/ 0,
        )
        .with_thread("thread-0")
        .with_activity("unit_testing", "testing");
        row.event = Some("token_observation".into());
        row.provider_total_tokens = measured;
        journal.append_record(row)?;
    }
    let hours = UsageReader::open_at(&root)?;
    // Disjoint windows select one link by operation and one by response.
    // Both refer to a journal operation outside the window.
    let mut link = crate::UsageRecord::new_millis(
        "direct-link",
        /*observed_at_ms*/ 1_117,
        /*input_tokens*/ 1,
        /*output_tokens*/ 1,
    )
    .with_thread("thread-0");
    link.event = Some("token_observation".into());
    link.provider_total_tokens = Some(2);
    journal.append_record(link.clone().with_operation("fresh-operation"))?;
    link.id = "response-link".into();
    link.response_id = Some("outside-response".into());
    link.observed_at_ms = Some(1_116);
    journal.append_record(link)?;
    let linked = UsageReader::open_at(&root)?;
    let template = projection.partitions.remove(0);
    let db =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(crate::review_storage::query_error)?;
    let operations = |files: &[String]| -> Result<Vec<crate::review_state::ReviewOperation>> {
        let source = crate::review_storage::parquet_source(&root, files)?;
        crate::review_storage::query_rows_with_provenance(
            &db,
            &format!("SELECT * FROM {source} ORDER BY operation_id"),
            /*max_rows*/ 8,
        )
    };
    let mut expected = operations(std::slice::from_ref(&template.file))?;
    for (number, row) in expected.iter_mut().enumerate() {
        let mut partition = template.clone();
        partition.file = format!("fixture-{number}.parquet");
        partition.operation_index_file = format!("fixture-index-{number}.parquet");
        partition.partition = number as u64;
        partition.operation_count = 1;
        // Keep the original token's uncaptured operation-1 reference as
        // a real missing alias in the saved thread-1 checkpoint.
        if cases == PageProofCases::ChatWindows && number == 1 {
            row.operation_id = "operation-1-source".into();
        }
        if number == 1 || number == 3 {
            row.kind = crate::review_state::ReviewOperationKind::Tool;
            row.tool = Some("fixture-tool".into());
        }
        if cases == PageProofCases::ChatWindows && number == 3 {
            row.response_id = Some("late-response".into());
            row.phase = Some("implementation".into());
            row.activity = Some("coding".into());
            row.classification = Some("agent_declared".into());
        }
        if number == 5 || number == 7 {
            row.response_id = Some("shared-response".into());
            row.attempt_number = Some(2);
            row.retry_of_operation_id = Some("operation-3".into());
            row.work_native_project_id = Some("project".into());
            row.workstream_id = Some("stream".into());
            row.work_outcome_id = Some("outcome".into());
        }
        row.first_sequence = partition.partition * crate::review_state::REVIEW_PARTITION_SIZE + 1;
        row.source_sequence = row.first_sequence;
        crate::review_operation_storage::write_operation_rows(
            &root,
            &partition.file,
            std::slice::from_ref(row),
        )?;
        crate::review_storage::write_rows(
            &root,
            &partition.operation_index_file,
            std::slice::from_ref(row),
            crate::review_storage::OPERATION_INDEX_COLUMNS,
        )?;
        projection.partitions.push(partition);
    }
    // A single canonical file the size of four complete compactions must
    // stay intact beside the eight small sources. The old 1M-row sort would
    // have pulled all nine into the same wide run.
    let template = &projection.contribution_fragments[0];
    let whole = "review-contribution-whole.parquet";
    let membership = "membership-whole.parquet";
    let source =
        crate::review_storage::parquet_source(&root, std::slice::from_ref(&template.file))?;
    let members = crate::review_storage::parquet_source(
        &root,
        std::slice::from_ref(&template.membership_file),
    )?;
    crate::review_storage::write_query(
        &db,
        &root,
        whole,
        &format!(
            "SELECT s.* REPLACE ('whole-' || i::VARCHAR AS record_id, (i+9)::UBIGINT AS source_sequence) \
             FROM {source} s CROSS JOIN range(262144) r(i)"
        ),
    )?;
    crate::review_storage::write_query(
        &db,
        &root,
        membership,
        &format!("SELECT * REPLACE ('{whole}' AS segment_file) FROM {members}"),
    )?;
    projection.contribution_fragments.push(Fragment {
        file: whole.to_string(),
        membership_file: membership.to_string(),
        ..template.clone()
    });
    manifest.watermark = 17 * crate::review_state::REVIEW_PARTITION_SIZE;
    projection.watermark.sequence = manifest.watermark;
    let file = "fixture-projection.json";
    manifest.review_projection_file = Some(file.into());
    fs::write(
        root.join("segments").join(file),
        crate::metadata_pages::encode_review(&root, projection)?,
    )?;
    store.save(&manifest)?;
    assert!(!maintain(&root)?);
    let (header, mut pages) = crate::metadata_pages::review_header(&root, file)?;
    // A hit on the shared parsed-page cache must still check the source.
    let metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("segments").join(file))?)?;
    let page = root
        .join(crate::metadata_pages::REVIEW_PAGES)
        .join(metadata["metadataPages"][1][0].as_str().unwrap());
    let saved = fs::read(&page)?;
    fs::write(&page, b"[]")?;
    assert!(crate::metadata_pages::review_header(&root, file).is_err());
    fs::write(&page, saved)?;
    assert_eq!(crate::metadata_pages::review_header(&root, file)?.0, header);
    let select = |names: &[String]| {
        select_paged(
            &root,
            &header,
            names,
            TimeRange::all(),
            &UsageFilter::default(),
        )
    };
    let selected = select(&pages).unwrap();
    assert_eq!(selected.operations.len(), 1);
    assert_eq!(operations(&selected.operations)?, expected);
    assert_eq!(build_existing_chat_prefixes(&root)?, 0);
    let timelines = selected.timeline_files(&selected.operations).unwrap();
    let thread = UsageFilter::default().for_thread("thread-1");
    let mut scoped = header.clone();
    // Only the original eight contributions belong to this reader. The
    // synthetic large run below serves the independent storage-bound test.
    scoped.contribution_fragments = review_fragments(&root, &pages)?;
    scoped.contribution_fragments.retain(|f| f.file != whole);
    scoped.watermark.sequence = original.manifest().watermark;
    scoped.operation_id_index_file = None;
    prefix::tests::check_storage(
        &root,
        &header,
        &pages,
        (cases == PageProofCases::ChatWindows).then_some((&original, &scoped)),
    )?;
    // One clustered file plus a full fresh batch exceeds a single SQL
    // scan. Only the fresh rows require Parquet on the packed path. The
    // explicit override below must later reopen both bounded batches.
    let mut extended = scoped.clone();
    extended.watermark.sequence = appended.manifest().watermark;
    extended.watermark.byte_offset = appended.manifest().journal_byte_offset;
    for (row, position) in tail.iter().zip(positions).take(MAX_PARQUET_FILES) {
        let contribution =
            crate::review_state::ReviewContribution::from_fact(position.sequence, row);
        let file = format!("fixture-append-{}.parquet", position.sequence);
        crate::review_storage::write_rows(
            &root,
            &file,
            std::slice::from_ref(&contribution),
            crate::review_storage::CONTRIBUTION_COLUMNS,
        )?;
        extended.contribution_fragments.push(Fragment {
            file,
            membership_file: format!("fixture-membership-{}.parquet", position.sequence),
            min_observed_at_ms: contribution.observed_at_ms,
            max_observed_at_ms: contribution.observed_at_ms,
        });
    }
    // Use the real publication fragments. The new operation starts at
    // the exclusive end, outside both of these operation windows.
    let mut recent = scoped.clone();
    recent.watermark = latest.watermark;
    recent.contribution_fragments = latest.contribution_fragments;
    // Install exact addresses matching the fixture's split operation
    // partitions. A measurement is included at the lower bound while an
    // ordinary operation ending at that instant is already outside.
    let mut delayed = recent.clone();
    let late_unassigned = TimeRange::from_millis(/*start_ms*/ 1_130, /*end_ms*/ 1_140)?;
    let late_work = TimeRange::from_millis(/*start_ms*/ 1_150, /*end_ms*/ 1_301)?;
    if cases == PageProofCases::ChatWindows {
        // The original marker now covers only 3, 4, 6 and 7. A stale hit
        // on 5 must also route to its live replacement in the four-file tail.
        let segments = root.join("segments");
        for number in [0, 1, 2, 5] {
            let file = &mut delayed.partitions[number].operation_index_file;
            let replacement = format!("late-index-{number}.parquet");
            fs::copy(segments.join(file.as_str()), segments.join(&replacement))?;
            *file = replacement;
        }
        let entries = |rows: &[crate::review_state::ReviewOperation]| {
            rows.iter()
                .map(|row| operation_id_index::OperationIdEntry {
                    operation_id: row.operation_id.clone(),
                    first_sequence: row.first_sequence,
                })
                .collect()
        };
        delayed.watermark.sequence = expected[2].first_sequence;
        delayed.operation_id_index_file = Some(operation_id_index::publish(
            &root,
            operation_id_index::OperationIdIndex {
                version: 1,
                hash_version: crate::id_index::ID_HASH_VERSION,
                watermark: Default::default(),
                complete_from_sequence: delayed.complete_from_sequence,
                runs: Vec::new(),
            },
            delayed.watermark,
            delayed.retired_operation_rows,
            "fixture-early",
            entries(&expected[..3]),
        )?);
        let early = operation_id_index::load(&root, &delayed)?.unwrap();
        delayed.watermark = header.watermark;
        delayed.operation_id_index_file = Some(operation_id_index::publish(
            &root,
            early,
            delayed.watermark,
            delayed.retired_operation_rows,
            "fixture-late",
            entries(&expected[3..]),
        )?);
    }
    let before = TimeRange::from_millis(/*start_ms*/ 1, /*end_ms*/ 1_300)?;
    let crossing = TimeRange::from_millis(/*start_ms*/ 1, /*end_ms*/ 1_301)?;
    // Even when every append is pruned, the count must not try to open
    // the full batch plus the next publication in a single scan.
    let mut oversized = extended.clone();
    oversized.watermark = recent.watermark;
    oversized
        .contribution_fragments
        .push(recent.contribution_fragments.last().unwrap().clone());
    let pruned = selection(&root, &oversized, before, &thread).unwrap();
    assert!(pruned.bounded_contribution_tail().is_none());
    let clipped = TimeRange::from_millis(/*start_ms*/ 1_119, /*end_ms*/ 1_165)?;
    let active = TimeRange::from_millis(/*start_ms*/ 1_119, /*end_ms*/ 1_301)?;
    let sparse = TimeRange::from_millis(/*start_ms*/ 1_119, /*end_ms*/ 1_121)?;
    let before_start = TimeRange::from_millis(/*start_ms*/ 1_111, /*end_ms*/ 1_119)?;
    let direct_only = TimeRange::from_millis(/*start_ms*/ 1_117, /*end_ms*/ 1_119)?;
    let response_only = TimeRange::from_millis(/*start_ms*/ 1_111, /*end_ms*/ 1_117)?;
    let hourly = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 1_165)?;
    let multi_hour = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 7_200_001)?;
    let over_limit = TimeRange::from_millis(/*start_ms*/ 1_119, /*end_ms*/ 1_300)?;
    // Reject a run whose advertised input alone exceeds the count budget,
    // even if this particular chat would select only a handful of rows.
    let mut huge = storage::load(&root).unwrap();
    for run in &mut huge.contributions {
        run.rows = u64::MAX;
    }
    let huge = huge.select(&root, &scoped, &[], clipped, &thread).unwrap();
    assert!(!huge.contributions.is_empty());
    assert!(
        huge.clipped_contribution_sources(&huge.contributions)
            .is_none()
    );
    let absent = UsageFilter::default().for_thread("absent");
    // Both threads overlap in wall time, with distinct model costs, operation
    // kinds and work assignments. Only thread-1 has a saved checkpoint.
    let tree = UsageFilter::default().for_threads((0..762).map(|id| format!("thread-{id}")));
    let sparse_tree = UsageFilter::default().for_threads((1..763).map(|id| format!("thread-{id}")));
    let subset = UsageFilter::default().for_threads(["thread-1".into(), "unseen-'β".into()]);
    let all = TimeRange::all();
    let scenarios = match cases {
        PageProofCases::BatchOverflow => vec![(&appended, &extended, &thread, all, 2, 4)],
        PageProofCases::ChatWindows => vec![
            (&live, &delayed, &thread, late_unassigned, 1, 2),
            (&live, &delayed, &thread, late_work, 1, 1),
            (&published, &recent, &thread, before, 1, 4),
            (&live, &recent, &thread, before, 1, 4),
            (&published, &recent, &thread, crossing, 1, 4),
            (&live, &recent, &thread, crossing, 1, 4),
            (&original, &scoped, &thread, clipped, 1, 3),
            (&original, &scoped, &thread, sparse, 1, 3),
            (&published, &recent, &absent, active, 1, 0),
            (&overlay, &recent, &thread, active, 1, 4),
            (&overlay, &recent, &thread, before_start, 1, 3),
            (&live, &oversized, &thread, over_limit, 1, 3),
            (&original, &scoped, &thread, all, 1, 4),
        ],
        PageProofCases::ChatTrees => vec![
            (&live, &recent, &subset, crossing, 1, 4),
            (&live, &recent, &sparse_tree, crossing, 1, 4),
            (&live, &recent, &tree, crossing, 1, 8),
            // A rolling cut selects a published append with no journal.
            // At a historical cut both append files and journal are pruned.
            (&published, &recent, &tree, active, 1, 6),
            (&live, &recent, &tree, clipped, 1, 6),
            (&original, &scoped, &subset, clipped, 1, 3),
            (&original, &scoped, &tree, clipped, 1, 6),
            (&original, &scoped, &tree, hourly, 1, 8),
            (&hours, &recent, &tree, multi_hour, 1, 9),
            (&overlay, &recent, &tree, active, 1, 7),
            (&overlay, &recent, &tree, before_start, 1, 6),
            (&linked, &recent, &tree, direct_only, 1, 6),
            (&linked, &recent, &tree, response_only, 1, 6),
            (&original, &scoped, &tree, all, 1, 8),
            (&original, &scoped, &sparse_tree, all, 1, 4),
        ],
    };
    for (original, scoped, filter, range, batches, details) in scenarios {
        let prepare_reader =
            |reader: &UsageReader, filter: &UsageFilter, scoped: &Descriptor, clustered| {
                let connection = crate::duckdb_connection::open_read_in_memory(
                    crate::duckdb_connection::ReadBudget::Report,
                )
                .map_err(crate::review_storage::query_error)?;
                crate::report_query::ReportQuery::from_sources(
                    reader,
                    range,
                    filter,
                    connection,
                    crate::report_query::Materialization::Foreground,
                    /*background_cancellation*/ None,
                    crate::report_sources::Sources {
                        descriptor: Some(std::sync::Arc::new(scoped.clone())),
                        clustered,
                        ..Default::default()
                    },
                )
            };
        let prepare_for =
            |filter: &UsageFilter, clustered| prepare_reader(original, filter, scoped, clustered);
        let prepare = |clustered| prepare_for(filter, clustered);
        INDEXED_OBSERVATIONS.set(None);
        let accelerated = if range == late_unassigned {
            let mut index = operation_id_index::load(&root, scoped)?.unwrap();
            let segments = root.join("segments");
            let probe = |index: &operation_id_index::OperationIdIndex, stamp: &str| {
                let mut changed = scoped.clone();
                changed.operation_id_index_file =
                    Some(operation_id_index::write(&root, index, stamp)?);
                prepare_reader(
                    original,
                    filter,
                    &changed,
                    selection(&root, &changed, range, filter),
                )
            };
            // Both hash ranges cover operation-3. Simulate a missing hint
            // and unreadable data in the disjoint run: a global probe fails.
            let unrelated = &index.runs[0].run;
            let files = [&unrelated.data_file, unrelated.bloom_file.as_ref().unwrap()];
            for file in files {
                fs::rename(segments.join(file), segments.join(format!("{file}.saved")))?;
            }
            assert!(
                crate::review_projection::resolve_operations(
                    &root,
                    scoped,
                    &std::collections::BTreeSet::from(["operation-3".into()]),
                    /*parquet_fallback*/ None,
                    crate::read_cancel::check,
                )
                .is_err()
            );
            let accelerated = prepare(selection(&root, scoped, range, filter))?;
            for file in files {
                fs::rename(segments.join(format!("{file}.saved")), segments.join(file))?;
            }
            // Missing data on a matching run and a second overlapping
            // exact address must both be caught before a report can escape.
            let mut repeated = index.runs[1].clone();
            repeated.run.data_file = "repeated-late.bin".into();
            repeated.run.bloom_file = None;
            index.runs.push(repeated);
            assert!(probe(&index, "missing-late").is_err());
            fs::copy(
                segments.join(&index.runs[1].run.data_file),
                segments.join(&index.runs[2].run.data_file),
            )?;
            // A packed error retries through the canonical work join. The
            // report must reject the duplicate even on that second path.
            let error = probe(&index, "duplicate-late")
                .err()
                .expect("overlapping live addresses must fail");
            let crate::StorageError::InvalidData(message) = error else {
                panic!("unexpected duplicate lookup failure: {error}");
            };
            assert_eq!(
                message,
                "performance report stage work_operation_lookup: conflicting current operation addresses"
            );
            accelerated
        } else {
            prepare(selection(&root, scoped, range, filter))?
        };
        if range == clipped && filter == &tree {
            assert_eq!(INDEXED_OBSERVATIONS.take(), Some(5));
        } else if range == hourly {
            assert_eq!(INDEXED_OBSERVATIONS.take(), Some(7));
        } else if range == active && filter == &tree {
            assert_eq!(INDEXED_OBSERVATIONS.take(), Some(6));
        } else if range == clipped {
            assert_eq!(INDEXED_OBSERVATIONS.take(), Some(2));
        } else if [sparse, before_start, direct_only, response_only].contains(&range)
            || filter == &absent
        {
            assert_eq!(INDEXED_OBSERVATIONS.take(), Some(0));
        } else if range == active {
            // The canonical append and reconciled journal remain separate.
            assert_eq!(INDEXED_OBSERVATIONS.take(), Some(3));
        } else if range == all || range == over_limit {
            assert_eq!(INDEXED_OBSERVATIONS.take(), None);
        }
        assert_eq!(accelerated.contribution_batch_count, batches);
        // Compare with the same run list using the ordinary SQL counts.
        let mut ordinary = selection(&root, scoped, range, filter).unwrap();
        ordinary.timelines = timeline::Inputs::default();
        if range != all {
            ordinary.contribution_tail = None;
            assert_eq!(
                accelerated.selected_record_count,
                Some(original.totals(range, filter)?.records),
            );
        }
        let canonical = prepare(Some(ordinary))?;
        assert!(canonical.timeline.is_none());
        if range == direct_only || range == response_only {
            // Either reference to the clipped lifecycle requires ordinary
            // work joins. A disjoint overlay in the same interval does not.
            assert!(accelerated.timeline.is_none());
        } else {
            let timeline = accelerated.timeline.as_ref().unwrap();
            assert_eq!(
                timeline.reused_measurements,
                usize::from(range == all || range == before || range == crossing),
            );
            assert_eq!(accelerated.chat_facets().is_some(), range != over_limit);
            assert_eq!(timeline.detail_count, details);
        }
        let review = original.review_from_query(range, filter, &accelerated)?;
        assert_eq!(
            review,
            original.review_from_query(range, filter, &canonical)?
        );
        if range == late_unassigned || range == late_work {
            // These canonical rows must remain available for the explicit
            // overrides below without being added to the operation timeline.
            let addresses: String = accelerated.connection.query_row(
                "SELECT string_agg(operation_id, ',' ORDER BY operation_id) FROM work_operation_lookup",
                [],
                |row| row.get(0),
            ).map_err(crate::review_storage::query_error)?;
            assert_eq!(
                addresses,
                if range == late_work {
                    "operation-3,operation-5"
                } else {
                    "operation-3"
                }
            );
        }
        if range == active && filter == &tree && original.records.is_empty() {
            // A bad timestamp bound in the final append must invalidate
            // the entire count, including earlier already counted files.
            let mut invalid = selection(&root, scoped, range, filter).unwrap();
            let tail = &mut invalid.contribution_tail.as_mut().unwrap().fragments;
            assert!(tail.len() > 1);
            let last = tail.last_mut().unwrap();
            last.min_observed_at_ms = last.max_observed_at_ms;
            let fallback = prepare(Some(invalid))?;
            assert!(fallback.chat_facets().is_none());
            assert_eq!(
                fallback.selected_record_count,
                canonical.selected_record_count
            );
            assert_eq!(
                original.review_from_query(range, filter, &fallback)?,
                review
            );
        }
        if range == all && filter == &tree {
            // The input binding is still correct, so the speculative read
            // skips thread-1 in both families. Losing just the checkpoint
            // marker must discard those buffers and scan both threads.
            let mut lost = selection(&root, scoped, range, filter).unwrap();
            let metrics = lost.measurement_files(&lost.contributions).unwrap();
            assert!(lost.prefix_hint("thread-1", &timelines, &metrics).is_some());
            lost.chat_prefixes
                .get_mut(&prefix::key("thread-1"))
                .unwrap()
                .run
                .file = "missing.chat".into();
            let restarted = prepare(Some(lost))?;
            assert_eq!(restarted.timeline.as_ref().unwrap().reused_measurements, 0);
            assert_eq!(
                original.review_from_query(range, filter, &restarted)?,
                review
            );
            assert_eq!(
                original.summary_from_query(range, filter, &restarted)?,
                original.summary_from_query(range, filter, &canonical)?
            );
        }
        if range == multi_hour {
            assert_eq!(
                &review["providerTokenHours"].as_array().unwrap()[1..],
                &[
                    serde_json::json!({"startMs":3600000,"measuredTokens":0,"observationCount":1,"unknownObservations":1}),
                    serde_json::json!({"startMs":7200000,"measuredTokens":0,"observationCount":1,"unknownObservations":0,"phases":{"testing":0}}),
                ],
            );
        }
        if range == clipped && filter == &subset {
            // Count the same quoted explicit set from bounded primary
            // columns if the optional timestamp blocks are unavailable.
            let mut projected = selection(&root, scoped, range, filter).unwrap();
            projected.observation_times.clear();
            let projected = prepare(Some(projected))?;
            assert!(projected.chat_facets().is_some());
            assert_eq!(
                projected.selected_record_count,
                accelerated.selected_record_count
            );
            assert_eq!(
                review,
                original.review_from_query(range, filter, &projected)?
            );
            // A count can fail after admission. The immutable measurement
            // read alone cannot establish the number of lifecycle records.
            let mut missing = selection(&root, scoped, range, filter).unwrap();
            missing.can_project_count = false;
            missing.observation_times.clear();
            assert!(missing.can_count_window(&missing.contributions));
            let fallback = prepare(Some(missing))?;
            assert!(fallback.chat_facets().is_none());
            assert_eq!(
                fallback.selected_record_count,
                canonical.selected_record_count
            );
            assert_eq!(
                review,
                original.review_from_query(range, filter, &fallback)?
            );
        }
        if range == crossing && filter == &tree {
            // Even a valid prefix and measurement set must lose to the
            // canonical winner scan if the raw ID proof is unavailable.
            let mut unproven = selection(&root, scoped, range, filter).unwrap();
            unproven.contribution_tail.as_mut().unwrap().proof = None;
            let fallback = prepare_reader(&retired, filter, scoped, Some(unproven))?;
            assert!(fallback.timeline.is_none());
            let mut ordinary = selection(&root, scoped, range, filter).unwrap();
            ordinary.timelines = timeline::Inputs::default();
            ordinary.contribution_tail = None;
            let sql = prepare_reader(&retired, filter, scoped, Some(ordinary))?;
            assert_eq!(
                retired.review_from_query(range, filter, &fallback)?,
                retired.review_from_query(range, filter, &sql)?
            );
            assert_eq!(
                retired.summary_from_query(range, filter, &fallback)?,
                retired.summary_from_query(range, filter, &sql)?
            );
        }
        assert_eq!(
            original.summary_from_query(range, filter, &accelerated)?,
            original.summary_from_query(range, filter, &canonical)?,
        );
        let explicit = std::collections::BTreeSet::from(["operation-5".to_string()]);
        assert_eq!(
            serde_json::to_value(original.bound_effort_from_query(
                range,
                &explicit,
                &accelerated
            )?)?,
            serde_json::to_value(original.bound_effort_from_query(range, &explicit, &canonical)?)?,
        );
        let work = |query: &crate::report_query::ReportQuery| -> Result<_> {
            let rows =
                crate::work_binding_report::bound_work_effort_from_query(query, range, &explicit)?;
            Ok(serde_json::to_value(
                rows.into_iter()
                    .map(|row| (row.context, row.effort))
                    .collect::<Vec<_>>(),
            )?)
        };
        assert_eq!(work(&accelerated)?, work(&canonical)?);
        if filter == &sparse_tree {
            // Both scopes contain only thread-1 of the two live chats.
            // Compare the shared table against the literal predicate,
            // including the sibling's append and later lazy work lookup.
            let small = prepare_for(&subset, selection(&root, scoped, range, &subset))?;
            assert_eq!(review, original.review_from_query(range, &subset, &small)?);
            assert_eq!(work(&accelerated)?, work(&small)?);
        }
        if range == all && batches == 2 {
            // Simulate maintenance packing the fresh batch one run at a time.
            // Crossing the SQL scan limit must not discard the chat prefix.
            let mut many = storage::load(&root).unwrap();
            let mut writer = storage::Writer::acquire(&root)?.unwrap();
            let columns =
                crate::report_query::sql_columns(crate::review_storage::CONTRIBUTION_COLUMNS);
            let start = scoped.contribution_fragments.len() - MAX_PARQUET_FILES;
            for fragment in &scoped.contribution_fragments[start..] {
                let source = crate::reader_query::parquet_source(
                    &root.join("segments"),
                    std::slice::from_ref(&fragment.file),
                    &columns,
                )?;
                let sql = crate::report_metrics::clustered_measurements(&source);
                many.contributions.push(writer.write_run(
                    storage::Contents::Parquet,
                    &mut [fragment.file.clone()],
                    /*rows*/ 1,
                    fragment.min_observed_at_ms,
                    fragment.max_observed_at_ms,
                    |path| {
                        crate::review_storage::write_query(
                            &db,
                            &root,
                            path.file_name().unwrap().to_str().unwrap(),
                            &sql,
                        )
                    },
                )?);
            }
            let started = std::time::Instant::now();
            let budget = std::time::Duration::MAX;
            assert!(!many.refresh_measurements(&mut writer, started, budget)?);
            assert!(!many.refresh_blocks(&mut writer, started, budget)?);
            drop(writer);
            let packed = many
                .clone()
                .select(&root, scoped, &[], range, filter)
                .unwrap();
            assert_eq!(packed.contributions.len(), MAX_PARQUET_FILES + 1);
            let history = prepare(Some(packed))?;
            assert!(history.chat_facets().is_some());
            assert_eq!(history.timeline.as_ref().unwrap().reused_measurements, 1);
            assert_eq!(history.contribution_batch_count, batches);
            assert_eq!(
                original.review_from_query(range, filter, &history)?,
                original.review_from_query(range, filter, &canonical)?,
            );
            assert_eq!(work(&history)?, work(&canonical)?);
            drop(history);
            // Compare global reports with the same canonical partitions.
            // The last published row is either a packed overflow or a
            // fresh file, plus one distinct journal row. Only those two
            // records should need staging in either case.
            let global = UsageFilter::default();
            let spill = root.join("wide-spill");
            fs::create_dir(&spill)?;
            let baseline = original.review_from_query(
                range,
                &global,
                &prepare_for(&global, /*clustered*/ None)?,
            )?;
            for name in ["overflow", "append"] {
                let connection = crate::duckdb_connection::open_background_report(
                    &root.join(format!("{name}.duckdb")),
                    &spill,
                )
                .map_err(crate::review_storage::query_error)?;
                let query = crate::report_query::ReportQuery::from_sources(
                    original,
                    range,
                    &global,
                    connection,
                    crate::report_query::Materialization::Background,
                    Some(crate::global_review_cancel::GlobalReviewCancellation::for_store(&root)),
                    crate::report_sources::Sources {
                        descriptor: Some(Arc::new(scoped.clone())),
                        clustered: many.clone().select(&root, scoped, &[], range, &global),
                        ..Default::default()
                    },
                )?;
                let staged: (String, u64, String) = query
                    .connection
                    .query_row(
                        "SELECT string_agg(record_id, ',' ORDER BY record_id),
                                current_setting('threads')::UBIGINT, current_setting('memory_limit')
                         FROM report_slice.fresh_measurements",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(crate::review_storage::query_error)?;
                assert_eq!(
                    staged,
                    (
                        format!(
                            "append-{},append-{MAX_PARQUET_FILES}",
                            MAX_PARQUET_FILES - 1
                        ),
                        8,
                        "2.5 GiB".into(),
                    ),
                );
                assert_eq!(
                    original.review_from_query(range, &global, &query)?,
                    baseline
                );
                many.contributions.pop();
            }
        }
        if range == TimeRange::all() && batches == 1 && filter == &thread {
            // Damage a directory after its reader acquired the original stamp.
            // That reader must detect it, and the next report must use the
            // original measurement input without losing any categories.
            let metrics = selected
                .measurement_files(&selected.contributions[..1])
                .unwrap();
            let files = [timelines.clone(), metrics.clone()].concat();
            let pinned = selected.blocks(&root, "thread-1", &files).unwrap();
            let index = storage::load(&root).unwrap();
            let block = index
                .blocks
                .values()
                .find(|run| run.sources(&root).is_ok_and(|sources| sources == metrics))
                .unwrap();
            let path = root.join("segments").join(&block.file);
            let mut data = fs::read(&path)?;
            // Corruption of the selected block in a later file must fail
            // the entire visit even after an earlier file was delivered.
            let identity = b"thread-1";
            let position = data
                .windows(identity.len())
                .position(|v| v == identity)
                .unwrap();
            data[position] ^= 1;
            fs::write(&path, &data)?;
            let error = pinned.visit(|_| Ok(())).unwrap_err();
            assert!(
                matches!(error, crate::StorageError::InvalidData(message) if message == "damaged review thread block")
            );
            let error = pinned
                .read_ahead(
                    tree.thread_ids.as_ref(),
                    /*covered*/ 0,
                    /*budget*/ 1 << 20,
                    crate::read_cancel::scoped_check(),
                )
                .unwrap_err();
            assert!(
                matches!(error, crate::StorageError::InvalidData(message) if message == "damaged review thread block")
            );
            // Admit both files before either read finishes. The good file
            // exhausts the allowance while the other detects corruption.
            assert_eq!(files.len(), 2);
            let admitted = std::sync::Barrier::new(2);
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let error = pinned
                .read_ahead(
                    tree.thread_ids.as_ref(),
                    /*covered*/ 0,
                    /*budget*/ 1,
                    || {
                        if calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < 2 {
                            admitted.wait();
                        }
                        Ok(())
                    },
                )
                .unwrap_err();
            assert!(
                matches!(error, crate::StorageError::InvalidData(message) if message == "damaged review thread block")
            );
            data[position] ^= 1;
            let checksum = data.len() - 36;
            data[checksum] ^= 1;
            fs::write(path, data)?;
            assert!(pinned.visit(|_| Ok(())).is_err());
            let fallback = prepare(selection(&root, scoped, range, &thread))?;
            assert!(fallback.chat_facets().is_none());
            assert_eq!(
                original.review_from_query(range, &thread, &fallback)?,
                original.review_from_query(range, &thread, &canonical)?,
            );
            let fallback = prepare_for(&tree, selection(&root, scoped, range, &tree))?;
            assert!(fallback.chat_facets().is_none());
            let mut plain = selection(&root, scoped, range, &tree).unwrap();
            plain.timelines = timeline::Inputs::default();
            let sql = prepare_for(&tree, Some(plain))?;
            assert_eq!(
                original.review_from_query(range, &tree, &fallback)?,
                original.review_from_query(range, &tree, &sql)?,
            );
        }
    }
    if cases != PageProofCases::ChatWindows {
        return Ok(());
    }

    // A replacement may move out of the selected window. A fresh point
    // exactly at its start must still be counted, alongside untouched rows.
    let mut point = expected[1].clone();
    point.first_sequence = 8 * crate::review_state::REVIEW_PARTITION_SIZE + 1;
    point.operation_id = "fresh-point".into();
    point.source_sequence = point.first_sequence;
    point.started_at_ms = Some(1_119);
    point.ended_at_ms = point.started_at_ms;
    point.duration_ms = Some(0);
    let mut other = point.clone();
    other.first_sequence += 1;
    other.source_sequence = other.first_sequence;
    other.operation_id = "other-point".into();
    other.thread_id = Some("thread-0".into());
    let mut inputs = selected.operations.clone();
    let last = "fresh-operation.parquet";
    inputs.push(last.into());
    crate::review_operation_storage::write_operation_rows(&root, last, &[point, other])?;
    let excluded = HashSet::from([expected[3].first_sequence]);
    let scan = |files: &[String], timelines: &[String], observed: &mut Vec<String>| {
        crate::report_query::timeline_scan::scan(
            &root,
            files,
            timelines,
            &UsageFilter::default().for_thread("thread-1"),
            &excluded,
            clipped,
            |row| {
                observed.push(row.operation_id.to_owned());
                Ok(())
            },
        )
    };
    let mut observed = Vec::new();
    scan(&inputs, &timelines, &mut observed)?;
    observed.sort();
    assert_eq!(observed, ["fresh-point", "operation-5", "operation-7"]);
    // A replacement can uncover the entire run. Nine canonical files span
    // more than one reader stripe, including groups with no eligible chat.
    let mut fresh = header
        .partitions
        .iter()
        .map(|p| p.file.clone())
        .collect::<Vec<_>>();
    fresh.push(last.into());
    observed.clear();
    scan(&fresh, &[], &mut observed)?;
    assert_eq!(observed, ["operation-5", "operation-7", "fresh-point"]);
    // Saving the projected batches must preserve ordering, replacements,
    // a point on the lower bound and exact thread membership. A capacity
    // miss cannot return a partially prepared suffix.
    let direct = UsageFilter::default().for_thread("thread-1");
    for filter in [&direct, &tree] {
        let prepare = |budget| {
            crate::report_query::timeline_scan::Partitions::prepare(
                &root, &fresh, filter, &excluded, clipped, budget,
            )
        };
        assert!(prepare(/*budget*/ 1)?.is_none());
        let mut prepared = Vec::new();
        prepare(/*budget*/ 8 << 20)?.unwrap().visit(&fresh, |row| {
            prepared.push(row.operation_id.to_owned());
            Ok(())
        })?;
        let mut streamed = Vec::new();
        crate::report_query::timeline_scan::scan(
            &root,
            &fresh,
            &[],
            filter,
            &excluded,
            clipped,
            |row| {
                streamed.push(row.operation_id.to_owned());
                Ok(())
            },
        )?;
        assert_eq!(prepared, streamed);
    }
    // A truncated last file must fail at its original place in the stream.
    let path = root.join("segments").join(last);
    let length = fs::metadata(&path)?.len();
    fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_len(length - 1)?;
    observed.clear();
    assert!(scan(&fresh, &[], &mut observed).is_err());
    assert!(
        crate::report_query::timeline_scan::Partitions::prepare(
            &root,
            &fresh,
            &direct,
            &excluded,
            clipped,
            /*budget*/ 8 << 20,
        )
        .is_err()
    );
    assert_eq!(observed, ["operation-5", "operation-7"]);
    fs::write(root.join("segments").join(&timelines[0]), b"damaged")?;
    let fallback = select(&pages).unwrap();
    assert_eq!(fallback.timeline_files(&fallback.operations), None);
    assert_eq!(operations(&fallback.operations)?, expected);
    drop(fallback);
    // Both thread identities survive even when the caller's operation
    // window excludes them. Only the unknown alias can skip an exact probe.
    let narrow = select_paged(
        &root,
        &header,
        &pages,
        TimeRange::from_millis(/*start_ms*/ 2_000, /*end_ms*/ 2_100)?,
        &UsageFilter::default().for_thread("thread-1"),
    )
    .unwrap();
    assert!(narrow.operations.is_empty());
    let filter = narrow.operation_filter(&root, &header).unwrap();
    let checkpoint = narrow.chat_prefixes.get(&prefix::key("thread-1"));
    let alias = crate::id_hash("operation-1");
    let requested = vec![
        String::from("operation-0"),
        "operation-7".into(),
        "operation-1".into(),
    ];
    let mut ids = requested.clone();
    assert!(filter.excludes_all(vec![alias], checkpoint));
    assert!(filter.excludes_all(vec![alias], /*checkpoint*/ None));
    // Exercise a negative lookup that must actually consult the page.
    let interior = expected
        .iter()
        .map(|row| crate::id_hash(&row.operation_id))
        .min()
        .unwrap()
        + 1;
    assert!(filter.excludes_all(vec![interior], checkpoint));
    assert!(!filter.excludes_all(
        requested.iter().map(|id| crate::id_hash(id)).collect(),
        checkpoint
    ));
    assert!(filter.retain_candidates(&mut ids));
    assert_eq!(ids, ["operation-0", "operation-7"]);

    // An index replacement after the clustered build introduces a real
    // operation under the alias. Check the newly uncovered file as well.
    let mut appended = header.clone();
    appended.partitions[0].operation_index_file = "replacement.parquet".into();
    crate::review_storage::write_rows(
        &root,
        &appended.partitions[0].operation_index_file,
        &[serde_json::json!({"operation_id":"operation-1","first_sequence":1})],
        crate::review_storage::OPERATION_INDEX_COLUMNS,
    )?;
    let mut ids = vec![
        String::from("operation-7"),
        "operation-1".into(),
        "other".into(),
    ];
    let updated = narrow.operation_filter(&root, &appended).unwrap();
    assert!(!updated.excludes_all(vec![alias], checkpoint));
    assert!(filter.excludes_all(vec![alias], checkpoint));
    updated.retain_candidates(&mut ids);
    drop(updated);
    assert_eq!(ids, ["operation-7", "operation-1"]);

    // Keep the original selection pinned across an address replacement
    // and new partitions that have yet to make it into a filter.
    let partition_size = crate::review_state::REVIEW_PARTITION_SIZE;
    let append_index = |snapshot: &mut Descriptor, count: u64| -> Result<String> {
        let mut part = header.partitions[0].clone();
        part.partition = snapshot.partitions.len() as u64;
        part.operation_count = count.try_into().unwrap();
        part.operation_index_file = format!("tail-{}-{count}.parquet", part.partition);
        let first = part.partition * partition_size + 1;
        let end = first + count;
        crate::review_storage::write_query(
            &db,
            &root,
            &part.operation_index_file,
            &format!(
                "SELECT 'tail-' || i::VARCHAR AS operation_id, i::UBIGINT AS first_sequence \
                 FROM range({first}, {end}) r(i)"
            ),
        )?;
        snapshot.partitions.push(part);
        Ok(format!("tail-{first}"))
    };
    let mut delayed = appended.clone();
    for uncovered in 2..=17 {
        ids.push(append_index(&mut delayed, /*count*/ 1)?);
        if matches!(uncovered, 5 | 16) {
            let mut candidates = ids.clone();
            candidates.push("absent".into());
            let filter = narrow.operation_filter(&root, &delayed).unwrap();
            filter.retain_candidates(&mut candidates);
            assert_eq!(candidates, ids);
            let last_partition = delayed.partitions.last().unwrap().partition;
            let mut last = vec![ids.last().unwrap().clone()];
            assert_eq!(
                filter.candidate_partitions(&mut last),
                Some(std::collections::BTreeSet::from([last_partition]))
            );
            if uncovered == 16 {
                // The same full hash in the first and last tail files must
                // retain both sources for exact duplicate detection.
                let mut repeated = delayed.clone();
                let part = repeated.partitions.last_mut().unwrap();
                part.operation_index_file = "repeated-tail.parquet".into();
                crate::review_storage::write_rows(
                    &root,
                    &part.operation_index_file,
                    &[serde_json::json!({
                        "operation_id": "operation-1",
                        "first_sequence": last_partition * partition_size + 1,
                    })],
                    crate::review_storage::OPERATION_INDEX_COLUMNS,
                )?;
                let filter = narrow.operation_filter(&root, &repeated).unwrap();
                let mut alias = vec!["operation-1".into()];
                assert_eq!(
                    filter.candidate_partitions(&mut alias),
                    Some(std::collections::BTreeSet::from([0, last_partition]))
                );
            }
        }
    }
    assert!(narrow.operation_filter(&root, &delayed).is_none());
    delayed.partitions.pop().unwrap();
    delayed.partitions.last_mut().unwrap().operation_count += 1;
    assert!(narrow.operation_filter(&root, &delayed).is_none());

    // A replacement plus four full partitions is just over the key
    // budget. The same full partitions alone must still be readable.
    let mut dense = appended.clone();
    for _ in 0..4 {
        append_index(&mut dense, partition_size)?;
    }
    assert!(narrow.operation_filter(&root, &dense).is_none());
    dense.partitions[0] = header.partitions[0].clone();
    assert!(narrow.operation_filter(&root, &dense).is_some());

    appended.complete_from_sequence = 2;
    assert!(narrow.operation_filter(&root, &appended).is_none());

    // Damage after pinning must preserve every ID for the exact route.
    let data = root
        .join("segments")
        .join(&narrow.operation_proofs[0].filter.file);
    let mut bytes = fs::read(&data)?;
    bytes[0] ^= 1;
    fs::write(&data, bytes)?;
    assert!(!filter.excludes_all(vec![interior], checkpoint));
    assert!(!filter.excludes_all(vec![alias], checkpoint));
    let mut ids = requested.clone();
    assert!(!filter.retain_candidates(&mut ids));
    assert_eq!(ids, requested);
    drop(filter);
    drop(narrow);
    assert_eq!(selected.contributions.len(), 2);
    assert_eq!(selected.contributions[1], whole);
    let derived = selected.contributions[0].clone();
    drop(selected);

    let page = |rows: &[Fragment]| -> Result<String> {
        let name = storage::digest(&rows)?;
        fs::write(
            root.join(crate::metadata_pages::REVIEW_PAGES).join(&name),
            serde_json::to_vec(rows)?,
        )?;
        Ok(name)
    };
    let last = pages.pop().unwrap();
    let mut fragments = review_fragments(&root, &[last])?;
    fragments.push(Fragment {
        file: "review-contribution-new.parquet".into(),
        membership_file: "membership-new.parquet".into(),
        min_observed_at_ms: 2_000,
        max_observed_at_ms: 2_000,
    });
    pages.push(page(&fragments)?);
    let before_append = select_paged(
        &root,
        &header,
        &pages,
        TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 2_000)?,
        &UsageFilter::default(),
    )
    .unwrap();
    assert_eq!(
        before_append.contributions,
        [derived.clone(), whole.to_string()]
    );
    assert!(!before_append.full_contribution_window());
    drop(before_append);
    assert_eq!(
        select(&pages).unwrap().contributions,
        [
            derived.clone(),
            whole.to_string(),
            "review-contribution-new.parquet".to_string()
        ]
    );
    fragments[0].file = "review-contribution-replaced.parquet".into();
    let mut changed = pages.clone();
    *changed.last_mut().unwrap() = page(&fragments)?;
    assert!(select(&changed).is_none());
    let data = root.join("segments").join(derived);
    fs::write(&data, b"partial")?;
    assert!(select(&pages).is_none());
    #[cfg(unix)]
    {
        let canonical = root.join("segments").join(&header.partitions[0].file);
        let original = fs::read(&canonical)?;
        fs::remove_file(&data)?;
        std::os::unix::fs::symlink(&canonical, &data)?;
        assert!(select(&pages).is_none());
        assert!(!maintain(&root)?);
        assert_eq!(fs::read(&canonical)?, original);
        assert!(fs::symlink_metadata(data)?.is_symlink());
    }
    Ok(())
}
