use std::fs;
use std::time::Instant;

use pretty_assertions::assert_eq;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::review_worker::TIME_LIMIT;

#[test]
#[ignore = "requires a private replay in a dedicated nextest process"]
fn private_replay_large_chat_reviews() -> Result<()> {
    let root = crate::projection_storage::tests::private_replay_root();
    super::limits::enforce()?;
    let mut passes = 0;
    loop {
        let start = Instant::now();
        let more = crate::review_accelerator::maintain(&root)?;
        passes += 1;
        eprintln!("Index pass={passes} time={:?} more={more}", start.elapsed());
        assert!(start.elapsed() < TIME_LIMIT);
        if !more {
            break;
        }
        assert!(passes < 100);
    }
    let index: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("clustered-review.json"))?)?;
    let runs = &index[1];
    let entries = |rows: &serde_json::Value| rows.as_array().map_or(0, Vec::len);
    eprintln!(
        "Index ready operations={} contributions={} measurements={} admittedIds={} remaining={}",
        entries(&runs["operations"]),
        entries(&runs["contributions"]),
        runs["measurements"]
            .as_object()
            .map_or(0, serde_json::Map::len),
        runs["proof"]["filter"]["rows"].as_u64().unwrap_or_default(),
        entries(&runs["prefix"]["tail"])
    );
    let source = UsageReader::open_review_at(root.clone())?;
    let manifest = source.manifest();
    assert_eq!(manifest.watermark, source.journal_watermark());
    let mut chats: Vec<_> = manifest.thread_totals.iter().collect();
    chats.sort_by_key(|(_, totals)| std::cmp::Reverse(totals.records));
    chats.truncate(5);
    assert_eq!(chats.len(), 5);
    if let Ok(id) = std::env::var("CODEX_THREAD_ID")
        && let Some(chat) = manifest.thread_totals.get_key_value(&id)
        && !chats.contains(&chat)
    {
        chats.push(chat);
    }
    for (rank, (id, totals)) in chats.into_iter().enumerate() {
        let filter = UsageFilter {
            thread_id: Some(id.clone()),
            ..UsageFilter::default()
        };
        let count = manifest.review_counts[&format!("thread:{id}")].operations;
        let mut previous = None;
        if rank == 0 {
            profile_large_operations(&source, &filter)?;
        }
        for iteration in 0..2 {
            let start = Instant::now();
            let reader = UsageReader::open_review_at(root.clone())?;
            let opened = start.elapsed();
            let report = reader.performance_review(TimeRange::all(), &filter)?;
            let elapsed = start.elapsed();
            let status = fs::read_to_string("/proc/self/status")?;
            let peak = status
                .lines()
                .find(|line| line.starts_with("VmHWM:"))
                .unwrap();
            eprintln!(
                "Chat records={} operations={count} iteration={iteration} open={opened:?} total={elapsed:?} {peak}",
                totals.records
            );
            assert!(elapsed < TIME_LIMIT);
            assert_eq!(report["counts"]["operations"], count);
            for (category, expected) in [
                ("input_tokens", totals.input_tokens),
                ("cached_input_tokens", totals.cached_input_tokens),
                ("output_tokens", totals.output_tokens),
                ("reasoning_output_tokens", totals.reasoning_output_tokens),
            ] {
                let row = report["tokens"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| row["category"] == category)
                    .expect("token category");
                assert_eq!(row["measuredTokens"], expected, "{category}");
            }
            assert_eq!(report["outcomes"]["timing"], report["timing"]);
            assert_eq!(report["outcomes"]["cost"], report["cost"]);
            if let Some(first) = previous.as_ref() {
                assert!(&report == first, "reopened report differs");
            }
            previous = Some(report);
        }
        let start = Instant::now();
        let reader = UsageReader::open_review_at(root.clone())?;
        // The publication timestamp is rounded down to seconds. The
        // historical request must also include the rest of that second.
        let end = manifest.watermark_at_ms.saturating_add(1_000);
        let range = TimeRange::from_millis(/*start_ms*/ 0, end)?;
        let view = reader.prepare_window(range, &filter)?;
        let summary = view.summary()?;
        let report = view.performance_review()?;
        assert_eq!(summary["records"], totals.records);
        assert_eq!(summary["inputTokens"], totals.input_tokens);
        assert_eq!(summary["outputTokens"], totals.output_tokens);
        for section in [
            "cost",
            "contextSize",
            "tokensByActivity",
            "costsByActivity",
            "operationsByActivity",
        ] {
            assert_eq!(
                report[section],
                previous.as_ref().unwrap()[section],
                "{section}"
            );
        }
        eprintln!("Historical summary and review in {:?}", start.elapsed());
        assert!(start.elapsed() < TIME_LIMIT);
        assert_eq!(
            summary["counts"]["operations"],
            report["counts"]["operations"]
        );
        let start = Instant::now();
        let range = TimeRange::from_millis(end - 86_400_000, end)?;
        let view = reader.prepare_window(range, &filter)?;
        let summary = view.summary()?;
        let report = view.performance_review()?;
        eprintln!("Finite summary and review in {:?}", start.elapsed());
        assert!(start.elapsed() < TIME_LIMIT);
        assert_eq!(
            summary["counts"]["operations"],
            report["counts"]["operations"]
        );
    }
    drop(source);
    let start = Instant::now();
    crate::projection_storage::tests::verify_private_global_review(&root)?;
    eprintln!(
        "Verified global publication and restart in {:?}",
        start.elapsed()
    );
    assert!(start.elapsed() < TIME_LIMIT);
    Ok(())
}

// Only report operator counters. The query text, plan details and values can
// include local thread, account and work identifiers.
fn profile_large_operations(reader: &UsageReader, filter: &UsageFilter) -> Result<()> {
    use crate::review_storage::query_error;
    let query = crate::report_query::ReportQuery::new(reader, TimeRange::all(), filter)?;
    let db = &query.connection;
    let detail = &query.operation_details[0];
    let ops = crate::report_query::PROFILE_OPERATIONS;
    let raw = format!("SELECT {ops} FROM ({detail})");
    let keys=db.query_row("SELECT count(*), count(response_id),count(work_native_project_id), count(distinct thread_id),count(distinct agent_id) FROM selected_operations",[],|row|Ok((row.get::<_,u64>(0)?,row.get::<_,u64>(1)?,row.get::<_,u64>(2)?,row.get::<_,u64>(3)?,row.get::<_,u64>(4)?))).map_err(query_error)?;
    let tokens=db.query_row("SELECT count(*),count(operation_id),count(response_id),count(work_operation_id),count(work_native_project_id) FROM report_slice.token_links",[],|row|Ok((row.get::<_,u64>(0)?,row.get::<_,u64>(1)?,row.get::<_,u64>(2)?,row.get::<_,u64>(3)?,row.get::<_,u64>(4)?))).map_err(query_error)?;
    eprintln!("Profile link counts operation={keys:?} token={tokens:?}");
    let facts = crate::report_query::shared_projection_for_profile(
        &query.activity_operations,
        "operation_id,response_id,work_native_project_id,workstream_id,work_outcome_id",
        Some(db),
        "SELECT * FROM token_operations",
    )?;
    fn summarize(v: &serde_json::Value, data: &mut Vec<String>) {
        if let Some(name) = v["operator_name"].as_str() {
            data.push(format!(
                "{}:{}:{}ms",
                name,
                v["operator_cardinality"],
                (v["operator_timing"].as_f64().unwrap_or(0.0) * 1000.0) as u64
            ));
        }
        if let Some(items) = v["children"].as_array() {
            for op in items {
                summarize(op, data);
            }
        }
    }
    for (label, sql) in [
        ("operations", format!("CREATE TEMP TABLE copies AS {raw}")),
        (
            "links",
            facts.replace(
                "CREATE TABLE report_slice.token_links",
                "CREATE TEMP TABLE linked",
            ),
        ),
        (
            "narrow",
            format!(
                "CREATE TEMP TABLE timing_only AS SELECT kind,phase,activity,started_at_ms,ended_at_ms,agent_id,thread_id,work_native_project_id,workstream_id,work_outcome_id FROM ({detail})"
            ),
        ),
        (
            "repack",
            format!("CREATE TEMP TABLE compacted AS SELECT {ops} FROM selected_operations"),
        ),
        (
            "matched",
            format!(
                "CREATE TEMP TABLE matched AS SELECT operation_id,response_id,phase,activity,classification,work_native_project_id,workstream_id,work_outcome_id FROM ({detail}) WHERE kind='model_request' OR response_id IS NOT NULL"
            ),
        ),
    ] {
        let start = Instant::now();
        let data: String = db
            .query_row(&format!("EXPLAIN (ANALYZE,FORMAT JSON) {sql}"), [], |row| {
                row.get(1)
            })
            .map_err(query_error)?;
        let plan = serde_json::from_str::<serde_json::Value>(&data)?;
        let mut ops = vec![];
        summarize(&plan, &mut ops);
        eprintln!("Profile {label} {:?} {ops:?}", start.elapsed());
    }
    Ok(())
}
