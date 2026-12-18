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
        "Index ready operations={} contributions={} measurements={} timelines={} blocks={} admittedIds={} remaining={}",
        entries(&runs["operations"]),
        entries(&runs["contributions"]),
        runs["measurements"]
            .as_object()
            .map_or(0, serde_json::Map::len),
        runs["timelines"]
            .as_object()
            .map_or(0, serde_json::Map::len),
        runs["blocks"].as_object().map_or(0, serde_json::Map::len),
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
    for (id, totals) in chats {
        let filter = UsageFilter {
            thread_id: Some(id.clone()),
            ..UsageFilter::default()
        };
        let count = manifest.review_counts[&format!("thread:{id}")].operations;
        let mut previous = None;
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
