use std::fs;
use std::time::Instant;

use pretty_assertions::assert_eq;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::review_accelerator::LivePrefixes;
use crate::review_worker::TIME_LIMIT;

// Exercise the real read-ahead policy in a separate process. Only the OS
// page cache survives. No reader, report or proof cache is shared.
#[test]
#[ignore = "requires an explicit private home in a dedicated nextest process"]
fn private_startup_hints() -> Result<()> {
    let tree = std::env::var("CODEX_USAGE_REPLAY_TREE").expect("candidate source");
    assert_eq!(option_env!("CODEX_USAGE_REPLAY_TREE"), Some(tree.as_str()));
    super::limits::enforce()?;
    let home =
        std::path::PathBuf::from(std::env::var_os("CODEX_USAGE_READ_HOME").expect("private home"))
            .canonicalize()?;
    let _source = crate::storage_file::read_only_replay(&home)?;
    let start = Instant::now();
    let reader = UsageReader::open_for_review(&home)?;
    crate::review_accelerator::prefetch_existing(&reader.root, &reader.manifest().thread_totals);
    eprintln!("Startup hints completed in {:?}", start.elapsed());
    Ok(())
}

// Exercise the installed journal on its actual volume before activation.
// The replay below covers recovery and exact results on a frozen copy.
#[test]
#[ignore = "requires an explicit private home and chat in a dedicated nextest process"]
fn private_live_chat_read() -> Result<()> {
    let tree = std::env::var("CODEX_USAGE_REPLAY_TREE").expect("candidate source");
    assert_eq!(option_env!("CODEX_USAGE_REPLAY_TREE"), Some(tree.as_str()));
    super::limits::enforce()?;
    let home =
        std::path::PathBuf::from(std::env::var_os("CODEX_USAGE_READ_HOME").expect("private home"))
            .canonicalize()?;
    let _source = crate::storage_file::read_only_replay(&home)?;
    let current = std::env::var("CODEX_THREAD_ID").expect("current chat");
    let prefixes = if std::env::var("CODEX_USAGE_CANDIDATE_PREFIXES").as_deref() == Ok("1") {
        let start = Instant::now();
        let candidate = LivePrefixes::prepare(&home)?;
        eprintln!("Live candidate prefixes prepared in {:?}", start.elapsed());
        Some(candidate)
    } else {
        None
    };
    let mut slowest = std::time::Duration::ZERO;
    let mut reads = 0;
    for iteration in 0..3 {
        let start = Instant::now();
        let reader = UsageReader::open_for_review(&home)?;
        if let Some(candidate) = &prefixes {
            candidate.install(&reader)?;
        }
        let opened = start.elapsed();
        let end = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let range = TimeRange::from_millis(/*start_ms*/ 0, end.try_into().unwrap())?;
        let manifest = reader.manifest();
        let mut chats: Vec<_> = manifest.thread_totals.iter().collect();
        chats.sort_by_key(|(_, totals)| std::cmp::Reverse(totals.records));
        let sixth = chats.get(5).copied();
        chats.truncate(5);
        assert_eq!(chats.len(), 5);
        let chat = manifest
            .thread_totals
            .get_key_value(&current)
            .expect("current chat history");
        if !chats.contains(&chat) {
            chats.push(chat);
        } else if prefixes.is_some() {
            chats.push(sixth.expect("six distinct benchmark chats"));
        }
        eprintln!(
            "Live candidate={tree} iteration={iteration} open={opened:?} pending={}",
            reader.pending_entries()
        );
        for (index, (id, totals)) in chats.into_iter().enumerate() {
            let filter = UsageFilter {
                thread_id: Some(id.clone()),
                ..UsageFilter::default()
            };
            let start = Instant::now();
            let view = reader.prepare_window(range, &filter)?;
            let summary = view.summary()?;
            let review = view.performance_review()?;
            let elapsed = start.elapsed()
                + if index == 0 {
                    opened
                } else {
                    std::time::Duration::ZERO
                };
            eprintln!(
                "Read rank={} records={} elapsed={elapsed:?} operations={}",
                index + 1,
                totals.records,
                review["counts"]["operations"]
            );
            slowest = slowest.max(elapsed);
            reads += 1;
            assert!(elapsed < TIME_LIMIT);
            assert!(review["counts"]["operations"].as_u64().unwrap() > 0);
            assert_eq!(
                summary["counts"]["operations"],
                review["counts"]["operations"]
            );
            assert_eq!(review["outcomes"]["timing"], review["timing"]);
            assert_eq!(review["outcomes"]["cost"], review["cost"]);
            if manifest.watermark == reader.journal_watermark()
                && manifest.watermark_at_ms.saturating_add(1_000) <= range.end_ms()
            {
                assert_eq!(summary["records"], totals.records);
                assert_eq!(summary["inputTokens"], totals.input_tokens);
                assert_eq!(summary["outputTokens"], totals.output_tokens);
            }
        }
    }
    if let Some(candidate) = prefixes {
        let verified = candidate.verified();
        eprintln!("Live reads={reads} verified candidate payloads={verified}");
        assert_eq!(reads, 18);
        assert!(verified > 0, "candidate payloads were never read");
    }
    let status = fs::read_to_string("/proc/self/status")?;
    let peak = status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .unwrap();
    eprintln!("Live slowest={slowest:?} {peak}");
    assert!(slowest < std::time::Duration::from_secs(1));
    Ok(())
}

// Exercise lineage resolution and the combined review in a fresh, memory-limited
// process. A root-only benchmark would miss the fallback for explicit sets.
#[test]
#[ignore = "requires the private usage volume and a root with descendants"]
fn private_live_chat_tree_read() -> Result<()> {
    let tree = std::env::var("CODEX_USAGE_REPLAY_TREE").expect("candidate source");
    assert_eq!(option_env!("CODEX_USAGE_REPLAY_TREE"), Some(tree.as_str()));
    super::limits::enforce()?;
    let home =
        std::path::PathBuf::from(std::env::var_os("CODEX_USAGE_READ_HOME").expect("private home"))
            .canonicalize()?;
    let _source = crate::storage_file::read_only_replay(&home)?;
    let current = std::env::var("CODEX_THREAD_ID").expect("current chat");
    let mut slowest = std::time::Duration::ZERO;
    for iteration in 0..3 {
        let start = Instant::now();
        let reader = UsageReader::open_for_single_review(&home)?;
        let end = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let now: i64 = end.try_into().unwrap();
        let day = 86_400_000;
        let hour = 3_600_000;
        let (start_ms, end_ms) = if std::env::var_os("CODEX_USAGE_REPLAY_LAST_DAY").is_some() {
            // Daily reviews can run to the present, end at the last full hour,
            // or revisit a completed period with arbitrary endpoints.
            let finish = match iteration {
                0 => now,
                1 => now - now.rem_euclid(hour),
                _ => now - day,
            };
            (finish - day, finish)
        } else {
            (0, now)
        };
        let range = TimeRange::from_millis(start_ms, end_ms)?;
        let ids = reader.thread_scope(&current, crate::ThreadLineageScope::Descendants)?;
        let threads = ids.len();
        assert!(threads > 1 && ids.contains(&current));
        let filter = UsageFilter::default().for_threads(ids);
        let scope = start.elapsed();
        let review = reader.performance_review(range, &filter)?;
        let elapsed = start.elapsed();
        slowest = slowest.max(elapsed);
        let operations = review["counts"]["operations"].as_u64().unwrap();
        eprintln!(
            "Tree iteration={iteration} threads={threads} scope={scope:?} elapsed={elapsed:?} operations={operations}"
        );
        assert!(elapsed < TIME_LIMIT);
        if start_ms != 0 && start_ms.rem_euclid(hour) == 0 {
            let hours = review["providerTokenHours"]
                .as_array()
                .expect("sparse hours");
            let tokens: u64 = hours
                .iter()
                .map(|row| row["measuredTokens"].as_u64().unwrap())
                .sum();
            assert_eq!(
                review["outcomes"]["totals"]["providerTotalTokens"]["measured"],
                tokens
            );
        }
        assert!(operations > 0);
        assert_eq!(review["outcomes"]["timing"], review["timing"]);
        assert_eq!(review["outcomes"]["cost"], review["cost"]);
        assert_eq!(review["outcomes"]["totals"]["operations"], operations);
    }
    let status = fs::read_to_string("/proc/self/status")?;
    let peak = status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .unwrap();
    eprintln!("Tree slowest={slowest:?} {peak}");
    assert!(slowest < std::time::Duration::from_secs(1));
    Ok(())
}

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
    let start = Instant::now();
    let prefixes = crate::review_accelerator::build_existing_chat_prefixes(&root)?;
    eprintln!("Verified chat prefixes={prefixes} in {:?}", start.elapsed());
    assert!(prefixes >= 5, "large-chat reductions missing");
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
        runs["proof"]["rows"].as_u64().unwrap_or_default(),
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
