//! Exercise the real model-facing output and nested calls against a published usage report.

use super::code_mode::custom_tool_output_last_non_empty_text;
use super::code_mode::extract_running_cell_id;
use super::code_mode::function_tool_output_items;
use anyhow::Context;
use anyhow::Result;
use codex_core::config::Config;
use codex_features::Feature;
use codex_protocol::openai_models::ToolMode;
use codex_protocol::openai_models::TruncationPolicyConfig;
use codex_usage::GlobalReviewPublication;
use codex_usage::GlobalReviewPublisher;
use codex_usage::GlobalReviewReader;
use codex_usage::JournalPayload;
use codex_usage::JournalReadLimits;
use codex_usage::USAGE_DIRECTORY_NAME;
use codex_usage::UsageCostProvenance;
use codex_usage::UsageJournal;
use codex_usage::UsagePublisher;
use codex_usage::UsageRecord;
use core_test_support::responses::ev_assistant_message;
use core_test_support::responses::ev_completed;
use core_test_support::responses::ev_custom_tool_call;
use core_test_support::responses::ev_function_call;
use core_test_support::responses::ev_response_created;
use core_test_support::responses::mount_function_call_agent_response;
use core_test_support::responses::mount_sse_sequence;
use core_test_support::responses::sse;
use core_test_support::responses::start_mock_server;
use core_test_support::skip_if_no_network;
use core_test_support::test_codex::test_codex;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::fs::File;
use std::fs::TryLockError;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

fn publish_large_review(config: &mut Config) {
    let root = config.codex_home.as_path().join(USAGE_DIRECTORY_NAME);
    // Synthetic card identities and example charges isolate transport from
    // pricing. Even this review without outcome rows needs multiple pages.
    let at = chrono::Utc::now().timestamp_millis();
    let records = (0..64)
        .map(|index| {
            let mut row = UsageRecord::new_millis(
                format!("priced-{index}"),
                at,
                /*input_tokens*/ 11,
                /*output_tokens*/ 3,
            )
            .with_activity(format!("activity-{index}-工"), "implementation");
            row.event = Some("token_observation".into());
            row.provider_total_tokens = Some(14);
            row.cached_input_tokens = 4;
            row.cache_write_input_tokens = Some(2);
            row.reasoning_output_tokens = 1;
            row.cost_provenance = Some(UsageCostProvenance {
                model: Some(format!(
                    "metered-service-model-{index}-{}",
                    "x".repeat(/*n*/ 80)
                )),
                provider: Some("example".into()),
                service_tier: Some("standard".into()),
                context_class: Some("short".into()),
                rate_card: Some(format!("published-card-{index}")),
                rate_card_version: Some("2026-03-01".into()),
                pricing_basis: Some("api_equivalent".into()),
                estimated_api_equivalent_cost_micros: Some(7),
                input_cost_micros: Some(2),
                cached_input_cost_micros: Some(1),
                cache_write_cost_micros: Some(1),
                output_cost_micros: Some(3),
                reasoning_cost_micros: Some(1),
                ..Default::default()
            });
            JournalPayload::Record(row)
        })
        .collect();
    UsageJournal::new(root.join("events.jsonl"))
        .append_batch(records)
        .expect("record observations");
    UsagePublisher::open_at(&root)
        .expect("canonical publisher")
        .publish_batch(JournalReadLimits {
            max_entries: 64,
            max_bytes: 1024 * 1024,
        })
        .expect("publish observations");
    let mut publisher = GlobalReviewPublisher::open_at(&root)
        .expect("global publisher")
        .expect("unpublished observations");
    assert_eq!(
        publisher.publish().expect("publish report"),
        GlobalReviewPublication::Published
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_usage_review_pages_large_cost_breakdowns_through_model_turns() -> Result<()> {
    skip_if_no_network!(Ok(()));
    let server = start_mock_server().await;
    let test = test_codex()
        .with_model_info_override("global-usage-pages", |model| {
            model.use_responses_lite = false;
            model.tool_mode = Some(ToolMode::Direct);
            model.experimental_supported_tools.clear();
            model.truncation_policy = TruncationPolicyConfig::tokens(/*limit*/ 5_000);
        })
        .with_config(publish_large_review)
        .build_with_auto_env(&server)
        .await?;
    let root = test.home.path().join(USAGE_DIRECTORY_NAME);
    let published = GlobalReviewReader::open_at(&root)?.expect("seeded report");
    let expected = &published.report()["cost"]["provenance"];
    assert_eq!(expected.as_array().expect("provenance rows").len(), 64);
    for (field, micros) in [
        ("inputCostMicros", 2),
        ("cachedInputCostMicros", 1),
        ("cacheWriteCostMicros", 1),
        ("outputCostMicros", 3),
        ("reasoningCostMicros", 1),
        ("estimatedApiEquivalentCostMicros", 7),
    ] {
        assert_eq!(expected[0][field], micros);
    }
    let expected_activities = &published.report()["tokensByActivity"];
    assert_eq!(
        expected_activities.as_array().expect("activities").len(),
        64
    );
    let mut args = json!({"action":"performance_review","scope":"all","outcome_limit":1});
    let mut received = Vec::new();
    let mut activities = Vec::new();
    let mut largest_page = 0;
    let mut first_watermark = None;
    let mut cursors = std::collections::BTreeSet::new();
    loop {
        let index = cursors.len();
        let call = format!("usage-page-{index}");
        let mock = mount_sse_sequence(
            &server,
            vec![
                sse(vec![
                    ev_response_created(&format!("report-{index}")),
                    ev_function_call(&call, "usage_stats", &args.to_string()),
                    json!({"type":"response.completed","response":{"id":format!("report-{index}")}}),
                ]),
                sse(vec![
                    ev_response_created(&format!("received-{index}")),
                    ev_assistant_message(&format!("page-{index}"), "Page received."),
                    json!({"type":"response.completed","response":{"id":format!("received-{index}")}}),
                ]),
            ],
        )
        .await;
        test.submit_turn("Read the next page of the global usage review.")
            .await?;
        let output = mock.requests()[1]
            .function_call_output_text(&call)
            .expect("tool response");
        largest_page = largest_page.max(output.len());
        assert!(
            output.len() <= 20_000,
            "caller selected a smaller token budget"
        );
        let page: Value = serde_json::from_str(&output).context("complete model-facing JSON")?;
        let watermark = page["journalWatermark"].as_u64().expect("included prefix");
        assert_eq!(*first_watermark.get_or_insert(watermark), watermark);
        let sections = page["reportSections"].as_array().expect("report details");
        for section in sections {
            let rows = match section["path"].as_str() {
                Some("/cost/provenance") => &mut received,
                Some("/tokensByActivity") => &mut activities,
                _ => continue,
            };
            assert_eq!(section["offset"], rows.len());
            rows.extend(
                section["items"]
                    .as_array()
                    .expect("section items")
                    .iter()
                    .cloned(),
            );
        }
        let cursor = &page["outcomes"]["nextCursor"];
        if cursor.is_null() {
            assert!(index > 0);
            assert!(
                largest_page > 16 * 1024,
                "a complete page can exceed the old ceiling"
            );
            assert_eq!(Value::Array(received), *expected);
            assert_eq!(Value::Array(activities), *expected_activities);
            test.codex.shutdown_and_wait().await?;
            return Ok(());
        }
        assert!(cursors.insert(cursor.as_str().context("next page")?.to_owned()));
        args["outcome_cursor"] = cursor.clone();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_review_cursor_advances_while_another_tool_waits() -> Result<()> {
    skip_if_no_network!(Ok(()));
    let server = start_mock_server().await;
    let test = test_codex()
        .with_model("test-gpt-5.1-codex")
        .with_code_mode_host_program(codex_utils_cargo_bin::cargo_bin("codex-code-mode-host")?)
        .with_config(|config| {
            config.features.enable(Feature::CodeMode).unwrap();
            publish_large_review(config);
        })
        .build_with_auto_env(&server)
        .await?;

    // A terminal wait can outlive a cursor. The barrier cannot be released
    // until the second page arrives, so no wall-clock threshold is needed.
    let code = r#"
const args = {action: "performance_review", scope: "all", outcome_limit: 1};
const first = await tools.usage_stats(args);
if (!first.outcomes) throw new Error(JSON.stringify(first).slice(0, 256));
const cursor = first.outcomes.nextCursor;
if (!cursor) throw new Error("expected a continuation");
const sync = {barrier: {id: "usage-review-read", participants: 2, timeout_ms: 5000}};
const waiting = tools.test_sync_tool(sync);
await tools.test_sync_tool({});
const second = await tools.usage_stats({...args, outcome_cursor: cursor});
if (!second.outcomes) throw new Error(JSON.stringify(second).slice(0, 256));
const released = await tools.test_sync_tool(sync);
const cursors = new Set([cursor]);
const counts = {"/tokensByActivity": 0, "/cost/provenance": 0};
function observe(page) {
    if (page.sourceSnapshotId !== first.sourceSnapshotId) throw new Error("snapshot changed");
    for (const section of page.reportSections) {
        if (!(section.path in counts)) continue;
        if (counts[section.path] !== section.offset) throw new Error("out-of-order section");
        counts[section.path] += section.items.length;
    }
}
observe(first);
observe(second);
let next = second.outcomes.nextCursor;
while (next !== null) {
    if (cursors.has(next)) throw new Error("repeated cursor");
    cursors.add(next);
    const page = await tools.usage_stats({...args, outcome_cursor: next});
    observe(page);
    next = page.outcomes.nextCursor;
}
text(JSON.stringify([await waiting, released, second.reportSections.length > 0, counts]));
"#;
    let mock = mount_sse_sequence(
        &server,
        vec![
            sse(vec![
                ev_response_created("review-start"),
                ev_custom_tool_call("read-pages", "exec", code),
                ev_completed("review-start"),
            ]),
            sse(vec![
                ev_response_created("review-result"),
                ev_assistant_message("result-message", "Read both pages."),
                ev_completed("review-result"),
            ]),
        ],
    )
    .await;
    test.submit_turn("Read a usage review while another call is waiting.")
        .await?;
    let result = custom_tool_output_last_non_empty_text(&mock.requests()[1], "read-pages")
        .context("nested usage review")?;
    assert_eq!(
        serde_json::from_str::<Value>(&result)
            .with_context(|| format!("unexpected nested tool response {result:.512}"))?,
        json!(["ok", "ok", true, {"/tokensByActivity": 64, "/cost/provenance": 64}])
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminating_usage_stats_cell_releases_its_blocked_reader() -> Result<()> {
    skip_if_no_network!(Ok(()));
    let server = start_mock_server().await;
    let home = Arc::new(TempDir::new()?);
    let root = home.path().join(USAGE_DIRECTORY_NAME);
    UsageJournal::new(root.join("events.jsonl")).append_record(UsageRecord::new_millis(
        "seed", /*observed_at_ms*/ 1_000, /*input_tokens*/ 3, /*output_tokens*/ 1,
    ))?;
    let manifest = UsagePublisher::open_at(&root)?.publish_batch(JournalReadLimits {
        max_entries: 1,
        max_bytes: 1024 * 1024,
    })?;
    let slot = manifest.review_projection_file.context("published slot")?;
    let name = slot.strip_suffix(".json").context("slot file")?;
    let lock = |name: &str| {
        File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(name))
    };
    // Keep the fixture generation fixed and block the foreground worker at
    // its second lock. Capture and the second model turn remain independent.
    // Drop the locks before shutting down the publisher, including on unwind.
    let test;
    let publisher = lock(".snapshot.lock")?;
    publisher.try_lock()?;
    let projection = lock(&format!(".{name}.pin"))?;
    projection.try_lock()?;
    let readers = lock(".readers.lock")?;
    test = test_codex()
        .with_home(home)
        .with_model("test-gpt-5.1-codex")
        .with_code_mode_host_program(codex_utils_cargo_bin::cargo_bin("codex-code-mode-host")?)
        .with_config(|config| config.features.enable(Feature::CodeMode).unwrap())
        .build_with_auto_env(&server)
        .await?;
    let pinned = || match readers.try_lock() {
        Ok(()) => readers.unlock().map(|()| false),
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(error)) => Err(error),
    };
    assert!(!pinned()?);
    let code = r#"// @exec: {"yield_time_ms": 100}
const details = ["threads","processes","agents","activity_spans","classifications"];
await Promise.all(details.map(detail => tools.usage_stats({
    action: "details", scope: "all", detail, limit: 50
})));
"#;
    let start = mount_sse_sequence(
        &server,
        vec![
            sse(vec![
                ev_response_created("start"),
                ev_custom_tool_call("read-history", "exec", code),
                ev_completed("start"),
            ]),
            sse(vec![
                ev_response_created("running"),
                ev_assistant_message("started", "Reading usage."),
                ev_completed("running"),
            ]),
        ],
    )
    .await;
    test.submit_turn("Read five usage pages.").await?;
    let header = custom_tool_output_last_non_empty_text(&start.requests()[1], "read-history")
        .context("running cell")?;
    let cell_id = extract_running_cell_id(&header);
    // The first worker must own the snapshot before we terminate the cell.
    let timeout = Duration::from_secs(10);
    tokio::time::timeout(timeout, async {
        while !pinned().expect("check initial reader pin") {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("worker did not pin the snapshot")?;
    let stop = mount_function_call_agent_response(
        &server,
        "stop-cell",
        &json!({"cell_id": cell_id, "terminate": true}).to_string(),
        "wait",
    )
    .await;
    test.submit_turn("Terminate the running cell.").await?;
    let result = function_tool_output_items(&stop.completion.single_request(), "stop-cell");
    assert!(
        result[0]["text"]
            .as_str()
            .is_some_and(|s| s.starts_with("Script terminated"))
    );
    // A detached worker would wait forever for the slot we're still holding.
    tokio::time::timeout(timeout, async {
        while pinned().expect("check released reader pin") {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("terminated script kept its snapshot pinned")?;
    projection.unlock()?;
    publisher.unlock()?;
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_history_usage_stats_reads_parallel_details_and_repository_pages() -> Result<()> {
    skip_if_no_network!(Ok(()));
    let server = start_mock_server().await;
    let test = test_codex()
        .with_model("test-gpt-5.1-codex")
        .with_code_mode_host_program(codex_utils_cargo_bin::cargo_bin("codex-code-mode-host")?)
        .with_config(|config| {
            config.features.enable(Feature::CodeMode).unwrap();
            let root = config.codex_home.as_path().join(USAGE_DIRECTORY_NAME);
            let observations = [
                "thread_started",
                "process_started",
                "agent_started",
                "activity_span_started",
                "activity_changed",
                "thread_stopped",
                "agent_stopped",
                "activity_span_finished",
            ]
            .into_iter()
            .enumerate()
            .map(|(i, event)| {
                let mut row = UsageRecord::new_millis(
                    format!("fact-{i}"),
                    1000 + i as i64,
                    /*input_tokens*/ 3,
                    /*output_tokens*/ 1,
                )
                .with_repository(if i < 6 { "000-a" } else { "000-b" })
                .with_thread("fixture-thread");
                row.event = Some(event.into());
                row.agent_id = Some("fixture-agent".into());
                row.process_id = Some("fixture-process".into());
                if event.starts_with("activity_span_") {
                    row.operation_id = Some("fixture-span".into());
                    row.heartbeat_count = Some(i as u64);
                }
                JournalPayload::Record(row)
            })
            .collect();
            UsageJournal::new(root.join("events.jsonl"))
                .append_batch(observations)
                .unwrap();
            UsagePublisher::open_at(&root)
                .unwrap()
                .publish_batch(JournalReadLimits {
                    max_entries: 8,
                    max_bytes: 1024 * 1024,
                })
                .unwrap();
        })
        .build_with_auto_env(&server)
        .await?;
    // Exercise the same concurrent all-history calls as the affected client.
    let code = r#"
const details = ["threads","processes","agents","activity_spans","classifications"];
const pages = await Promise.all(details.map(detail => tools.usage_stats({
    action: "details", scope: "all", detail, limit: 50
})));
const opts = {action:"repositories", scope:"all", limit:1};
const first = await tools.usage_stats(opts);
const next = await tools.usage_stats({...opts, cursor_id:first.nextCursor.id,
    cursor_sort_value:first.nextCursor.sortValue});
text(JSON.stringify([pages.map(p => p.data[0].id), pages[2].data[0].event,
    pages[3].data[0].heartbeatCount, first.data[0].repositoryId,
    first.data[0].inputTokens, next.data[0].repositoryId, next.data[0].outputTokens]));
"#;
    let mock = mount_sse_sequence(
        &server,
        vec![
            sse(vec![
                ev_response_created("details-start"),
                ev_custom_tool_call("read-history", "exec", code),
                ev_completed("details-start"),
            ]),
            sse(vec![
                ev_response_created("details-result"),
                ev_assistant_message("result-message", "Read the usage pages."),
                ev_completed("details-result"),
            ]),
        ],
    )
    .await;
    test.submit_turn("Inspect the usage history and list the first two repositories.")
        .await?;
    let result = custom_tool_output_last_non_empty_text(&mock.requests()[1], "read-history")
        .context("usage detail response")?;
    assert_eq!(
        serde_json::from_str::<Value>(&result)
            .with_context(|| format!("unexpected detail response {result:.512}"))?,
        json!([
            [
                "fact-0",
                "fixture-process",
                "fixture-agent",
                "fixture-span",
                "fact-4"
            ],
            "agent_stopped",
            7,
            "000-a",
            18,
            "000-b",
            2
        ])
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}
