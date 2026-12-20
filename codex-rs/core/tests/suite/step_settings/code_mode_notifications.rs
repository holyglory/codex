//! Delayed notifications retain their producing model's budget in history and rollouts.

use super::*;
use core_test_support::responses::ev_assistant_message;
use core_test_support::responses::strip_metadata_from_json;
use pretty_assertions::assert_eq;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CellOrigin {
    InContext,
    Compacted,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn yielded_notifications_keep_originating_budgets_after_model_switch() -> Result<()> {
    check_yielded_notifications(CellOrigin::InContext).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn yielded_notification_survives_compaction_and_restart() -> Result<()> {
    check_yielded_notifications(CellOrigin::Compacted).await
}

async fn check_yielded_notifications(origin: CellOrigin) -> Result<()> {
    skip_if_no_network!(Ok(()));
    let server = start_mock_server().await;
    let test = step_settings_test()
        .with_config(move |config| {
            if origin == CellOrigin::Compacted {
                config.model_provider.name = "Local compaction test".to_string();
            }
            config
                .features
                .enable(Feature::CodeMode)
                .expect("enable Code Mode");
            for model in &mut config.model_catalog.as_mut().expect("models").models {
                model.tool_mode = Some(ToolMode::CodeModeOnly);
                model.use_responses_lite = false;
                model.experimental_supported_tools = vec!["test_sync_tool".to_string()];
                model.truncation_policy =
                    TruncationPolicyConfig::tokens(if model.slug == MODEL_B { 400 } else { 100 });
            }
        })
        .build_with_auto_env(&server)
        .await?;
    let barrier = r#"await tools.test_sync_tool({barrier: {
        id: "notification-origin", participants: 2, timeout_ms: 60000
    }});"#;
    let a_text = "A_NOTIFICATION diagnostic line\n".repeat(500);
    let b_text = "B_NOTIFICATION diagnostic line\n".repeat(500);
    let initial = mount_sse_sequence(
        &server,
        vec![
            sse(vec![
                ev_response_created("resp-a"),
                ev_custom_tool_call(
                    "call-a",
                    "exec",
                    &format!(
                        "// @exec: {{\"yield_time_ms\": 1}}\n{barrier}\nnotify({});",
                        serde_json::to_string(&a_text)?,
                    ),
                ),
                ev_completed("resp-a"),
            ]),
            sse_completed("resp-a-done"),
        ],
    )
    .await;
    test.submit_text_turn("start A and leave its cell running")
        .await?;
    let initial_requests = initial.requests();
    assert_eq!(
        initial_requests
            .iter()
            .map(|request| request.body_json()["model"].clone())
            .collect::<Vec<_>>(),
        [json!(MODEL_A), json!(MODEL_A)],
    );
    let (a_output, _) = initial_requests[1]
        .custom_tool_call_output_content_and_success("call-a")
        .expect("A's output");
    let a_output = a_output.expect("yielded output");
    let cell_id = a_output
        .strip_prefix("Script running with cell ID ")
        .and_then(|rest| rest.lines().next())
        .expect("A's running cell id");
    if origin == CellOrigin::Compacted {
        let compact = mount_sse_once(
            &server,
            sse(vec![
                ev_assistant_message("summary", "A is still running."),
                ev_completed("compact"),
            ]),
        )
        .await;
        test.codex.submit(Op::Compact).await?;
        wait_for_event(&test.codex, |event| {
            matches!(event, EventMsg::TurnComplete(_))
        })
        .await;
        assert!(compact.single_request().body_contains_text("call-a"));
    }
    let responses = mount_sse_sequence(
        &server,
        vec![
            sse(vec![
                ev_response_created("resp-b"),
                ev_custom_tool_call(
                    "call-b",
                    "exec",
                    &format!(
                        "// @exec: {{\"yield_time_ms\": 60000}}\n{barrier}\nnotify({});",
                        serde_json::to_string(&b_text)?,
                    ),
                ),
                ev_completed("resp-b"),
            ]),
            sse(vec![
                ev_response_created("resp-wait-a"),
                ev_function_call(
                    "call-wait-a",
                    "wait",
                    &json!({
                        "cell_id": cell_id, "yield_time_ms": 60000,
                    })
                    .to_string(),
                ),
                ev_completed("resp-wait-a"),
            ]),
            sse_completed("resp-b-done"),
        ],
    )
    .await;
    // B's cell releases the barrier, so A cannot notify while A is still active.
    test.codex
        .start_or_steer_turn(
            TurnInputRequest::user_input(vec![UserInput::Text {
                text: "run B and release A".to_string(),
                text_elements: Vec::new(),
            }])
            .with_thread_settings(ThreadSettingsOverrides {
                model: Some(MODEL_B.to_string()),
                ..Default::default()
            }),
        )
        .await?;
    let mut raw_notifications = Vec::new();
    wait_for_event(&test.codex, |event| {
        if let EventMsg::RawResponseItem(event) = event {
            let item = serde_json::to_value(&event.item).expect("raw item");
            if is_notification(&item) {
                raw_notifications.push(item);
            }
        }
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    let requests = responses.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.body_json()["model"].clone())
            .collect::<Vec<_>>(),
        [json!(MODEL_B), json!(MODEL_B), json!(MODEL_B)],
    );
    assert_eq!(raw_notifications.len(), 2, "both cells must notify");
    let mut expected = Vec::new();
    let mut expected_saved = Vec::new();
    for raw in &raw_notifications {
        let (text, budget) = match raw["call_id"].as_str().expect("call id") {
            "call-a" => (&a_text, 120),
            "call-b" => (&b_text, 480),
            other => panic!("unexpected notification call: {other}"),
        };
        assert_eq!(raw["name"], "exec");
        assert_eq!(
            raw["output"], *text,
            "raw events retain full notification text"
        );
        let mut bounded = raw.clone();
        bounded["output"] = json!(truncate_text(text, TruncationPolicy::Tokens(budget)));
        // The local compaction provider strips private turn metadata on the wire.
        // Raw events and the saved notification must still match in full.
        if origin == CellOrigin::Compacted {
            bounded = strip_metadata_from_json(bounded);
        }
        expected.push(bounded);
        expected_saved.push((raw.clone(), Some(budget)));
    }
    let notifications = |request: &ResponsesRequest| {
        if origin == CellOrigin::Compacted {
            assert!(
                !request
                    .input()
                    .iter()
                    .any(|item| item["call_id"] == "call-a")
            );
            for role in ["user", "developer"] {
                assert!(
                    !request
                        .message_input_texts(role)
                        .iter()
                        .any(|text| text.contains("A_NOTIFICATION"))
                );
            }
        }
        request
            .input()
            .into_iter()
            .filter(|item| {
                is_notification(item)
                    || (item["type"] == "function_call_output" && item["name"] == "exec")
            })
            .collect::<Vec<_>>()
    };
    let live = notifications(&requests[2]);
    if origin == CellOrigin::Compacted {
        let notice = live
            .iter()
            .find(|item| item["type"] == "function_call_output")
            .expect("standalone A");
        let id = notice["id"].as_str().expect("projected output id");
        assert!(id.starts_with("fco_"));
        let a = expected
            .iter_mut()
            .find(|item| item["call_id"] == "call-a")
            .expect("A notification");
        a.as_object_mut()
            .expect("notification object")
            .remove("call_id");
        a["type"] = json!("function_call_output");
        a["id"] = json!(id);
        let output = a["output"].as_str().expect("bounded notification text");
        a["output"] = json!(format!(
            "Delayed exec notify() from call \"call-a\"\n{output}"
        ));
    }
    assert_eq!(live, expected);
    assert_eq!(
        raw_notifications
            .iter()
            .map(|item| item["call_id"].as_str().expect("raw notification call ID"))
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from(["call-a", "call-b"])
    );

    test.codex.shutdown_and_wait().await?;
    let rollout_path = test.codex.rollout_path().expect("rollout path");
    let history = codex_rollout::RolloutRecorder::get_rollout_history(&rollout_path).await?;
    let saved = history
        .get_rollout_items()
        .iter()
        .filter_map(|item| {
            let RolloutItem::ResponseItem(envelope) = item else {
                return None;
            };
            let item = serde_json::to_value(&envelope.item).expect("saved item");
            is_notification(&item).then(|| {
                (
                    item,
                    envelope
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.history_truncation_token_limit),
                )
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(saved, expected_saved);

    if origin == CellOrigin::Compacted {
        let resumed = test
            .thread_manager
            .resume_legacy_thread_from_rollout(
                test.config.clone(),
                rollout_path,
                codex_core::test_support::auth_manager_from_auth(CodexAuth::from_api_key("dummy")),
                /*parent_trace*/ None,
                ClientMcpExtensions::default(),
            )
            .await?
            .thread;
        let replay = mount_sse_once(&server, sse_completed("resp-replay")).await;
        resumed
            .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
                text: "review both notifications".to_string(),
                text_elements: Vec::new(),
            }]))
            .await?;
        wait_for_event(&resumed, |event| matches!(event, EventMsg::TurnComplete(_))).await;
        assert_eq!(notifications(&replay.single_request()), live);
        resumed.shutdown_and_wait().await?;
    }
    Ok(())
}

fn is_notification(item: &Value) -> bool {
    item["type"] == "custom_tool_call_output"
        && item["output"].as_str().is_some_and(|text| {
            text.starts_with("A_NOTIFICATION") || text.starts_with("B_NOTIFICATION")
        })
}
