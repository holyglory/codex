//! A usage rejection must not terminate a chat that has another eligible account.

use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::write_managed_chatgpt_profiles;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnCompletedNotification;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::UserInput;
use codex_features::Feature;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::json;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::timeout;
use wiremock::Mock;
use wiremock::ResponseTemplate;
use wiremock::matchers::header;
use wiremock::matchers::method;
use wiremock::matchers::path;

const PLAN_CALL_ID: &str = "plan-before-depletion";

#[derive(Clone, Copy)]
enum LimitPhase {
    Sampling,
    PreTurn,
    PostTurnGoal,
    StreamAfterPriorTurn,
    StreamWorkspaceSpendCap,
    AddCreditsAfterTool(AddCreditsLimit),
}

#[derive(Clone, Copy)]
enum AddCreditsLimit {
    StructuredPromo,
    LegacyStreamMessage,
    ReserveFallback,
}

#[test_case::test_case(LimitPhase::Sampling; "sampling")]
#[test_case::test_case(LimitPhase::PreTurn; "required pre turn compaction")]
#[test_case::test_case(LimitPhase::PostTurnGoal; "post turn goal continuation")]
#[tokio::test]
async fn weekly_limit_continues_the_same_chat_turn_on_another_account(
    phase: LimitPhase,
) -> Result<()> {
    exercise_account_limit(phase).await
}

#[tokio::test]
async fn streamed_five_hour_limit_continues_the_same_chat_turn_on_another_account() -> Result<()> {
    exercise_account_limit(LimitPhase::StreamAfterPriorTurn).await
}

#[tokio::test]
async fn streamed_workspace_spend_limit_keeps_the_current_account() -> Result<()> {
    exercise_account_limit(LimitPhase::StreamWorkspaceSpendCap).await
}

#[test_case::test_case(AddCreditsLimit::StructuredPromo; "structured promo")]
#[test_case::test_case(AddCreditsLimit::LegacyStreamMessage; "legacy stream message")]
#[test_case::test_case(AddCreditsLimit::ReserveFallback; "reserve fallback")]
#[tokio::test]
async fn add_credits_limit_resumes_pending_turn_after_tool_call(
    limit: AddCreditsLimit,
) -> Result<()> {
    exercise_account_limit(LimitPhase::AddCreditsAfterTool(limit)).await
}

async fn exercise_account_limit(phase: LimitPhase) -> Result<()> {
    let pre_turn = matches!(phase, LimitPhase::PreTurn);
    let post_turn_goal = matches!(phase, LimitPhase::PostTurnGoal);
    let stream_after_prior_turn = matches!(phase, LimitPhase::StreamAfterPriorTurn);
    let workspace_spend_cap = matches!(phase, LimitPhase::StreamWorkspaceSpendCap);
    let add_credits_limit = match phase {
        LimitPhase::AddCreditsAfterTool(limit) => Some(limit),
        _ => None,
    };
    let reserve_fallback = matches!(add_credits_limit, Some(AddCreditsLimit::ReserveFallback));
    let seed_prior_turn = pre_turn || stream_after_prior_turn;
    let server = responses::start_mock_server().await;
    let home = TempDir::new()?;
    write_managed_chatgpt_profiles(home.path(), &[("alpha", 1001), ("beta", 1000)])?;
    MockResponsesConfig::new(&server.uri())
        .with_provider_name("OpenAI")
        .with_provider_config("requires_openai_auth = true\nsupports_websockets = false")
        .with_root_config(&format!(
            "cli_auth_credentials_store = \"file\"\nchatgpt_base_url = \"{}/backend-api\"",
            server.uri()
        ))
        .with_root_config(if pre_turn {
            "model_auto_compact_token_limit = 100000\nmodel_post_turn_compact_threshold_percent = 0"
        } else if post_turn_goal {
            "model_auto_compact_token_limit = 100000\nmodel_post_turn_compact_threshold_percent = 1"
        } else if reserve_fallback {
            "tools.update_plan.enabled = true\naccount_routing.max_accounts = 2"
        } else if add_credits_limit.is_some() {
            "tools.update_plan.enabled = true"
        } else {
            ""
        })
        .enable_feature(Feature::Goals)
        .disable_feature(Feature::UseAgentIdentity)
        .disable_feature(Feature::AsyncCompaction)
        .disable_feature(Feature::EnableRequestCompression)
        .write(home.path())?;

    // Capacity can change after the pre-turn probe, while a chat is still running.
    Mock::given(method("GET"))
        .and(path("/backend-api/wham/usage"))
        .respond_with(ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
            "plan_type": "pro",
            "rate_limit": {
                "allowed": true, "limit_reached": false,
                "primary_window": {"used_percent": if stream_after_prior_turn { 98 } else { 10 }, "limit_window_seconds": 18000,
                    "reset_after_seconds": 3600, "reset_at": 2000000000},
                "secondary_window": {"used_percent": 10, "limit_window_seconds": 604800,
                    "reset_after_seconds": 3600, "reset_at": 2000000000}
            }
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(header("authorization", "Bearer alpha-access"))
        .respond_with({
            let requests = std::sync::atomic::AtomicUsize::new(0);
            move |_: &wiremock::Request| {
                let index = requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if post_turn_goal && index == 0 {
                    return responses::sse_response(responses::sse(vec![
                        responses::ev_function_call("goal", "create_goal", "{\"objective\":\"Continue this work after a weekly limit, then complete the goal\"}"),
                        responses::ev_completed("created-goal"),
                    ]));
                }
                if post_turn_goal && index == 1 {
                    return responses::sse_response(responses::sse(vec![
                        responses::ev_assistant_message("progress", "Work continued"),
                        responses::ev_completed_with_tokens("progress", /*total_tokens*/ 200_000),
                    ]));
                }
                if seed_prior_turn && index == 0 {
                    return responses::sse_response(responses::sse(vec![
                        responses::ev_assistant_message("seed", "Initial work finished"),
                        responses::ev_completed_with_tokens("seed", if pre_turn { 200_000 } else { 31 }),
                    ]));
                }
                if let Some(limit) = add_credits_limit {
                    if index == 0 {
                        return responses::sse_response(responses::sse(vec![
                            responses::ev_response_created("plan-response"),
                            responses::ev_function_call(
                                PLAN_CALL_ID,
                                "update_plan",
                                r#"{"plan":[{"step":"Preserve this work","status":"completed"}]}"#,
                            ),
                            responses::ev_completed("plan-response"),
                        ]));
                    }
                    return match limit {
                        AddCreditsLimit::StructuredPromo | AddCreditsLimit::ReserveFallback => {
                            let response = ResponseTemplate::new(/*s*/ 429)
                                .insert_header("x-codex-promo-message", "Add credits to continue")
                                .set_body_json(json!({
                                    "error": {"type": "usage_limit_reached", "plan_type": "pro"}
                                }));
                            if reserve_fallback {
                                response
                                    .insert_header("x-codex-active-limit", "gpt-reserve")
                                    .insert_header("x-gpt-reserve-limit-name", "gpt-reserve")
                                    .insert_header("x-gpt-reserve-primary-used-percent", "97")
                            } else {
                                response
                            }
                        }
                        AddCreditsLimit::LegacyStreamMessage => responses::sse_response(
                            responses::sse(vec![json!({
                                "type": "response.failed",
                                "response": {
                                    "id": "depleted-account",
                                    "error": {
                                        "type": "rate_limit_error",
                                        "message": "You've hit your usage limit. Add credits to continue, or try again later."
                                    }
                                }
                            })]),
                        ),
                    };
                }
                if stream_after_prior_turn || workspace_spend_cap {
                    let reached_type = if workspace_spend_cap {
                        "workspace_member_usage_limit_reached"
                    } else {
                        "rate_limit_reached"
                    };
                    return responses::sse_response(responses::sse(vec![json!({
                        "type": "response.failed",
                        "response": {
                            "id": "depleted-account",
                            "error": {
                                "type": "rate_limit_error",
                                "code": "usage_limit_reached",
                                "plan_type": "pro",
                                "resets_at": 2000000000,
                                "limit_window_minutes": 300,
                                "headers": {
                                    "x-codex-rate-limit-reached-type": reached_type,
                                    "x-codex-primary-used-percent": "100",
                                    "x-codex-primary-window-minutes": "300",
                                    "x-codex-primary-reset-at": "2000000000"
                                }
                            }
                        }
                    })]));
                }
                ResponseTemplate::new(/*s*/ 429).set_body_json(json!({
                    "error": {"type": "usage_limit_reached", "plan_type": "pro",
                        "resets_at": 2000000000, "limit_window_minutes": 10080}
                }))
            }
        })
        .expect(/*r*/ if post_turn_goal {
            3
        } else if seed_prior_turn || add_credits_limit.is_some() {
            2
        } else {
            1
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .and(header("authorization", "Bearer beta-access"))
        .respond_with({
            let requests = std::sync::atomic::AtomicUsize::new(0);
            move |request: &wiremock::Request| {
                let is_compaction = request
                    .body_json::<serde_json::Value>()
                    .expect("request JSON")["input"]
                    .as_array()
                    .expect("request input")
                    .iter()
                    .any(|item| item["type"] == "compaction_trigger");
                if is_compaction {
                    return responses::sse_response(responses::sse(vec![
                        json!({"type":"response.output_item.done", "item": {
                        "type":"compaction", "encrypted_content":"retained history"}}),
                        responses::ev_completed("compact"),
                    ]));
                }
                if post_turn_goal && requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
                {
                    return responses::sse_response(responses::sse(vec![
                        responses::ev_function_call(
                            "complete",
                            "update_goal",
                            "{\"status\":\"complete\"}",
                        ),
                        responses::ev_completed("completed-goal"),
                    ]));
                }
                responses::sse_response(responses::sse(vec![
                    responses::ev_response_created("backup-response"),
                    responses::ev_assistant_message("backup-message", "Work continued"),
                    responses::ev_completed("backup-response"),
                ]))
            }
        })
        .expect(/*r*/ if workspace_spend_cap {
            0
        } else if pre_turn || post_turn_goal {
            3
        } else if add_credits_limit.is_some() && !reserve_fallback {
            1
        } else {
            2
        })
        .mount(&server)
        .await;

    let mut app_server = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_managed_config()
        .with_env_overrides(&[
            ("OPENAI_API_KEY", None),
            ("CODEX_API_KEY", None),
            ("CODEX_ACCESS_TOKEN", None),
        ])
        .build_initialized()
        .await?;
    let thread = app_server
        .start_thread(ThreadStartParams::default())
        .await?
        .thread;
    if seed_prior_turn {
        let _: TurnStartResponse = app_server
            .request(|request_id| ClientRequest::TurnStart {
                request_id,
                params: TurnStartParams {
                    thread_id: thread.id.clone(),
                    input: vec![UserInput::Text {
                        text: "Seed the history".into(),
                        text_elements: Vec::new(),
                    }],
                    ..Default::default()
                },
            })
            .await?;
        let seeded: TurnCompletedNotification =
            app_server.read_notification("turn/completed").await?;
        assert_eq!(seeded.turn.status, TurnStatus::Completed);
    }
    let TurnStartResponse { turn } = app_server
        .request(|request_id| ClientRequest::TurnStart {
            request_id,
            params: TurnStartParams {
                thread_id: thread.id.clone(),
                input: vec![UserInput::Text {
                    text: if post_turn_goal { "Create the goal, continue this work after a weekly limit, then mark it complete" } else { "Continue my work" }.into(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            },
        })
        .await?;
    let completed: TurnCompletedNotification = timeout(
        Duration::from_secs(/*secs*/ 30),
        app_server.read_notification("turn/completed"),
    )
    .await??;
    if workspace_spend_cap {
        assert_eq!(
            (
                &completed.thread_id,
                &completed.turn.id,
                &completed.turn.status
            ),
            (&thread.id, &turn.id, &TurnStatus::Failed)
        );
        let error = completed.turn.error.expect("workspace spend rejection");
        assert!(
            error.message.contains("spend cap"),
            "expected the workspace spend-cap message, got {error:?}"
        );
        server.verify().await;
        app_server.shutdown_gracefully().await?;
        return Ok(());
    }
    assert_eq!(
        (
            &completed.thread_id,
            &completed.turn.id,
            &completed.turn.status,
            &completed.turn.error
        ),
        (&thread.id, &turn.id, &TurnStatus::Completed, &None)
    );
    let messages = completed
        .turn
        .items
        .iter()
        .filter_map(|item| match &item.payload {
            ThreadItemPayload::AgentMessage { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(messages, vec!["Work continued"]);
    assert!(
        !app_server
            .pending_notification_methods()
            .iter()
            .any(|method| method == "error")
    );
    if add_credits_limit.is_some() {
        let requests = responses::received_responses_requests(&server).await;
        assert_eq!(
            requests
                .iter()
                .map(|request| request.header("authorization"))
                .collect::<Vec<_>>(),
            [
                "Bearer alpha-access",
                "Bearer alpha-access",
                "Bearer beta-access"
            ]
            .map(|owner| Some(owner.to_owned()))
        );
        let resumed = &requests[2];
        assert_eq!(resumed.input(), requests[1].input());
        assert_eq!(
            resumed
                .inputs_of_type("function_call_output")
                .iter()
                .filter(|item| item["call_id"] == PLAN_CALL_ID)
                .count(),
            1
        );
        assert_eq!(
            resumed.function_call_output_text(PLAN_CALL_ID).as_deref(),
            Some("Plan updated")
        );
        if !reserve_fallback {
            server.verify().await;
            app_server.shutdown_gracefully().await?;
            return Ok(());
        }
    }
    if post_turn_goal {
        let continued: TurnCompletedNotification = timeout(
            Duration::from_secs(/*secs*/ 30),
            app_server.read_notification("turn/completed"),
        )
        .await??;
        assert_eq!(
            (
                &continued.thread_id,
                &continued.turn.status,
                &continued.turn.error
            ),
            (&thread.id, &TurnStatus::Completed, &None)
        );
        assert_ne!(continued.turn.id, turn.id);
        let request = app_server
            .send_raw_request("thread/goal/get", Some(json!({"threadId":thread.id})))
            .await?;
        let goal: codex_app_server_protocol::ThreadGoalGetResponse =
            app_server.read_response(request).await?;
        assert_eq!(
            goal.goal
                .expect("active goal must continue to completion")
                .status,
            codex_app_server_protocol::ThreadGoalStatus::Complete
        );
        server.verify().await;
        app_server.shutdown_gracefully().await?;
        return Ok(());
    }
    // A new chat with room for both profiles must still skip the rejected,
    // higher-priority profile even though its earlier probe allowed a turn.
    let next_thread_id = if reserve_fallback {
        app_server
            .start_thread(ThreadStartParams::default())
            .await?
            .thread
            .id
    } else {
        thread.id
    };
    let TurnStartResponse { turn: next_turn } = app_server
        .request(|request_id| ClientRequest::TurnStart {
            request_id,
            params: TurnStartParams {
                thread_id: next_thread_id.clone(),
                input: vec![UserInput::Text {
                    text: if reserve_fallback {
                        "Start a new chat after the usage rejection"
                    } else {
                        "Keep working in this chat"
                    }
                    .into(),
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            },
        })
        .await?;
    let next_completed: TurnCompletedNotification = timeout(
        Duration::from_secs(/*secs*/ 30),
        app_server.read_notification("turn/completed"),
    )
    .await??;
    assert_ne!(next_turn.id, turn.id);
    assert_eq!(
        (
            &next_completed.thread_id,
            &next_completed.turn.id,
            &next_completed.turn.status,
            &next_completed.turn.error
        ),
        (
            &next_thread_id,
            &next_turn.id,
            &TurnStatus::Completed,
            &None
        )
    );
    assert!(
        !app_server
            .pending_notification_methods()
            .iter()
            .any(|method| method == "error")
    );
    let requests = server.received_requests().await.expect("captured requests");
    let owners = requests
        .iter()
        .filter(|request| request.url.path() == "/v1/responses")
        .map(|request| {
            request.headers["authorization"]
                .to_str()
                .map(str::to_string)
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let expected = if pre_turn {
        vec!["alpha", "alpha", "beta", "beta", "beta"]
    } else if reserve_fallback {
        vec!["alpha", "alpha", "beta", "beta"]
    } else if stream_after_prior_turn {
        let sampling = requests
            .iter()
            .filter(|request| request.url.path() == "/v1/responses")
            .collect::<Vec<_>>();
        assert_eq!(
            sampling[1].body_json::<serde_json::Value>()?["input"],
            sampling[2].body_json::<serde_json::Value>()?["input"]
        );
        vec!["alpha", "alpha", "beta", "beta"]
    } else {
        vec!["alpha", "beta", "beta"]
    };
    assert_eq!(
        owners,
        expected
            .iter()
            .map(|alias| format!("Bearer {alias}-access"))
            .collect::<Vec<_>>()
    );
    server.verify().await;
    app_server.shutdown_gracefully().await?;
    Ok(())
}
