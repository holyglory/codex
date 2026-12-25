use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::write_managed_chatgpt_profiles;
use chrono::Utc;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::DynamicToolFunctionSpec;
use codex_app_server_protocol::DynamicToolSpec;
use codex_app_server_protocol::ServerRequest;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnCompletedNotification;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::UserInput;
use codex_features::Feature;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use tempfile::TempDir;
use tokio::time::timeout;
use wiremock::Mock;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Admission {
    Busy,
    AllBusy,
    AllBusyRejection,
    NewWeek,
    LaterReset,
}

#[test_case::test_case(Admission::Busy; "busy profile then usage rejection")]
#[test_case::test_case(Admission::AllBusy; "resumed chat keeps its busy profile above ninety percent")]
#[test_case::test_case(Admission::AllBusyRejection; "retry on a busy profile after rejection")]
#[test_case::test_case(Admission::NewWeek; "a new week elsewhere does not move the chat")]
#[test_case::test_case(Admission::LaterReset; "a later reset elsewhere does not move the chat")]
#[tokio::test]
async fn busy_assignment_and_usage_rejection_continue_the_same_chat(case: Admission) -> Result<()> {
    let server = responses::start_mock_server().await;
    let home = TempDir::new()?;
    let (cap, profiles) = match case {
        Admission::Busy => (1, [("alpha", 3), ("beta", 2), ("gamma", 1)]),
        Admission::AllBusy | Admission::AllBusyRejection => {
            (1, [("alpha", 3), ("beta", 3), ("gamma", 1)])
        }
        Admission::NewWeek => (1, [("alpha", 1000), ("beta", 1), ("gamma", 1000)]),
        Admission::LaterReset => (1, [("alpha", 1000), ("beta", 1000), ("gamma", 1000)]),
    };
    write_managed_chatgpt_profiles(home.path(), &profiles)?;
    MockResponsesConfig::new(&server.uri())
        .with_provider_name("OpenAI")
        .with_root_config("account_routing.wav_diagnostic = false")
        .with_provider_config("requires_openai_auth = true\nsupports_websockets = false")
        .with_root_config(&format!(
            "cli_auth_credentials_store = \"file\"\naccount_routing.max_accounts = {cap}\nchatgpt_base_url = \"{}/backend-api\"",
            server.uri()
        ))
        .disable_feature(Feature::UseAgentIdentity)
        .disable_feature(Feature::EnableRequestCompression)
        .write(home.path())?;
    Mock::given(method("GET"))
        .and(path("/backend-api/wham/usage"))
        .respond_with(move |request: &wiremock::Request| {
            let owner = request.headers["authorization"].to_str().expect("test authorization header");
            let (used, seconds) = match (case, owner) {
                (Admission::Busy, "Bearer alpha-access") => (95, 3600),
                (Admission::Busy, _) => (10, 3600),
                (Admission::AllBusy | Admission::AllBusyRejection, "Bearer alpha-access") => (91, 3600),
                (Admission::AllBusy | Admission::AllBusyRejection, "Bearer beta-access") => (98, 3600),
                (Admission::AllBusy | Admission::AllBusyRejection, _) => (100, 3600),
                (Admission::NewWeek, "Bearer alpha-access" | "Bearer beta-access") => (0, 604_800),
                (Admission::NewWeek, _) => (10, 432_000),
                (Admission::LaterReset, "Bearer alpha-access") => (5, 518_400),
                (Admission::LaterReset, "Bearer gamma-access") => (10, 432_000),
                (Admission::LaterReset, _) => (10, 86_400),
            };
            ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
                "plan_type": "pro",
                "rate_limit": {"allowed": true, "limit_reached": false,
                    "primary_window": {"used_percent": used, "limit_window_seconds": 604800,
                        "reset_after_seconds": seconds, "reset_at": Utc::now().timestamp() + seconds}}
            }))
        })
        .mount(&server)
        .await;
    let all_busy = matches!(case, Admission::AllBusy | Admission::AllBusyRejection);
    let alpha_requests = AtomicUsize::new(0);
    let beta_requests = AtomicUsize::new(0);
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(move |request: &wiremock::Request| {
            let owner = request.headers["authorization"]
                .to_str()
                .expect("test authorization header");
            let beta_request = (owner == "Bearer beta-access")
                .then(|| beta_requests.fetch_add(1, Ordering::SeqCst));
            let alpha_request = (owner == "Bearer alpha-access")
                .then(|| alpha_requests.fetch_add(1, Ordering::SeqCst));
            if (case == Admission::Busy && beta_request.is_some())
                || (matches!(case, Admission::Busy | Admission::AllBusyRejection)
                    && alpha_request == Some(2))
            {
                return ResponseTemplate::new(/*s*/ 429)
                    .insert_header("x-codex-promo-message", "Add credits to continue")
                    .set_body_json(json!({"error":{"type":"usage_limit_reached"}}));
            }
            let hold_alpha = alpha_request == Some(1);
            let event = if hold_alpha {
                responses::ev_function_call("hold-alpha", "wait_for_client", "{}")
            } else if all_busy && beta_request == Some(0) {
                responses::ev_function_call("hold-beta", "wait_for_client", "{}")
            } else {
                responses::ev_assistant_message("answer", "Done")
            };
            let response = responses::sse_response(responses::sse(vec![
                event,
                responses::ev_completed("done"),
            ]));
            if hold_alpha && matches!(case, Admission::NewWeek | Admission::LaterReset) {
                // A change in the reset order must leave the reopened chat on Alpha.
                response
                    .insert_header("x-codex-primary-used-percent", "5")
                    .insert_header("x-codex-primary-window-minutes", "10080")
                    .insert_header(
                        "x-codex-primary-reset-at",
                        (Utc::now().timestamp() + 3600).to_string(),
                    )
            } else {
                response
            }
        })
        .mount(&server)
        .await;

    let start_app = || {
        TestAppServer::builder()
            .with_codex_home(home.path())
            .without_managed_config()
            .with_env_overrides(&[
                ("OPENAI_API_KEY", None),
                ("CODEX_API_KEY", None),
                ("CODEX_ACCESS_TOKEN", None),
            ])
            .build_initialized()
    };
    let mut app = start_app().await?;
    let chat = app
        .start_thread(ThreadStartParams::default())
        .await?
        .thread
        .id;
    let turn = |thread_id: &str, text: &str| TurnStartParams {
        thread_id: thread_id.to_owned(),
        input: vec![UserInput::Text {
            text: text.to_owned(),
            text_elements: vec![],
        }],
        ..Default::default()
    };
    let seed = app
        .start_turn_and_wait_for_completion(turn(&chat, "First message"))
        .await?;
    assert_eq!(seed.turn.status, TurnStatus::Completed);
    app.shutdown_gracefully().await?;
    drop(app);
    let mut app = start_app().await?;

    // Keep real turns open on Alpha and, for the saturated pool, Beta as well.
    let mut holds = Vec::new();
    for _ in 0..if all_busy { 2 } else { 1 } {
        let other = app
            .start_thread(ThreadStartParams {
                dynamic_tools: Some(vec![DynamicToolSpec::Function(DynamicToolFunctionSpec {
                    name: "wait_for_client".to_owned(),
                    description: "Wait for the client".to_owned(),
                    input_schema: json!({"type":"object","properties":{}}),
                    output_schema: None,
                    defer_loading: false,
                })]),
                ..Default::default()
            })
            .await?
            .thread
            .id;
        let held: TurnStartResponse = app
            .request(|request_id| ClientRequest::TurnStart {
                request_id,
                params: turn(&other, "Wait for client input"),
            })
            .await?;
        let ServerRequest::DynamicToolCall { request_id, params } = timeout(
            Duration::from_secs(/*secs*/ 30),
            app.read_stream_until_request_message(),
        )
        .await??
        else {
            anyhow::bail!("expected the second chat to wait for client input")
        };
        assert_eq!(
            (&params.thread_id, &params.turn_id),
            (&other, &held.turn.id)
        );
        holds.push((request_id, held.turn.id));
    }

    let reopened: ThreadResumeResponse = app
        .request(|request_id| ClientRequest::ThreadResume {
            request_id,
            params: ThreadResumeParams {
                thread_id: chat.clone(),
                ..Default::default()
            },
        })
        .await?;
    assert_eq!(reopened.thread.id, chat);
    assert_eq!(
        reopened
            .thread
            .turns
            .iter()
            .map(|turn| &turn.id)
            .collect::<Vec<_>>(),
        [&seed.turn.id]
    );
    let continued = app
        .start_turn_and_wait_for_completion(turn(&chat, "Continue this chat"))
        .await?;
    assert_eq!(
        (
            &continued.thread_id,
            &continued.turn.status,
            &continued.turn.error
        ),
        (&chat, &TurnStatus::Completed, &None)
    );
    for (request_id, turn_id) in holds.into_iter().rev() {
        app.send_response(request_id, json!({"success":true,"contentItems":[]}))
            .await?;
        let released: TurnCompletedNotification = app.read_notification("turn/completed").await?;
        assert_eq!(
            (released.turn.id, released.turn.status),
            (turn_id, TurnStatus::Completed)
        );
    }
    let next = app
        .start_turn_and_wait_for_completion(turn(&chat, "Next message"))
        .await?;
    assert_eq!(next.turn.status, TurnStatus::Completed);

    let requests = server.received_requests().await.expect("captured requests");
    let model: Vec<_> = requests
        .iter()
        .filter(|r| r.url.path() == "/v1/responses")
        .collect();
    let owners: Vec<_> = model
        .iter()
        .map(|r| r.headers["authorization"].to_str())
        .collect::<Result<_, _>>()?;
    let expected = match case {
        Admission::Busy => {
            assert_eq!(
                model[2].body_json::<Value>()?["input"],
                model[3].body_json::<Value>()?["input"]
            );
            assert_eq!(
                model[3].body_json::<Value>()?["input"],
                model[4].body_json::<Value>()?["input"]
            );
            vec!["alpha", "alpha", "alpha", "beta", "gamma", "alpha", "gamma"]
        }
        Admission::AllBusy => vec!["alpha", "alpha", "beta", "alpha", "beta", "alpha", "alpha"],
        Admission::AllBusyRejection => {
            assert_eq!(
                model[3].body_json::<Value>()?["input"],
                model[4].body_json::<Value>()?["input"]
            );
            vec![
                "alpha", "alpha", "beta", "alpha", "beta", "beta", "alpha", "beta",
            ]
        }
        Admission::NewWeek | Admission::LaterReset => vec!["alpha"; 5],
    };
    assert_eq!(
        owners,
        expected
            .into_iter()
            .map(|name| format!("Bearer {name}-access"))
            .collect::<Vec<_>>()
    );
    app.shutdown_gracefully().await?;
    Ok(())
}
