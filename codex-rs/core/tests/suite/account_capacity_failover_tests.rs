use super::*;
use crate::suite::retry_after::RetryTelemetryCapture;
use anyhow::Context;
use pretty_assertions::assert_eq;
use pretty_assertions::assert_ne;
use std::time::Duration;

#[test_case::test_case(false, 0, false; "http_stream_retries")]
#[test_case::test_case(false, 4, false; "http_internal_retries")]
#[test_case::test_case(false, 4, true; "sse_failed_response")]
#[test_case::test_case(true, 4, false; "websocket")]
#[tokio::test(flavor = "current_thread")]
async fn second_long_overload_switches_account_without_another_wait(
    websocket: bool,
    request_retries: u64,
    sse_failure: bool,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let probes = responses::start_mock_server().await;
    let home = failover_home(&probes).await?;
    let rejection = if sse_failure {
        responses::sse_response(responses::sse(vec![json!({
            "type": "response.failed",
            "response": {"error": {
                "code": "server_is_overloaded", "headers": {"Retry-After": "332"}
            }}
        })]))
    } else {
        ResponseTemplate::new(/*s*/ 503)
            .insert_header("Retry-After", "332")
            .set_body_json(json!({"error":{"code":"server_is_overloaded"}}))
    };
    let success = vec![
        responses::ev_response_created("backup"),
        responses::ev_assistant_message("backup-message", "continued"),
        responses::ev_completed("backup"),
    ];
    let response_mock = if websocket {
        None
    } else {
        Some(
            responses::mount_response_sequence(
                &probes,
                vec![
                    rejection.clone(),
                    rejection,
                    responses::sse_response(responses::sse(success.clone())),
                ],
            )
            .await,
        )
    };
    let ws_error = json!({"type":"error","status":503,
        "error":{"code":"server_is_overloaded"}, "headers":{"Retry-After":"332"}});
    let ws = responses::start_websocket_server(vec![
        vec![
            vec![
                responses::ev_response_created("prewarm"),
                responses::ev_completed("prewarm"),
            ],
            vec![json!({"type":"response.metadata","headers":{"x-codex-turn-state":"account-a-route"}}), ws_error.clone()],
        ],
        vec![vec![ws_error]],
        vec![success],
    ])
    .await;
    let mut builder = failover_builder(home, &probes).with_config(move |config| {
        config.model_provider.stream_max_retries = Some(5);
        config.model_provider.request_max_retries = Some(request_retries);
    });
    let test = if websocket {
        builder.build_with_websocket_server(&ws).await?
    } else {
        builder.build_with_auto_env(&probes).await?
    };
    let local_id = test.session_configured.thread_id;
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "Continue this existing context after capacity rejection".into(),
            text_elements: vec![],
        }]))
        .await?;
    let retry = telemetry.next_retry().await;
    assert!(retry.delay > Duration::from_secs(300));
    // Skip only the first mandated wait; the second rejection must not schedule another.
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(333)).await;
    tokio::time::resume();
    let mut errors = vec![];
    tokio::time::timeout(
        Duration::from_secs(20),
        wait_for_event(&test.codex, |event| {
            if let EventMsg::Error(error) = event {
                errors.push(error.message.clone());
            }
            matches!(event, EventMsg::TurnComplete(_))
        }),
    )
    .await
    .context("second rejection must switch immediately, without another 332s wait")?;
    assert_eq!(errors, Vec::<String>::new());
    let (first, backup, first_route, backup_route) = if websocket {
        let handshakes = ws.handshakes();
        assert_eq!(
            handshakes
                .iter()
                .map(|h| h.header("authorization"))
                .collect::<Vec<_>>(),
            vec![
                Some("Bearer a-access".into()),
                Some("Bearer a-access".into()),
                Some("Bearer b-access".into())
            ]
        );
        let requests = ws.connections();
        assert_eq!(
            requests[1][0].body_json()["client_metadata"]["x-codex-turn-state"],
            "account-a-route"
        );
        assert_eq!(
            requests[2][0].body_json()["client_metadata"]["x-codex-turn-state"],
            Value::Null
        );
        let mut first = requests[0][1].body_json();
        if first["previous_response_id"] == "prewarm" {
            let mut input = requests[0][0].body_json()["input"]
                .as_array()
                .expect("sampling input is an array")
                .clone();
            input.extend(
                first["input"]
                    .as_array()
                    .expect("incremental sampling input is an array")
                    .clone(),
            );
            first["input"] = Value::Array(input);
        }
        (
            first,
            requests[2][0].body_json(),
            handshakes[0]
                .header("thread-id")
                .expect("initial account thread route header"),
            handshakes[2]
                .header("thread-id")
                .expect("replacement account thread route header"),
        )
    } else {
        let requests = response_mock.expect("HTTP response fixture").requests();
        assert_eq!(
            requests
                .iter()
                .map(|r| r.header("authorization"))
                .collect::<Vec<_>>(),
            vec![
                Some("Bearer a-access".into()),
                Some("Bearer a-access".into()),
                Some("Bearer b-access".into())
            ]
        );
        (
            requests[0].body_json(),
            requests[2].body_json(),
            requests[0]
                .header("thread-id")
                .expect("initial account thread route header"),
            requests[2]
                .header("thread-id")
                .expect("replacement account thread route header"),
        )
    };
    assert_ne!(first_route, backup_route);
    assert_ne!(backup_route, local_id.to_string());
    assert_ne!(first["prompt_cache_key"], backup["prompt_cache_key"]);
    assert_eq!(backup["prompt_cache_key"], backup_route);
    assert_eq!(backup["client_metadata"]["thread_id"], backup_route);
    assert_eq!(backup["previous_response_id"], Value::Null);
    assert_eq!(first["model"], backup["model"]);
    assert_eq!(first["input"], backup["input"]);
    test.codex.shutdown_and_wait().await?;
    ws.shutdown().await;
    Ok(())
}

#[test_case::test_case("pinned")]
#[test_case::test_case("manual")]
#[test_case::test_case("only_account")]
#[test_case::test_case("five_minutes")]
#[tokio::test(flavor = "current_thread")]
async fn capacity_switch_preserves_selection_boundaries_and_normal_retry(case: &str) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let server = responses::start_mock_server().await;
    let home = if case == "only_account" {
        failover_home_with_aliases(&server, &["a"]).await?
    } else {
        failover_home(&server).await?
    };
    if case == "manual" {
        RegistryStore::new(home.path()).compare_and_swap(
            /*expected_generation*/ 1,
            |registry| registry.auto_selection.enabled = false,
        )?;
    }
    let seconds = if case == "five_minutes" { "300" } else { "332" };
    let rejection = ResponseTemplate::new(/*s*/ 503)
        .insert_header("Retry-After", seconds)
        .set_body_json(json!({"error":{"code":"server_is_overloaded"}}));
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            rejection.clone(),
            rejection,
            responses::sse_response(responses::sse(vec![
                responses::ev_response_created("same-account"),
                responses::ev_completed("same-account"),
            ])),
        ],
    )
    .await;
    let pinned = case == "pinned";
    let test = failover_builder(home, &server)
        .with_config(move |config| {
            config.model_provider.request_max_retries = Some(4);
            config.model_provider.stream_max_retries = Some(5);
            if pinned {
                config.process_account = Some("a".into());
            }
        })
        .build_with_auto_env(&server)
        .await?;
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "Keep the configured account boundary".into(),
            text_elements: vec![],
        }]))
        .await?;
    for expected in [1, 2] {
        let _retry = telemetry.next_retry().await;
        assert_eq!(mock.requests().len(), expected);
        tokio::task::yield_now().await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(333)).await;
        tokio::time::resume();
    }
    wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    let requests = mock.requests();
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|request| request.header("authorization") == requests[0].header("authorization"))
    );
    assert!(
        requests
            .iter()
            .all(|request| request.body_json()["prompt_cache_key"]
                == requests[0].body_json()["prompt_cache_key"])
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn long_capacity_rejections_after_response_progress_do_not_replay_on_another_account()
-> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let probes = responses::start_mock_server().await;
    let home = failover_home(&probes).await?;
    let error = json!({"type":"error","status":503,"error":{"code":"server_is_overloaded"},
        "headers":{"Retry-After":"332"}});
    let ws = responses::start_websocket_server(vec![
        vec![
            vec![
                responses::ev_response_created("prewarm"),
                responses::ev_completed("prewarm"),
            ],
            vec![
                responses::ev_response_created("already-started"),
                error.clone(),
            ],
        ],
        vec![vec![error]],
        vec![vec![
            responses::ev_response_created("same-account"),
            responses::ev_completed("same-account"),
        ]],
    ])
    .await;
    let test = failover_builder(home, &probes)
        .with_config(|config| {
            config.model_provider.stream_max_retries = Some(5);
        })
        .build_with_websocket_server(&ws)
        .await?;
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "Do not replay partially generated work under another account".into(),
            text_elements: vec![],
        }]))
        .await?;
    for _ in 0..2 {
        let _retry = telemetry.next_retry().await;
        tokio::task::yield_now().await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(333)).await;
        tokio::time::resume();
    }
    wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    assert_eq!(
        ws.handshakes()
            .iter()
            .map(|h| h.header("authorization"))
            .collect::<Vec<_>>(),
        vec![Some("Bearer a-access".into()); 3]
    );
    test.codex.shutdown_and_wait().await?;
    ws.shutdown().await;
    Ok(())
}

#[test_case::test_case("local")]
#[test_case::test_case("remote")]
#[tokio::test(flavor = "current_thread")]
async fn required_compaction_switches_after_two_long_capacity_rejections(
    backend: &'static str,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let rejection = ResponseTemplate::new(/*s*/ 503)
        .insert_header("Retry-After", "332")
        .set_body_json(json!({"error":{"code":"server_is_overloaded"}}));
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            responses::sse_response(responses::sse(vec![
                responses::ev_assistant_message("seed", "Before compaction"),
                responses::ev_completed_with_tokens("seed", /*total_tokens*/ 200_000),
            ])),
            rejection.clone(),
            rejection,
            compaction_success(backend),
            responses::sse_response(responses::sse(vec![
                responses::ev_assistant_message("answer", "continued"),
                responses::ev_completed("answer"),
            ])),
        ],
    )
    .await;
    let test = compaction_builder(home, &server, backend)
        .with_config(|config| {
            config.model_provider.request_max_retries = Some(4);
            config.model_provider.stream_max_retries = Some(5);
        })
        .build_with_auto_env(&server)
        .await?;
    let _ = turn_events(&test, "Seed the existing history").await?;
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "Continue after required compaction".into(),
            text_elements: vec![],
        }]))
        .await?;
    let retry = telemetry.next_retry().await;
    assert!(retry.delay > Duration::from_secs(300));
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(333)).await;
    tokio::time::resume();
    let mut errors = vec![];
    tokio::time::timeout(
        Duration::from_secs(20),
        wait_for_event(&test.codex, |event| {
            if let EventMsg::Error(error) = event {
                errors.push(error.message.clone());
            }
            matches!(event, EventMsg::TurnComplete(_))
        }),
    )
    .await
    .context("required compaction must continue on the backup without another wait")?;
    assert_eq!(errors, Vec::<String>::new());
    let requests = mock.requests();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.header("authorization"))
            .collect::<Vec<_>>(),
        vec![
            Some("Bearer a-access".into()),
            Some("Bearer a-access".into()),
            Some("Bearer a-access".into()),
            Some("Bearer b-access".into()),
            Some("Bearer b-access".into())
        ]
    );
    assert_eq!(
        requests[1].body_json()["input"],
        requests[3].body_json()["input"]
    );
    assert_ne!(
        requests[1].header("thread-id"),
        requests[3].header("thread-id")
    );
    assert_eq!(
        requests[3].header("thread-id"),
        requests[4].header("thread-id")
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn consecutive_capacity_rejections_survive_resuming_the_same_chat() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let rejection = ResponseTemplate::new(/*s*/ 503)
        .insert_header("Retry-After", "332")
        .set_body_json(json!({"error":{"code":"server_is_overloaded"}}));
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            rejection.clone(),
            rejection,
            responses::sse_response(responses::sse(vec![
                responses::ev_assistant_message("backup", "continued"),
                responses::ev_completed("backup"),
            ])),
        ],
    )
    .await;
    let test = failover_builder(home, &server)
        .build_with_auto_env(&server)
        .await?;
    // No retry budget: the first turn ends, but its qualifying rejection still counts.
    let first = turn_events(&test, "Try this context").await?;
    assert_eq!(error_summaries(&first).len(), 1);
    let second = turn_events(&test, "Resume the same chat").await?;
    assert_eq!(error_summaries(&second), Vec::<String>::new());
    let requests = mock.requests();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.header("authorization"))
            .collect::<Vec<_>>(),
        vec![
            Some("Bearer a-access".into()),
            Some("Bearer a-access".into()),
            Some("Bearer b-access".into())
        ]
    );
    assert_eq!(
        requests[0].header("thread-id"),
        requests[1].header("thread-id")
    );
    assert_ne!(
        requests[1].header("thread-id"),
        requests[2].header("thread-id")
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}
