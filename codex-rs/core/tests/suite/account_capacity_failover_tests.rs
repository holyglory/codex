use super::*;
use crate::suite::retry_after::RetryTelemetryCapture;
use anyhow::Context;
use codex_account_registry::AccountTurnCounts;
use codex_protocol::protocol::CodexErrorInfo;
use codex_protocol::protocol::Op;
use pretty_assertions::assert_eq;
use pretty_assertions::assert_ne;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Clone, Copy)]
enum RejectionPrefix {
    Empty,
    Created,
    ModerationMetadata,
    NullAnswerModeration,
}

#[test_case::test_case(false, 0, false, RejectionPrefix::Empty; "http_stream_retries")]
#[test_case::test_case(false, 4, false, RejectionPrefix::Empty; "http_internal_retries")]
#[test_case::test_case(false, 4, true, RejectionPrefix::Empty; "sse_failed_response")]
#[test_case::test_case(true, 4, false, RejectionPrefix::Empty; "websocket")]
#[test_case::test_case(false, 4, true, RejectionPrefix::Created; "sse_created_then_failed_response")]
#[test_case::test_case(true, 4, false, RejectionPrefix::Created; "websocket_created_then_overloaded")]
#[test_case::test_case(false, 4, true, RejectionPrefix::ModerationMetadata; "sse_moderation_metadata_then_overloaded")]
#[test_case::test_case(true, 4, false, RejectionPrefix::ModerationMetadata; "websocket_moderation_metadata_then_overloaded")]
#[test_case::test_case(false, 4, true, RejectionPrefix::NullAnswerModeration; "sse_null_answer_moderation_then_overloaded")]
#[test_case::test_case(true, 4, false, RejectionPrefix::NullAnswerModeration; "websocket_null_answer_moderation_then_overloaded")]
#[tokio::test(flavor = "current_thread")]
async fn second_long_overload_switches_account_without_another_wait(
    websocket: bool,
    request_retries: u64,
    sse_failure: bool,
    prefix: RejectionPrefix,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let probes = responses::start_mock_server().await;
    let home = failover_home(&probes).await?;
    let response_prefix = |response_id: &str| {
        let mut events = match prefix {
            RejectionPrefix::Empty => vec![],
            RejectionPrefix::Created
            | RejectionPrefix::ModerationMetadata
            | RejectionPrefix::NullAnswerModeration => {
                vec![responses::ev_response_created(response_id)]
            }
        };
        let metadata = match prefix {
            RejectionPrefix::Empty | RejectionPrefix::Created => None,
            RejectionPrefix::ModerationMetadata => Some(json!({})),
            RejectionPrefix::NullAnswerModeration => Some(json!({"final_answer_moderation": null})),
        };
        if let Some(metadata) = metadata {
            events.push(json!({
                "type": "response.metadata",
                "metadata": {"openai_chatgpt_moderation_metadata": metadata}
            }));
        }
        events
    };
    let rejection = |response_id: &str| {
        if sse_failure {
            let mut events = response_prefix(response_id);
            events.push(json!({
                "type": "response.failed",
                "response": {"id": response_id, "error": {
                    "code": "server_is_overloaded", "headers": {"Retry-After": "332"}
                }}
            }));
            responses::sse_response(responses::sse(events))
        } else {
            ResponseTemplate::new(/*s*/ 503)
                .insert_header("Retry-After", "332")
                .set_body_json(json!({"error":{"code":"server_is_overloaded"}}))
        }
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
                    rejection("rejected-first"),
                    rejection("rejected-second"),
                    responses::sse_response(responses::sse(success.clone())),
                ],
            )
            .await,
        )
    };
    let ws_error = |response_id: &str| {
        if !matches!(prefix, RejectionPrefix::Empty) {
            // Match the observed acknowledgement followed by a terminal rejection.
            json!({"type":"error", "response_id":response_id, "sequence_number":3,
                "error":{"type":"server_error", "code":"server_is_overloaded",
                    "message":"Model is at capacity", "param":null,
                    "headers":{"retry-after":"332"}}})
        } else {
            json!({"type":"error","status":503,
                "error":{"code":"server_is_overloaded"}, "headers":{"Retry-After":"332"}})
        }
    };
    let mut first_rejection = response_prefix("rejected-first");
    first_rejection.extend([
        json!({"type":"response.metadata","headers":{"x-codex-turn-state":"account-a-route"}}),
        ws_error("rejected-first"),
    ]);
    let mut second_rejection = response_prefix("rejected-second");
    second_rejection.push(ws_error("rejected-second"));
    let ws = responses::start_websocket_server(vec![
        vec![
            vec![
                responses::ev_response_created("prewarm"),
                responses::ev_completed("prewarm"),
            ],
            first_rejection,
        ],
        vec![second_rejection],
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
    let complete = tokio::time::timeout(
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
    assert!(matches!(complete, EventMsg::TurnComplete(event) if event.error.is_none()));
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
    let store = RegistryStore::new(test.home.path());
    let accounts = store.read()?.accounts;
    assert_eq!(
        store.turn_outcome_counts(&test.config.sqlite).await?,
        HashMap::from([
            (
                accounts[0].id.clone(),
                AccountTurnCounts {
                    success: 0,
                    server_overloaded: 1,
                },
            ),
            (
                accounts[1].id.clone(),
                AccountTurnCounts {
                    success: 1,
                    server_overloaded: 0,
                },
            ),
        ])
    );
    ws.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn capacity_failover_retries_selection_when_backup_becomes_available() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let store = RegistryStore::new(home.path());
    let initial = store.compare_and_swap(/*expected_generation*/ 1, |registry| {
        registry.accounts[1].enabled = false;
    })?;
    let rejection = ResponseTemplate::new(/*s*/ 503)
        .insert_header("Retry-After", "332")
        .set_body_json(json!({"error":{"code":"server_is_overloaded"}}));
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            responses::sse_response(responses::sse(vec![
                responses::ev_response_created("tool"),
                responses::ev_function_call(
                    "rename",
                    "account_management",
                    &json!({"action":"rename", "account":"a", "new_alias":"active",
                        "expected_generation":initial.generation})
                    .to_string(),
                ),
                responses::ev_completed("tool"),
            ])),
            rejection.clone(),
            rejection.clone(),
            rejection,
            responses::sse_response(responses::sse(vec![
                responses::ev_response_created("backup"),
                responses::ev_assistant_message("backup-message", "continued"),
                responses::ev_completed("backup"),
            ])),
        ],
    )
    .await;
    let test = failover_builder(Arc::clone(&home), &server)
        .with_config(|config| config.model_provider.stream_max_retries = Some(5))
        .build_with_auto_env(&server)
        .await?;
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "Rename my first profile, then finish the work".into(),
            text_elements: vec![],
        }]))
        .await?;
    let _retry = telemetry.next_retry().await;
    assert_eq!(mock.requests().len(), 2);
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(333)).await;
    tokio::time::resume();

    // The second retry is scheduled after the failed selection. Enable the backup while
    // the same turn still owns its original lease, before the next provider rejection.
    let _retry = telemetry.next_retry().await;
    assert_eq!(mock.requests().len(), 3);
    let after_tool = store.read()?;
    assert_eq!(after_tool.accounts[0].alias.as_str(), "active");
    store.compare_and_swap(after_tool.generation, |registry| {
        registry.accounts[1].enabled = true;
    })?;
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(333)).await;
    tokio::time::resume();

    let (complete, extra_retry) = tokio::select! {
        event = wait_for_event(&test.codex, |event| matches!(event, EventMsg::TurnComplete(_))) => (event, None),
        retry = telemetry.next_retry() => {
            // Let the turn finish so the request trace shows whether it used the backup.
            tokio::task::yield_now().await;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(333)).await;
            tokio::time::resume();
            (wait_for_event(&test.codex, |event| matches!(event, EventMsg::TurnComplete(_))).await, Some(retry))
        },
    };
    let EventMsg::TurnComplete(complete) = complete else {
        unreachable!("waited for the turn to complete");
    };
    assert!(complete.error.is_none(), "turn failed: {complete:?}");
    assert_eq!(complete.last_agent_message.as_deref(), Some("continued"));

    let requests = mock.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "a", "a", "a", "b"]
            .map(|alias| Some(format!("Bearer {alias}-access")))
            .to_vec()
    );
    assert_eq!(requests[1].input(), requests[4].input());
    assert!(requests[4].function_call_output_text("rename").is_some());
    test.codex.shutdown_and_wait().await?;
    let records = codex_usage::UsageJournal::new(
        home.path()
            .join(codex_usage::USAGE_DIRECTORY_NAME)
            .join("events.jsonl"),
    )
    .records()?;
    assert_eq!(
        records
            .iter()
            .filter(|record| {
                record.event.as_deref() == Some("tool_finished")
                    && record.tool.as_deref() == Some("account_management")
            })
            .count(),
        1
    );
    assert_eq!(extra_retry, None);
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
                responses::ev_assistant_message("same-account-message", "continued"),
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
    let complete = wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    assert!(matches!(complete, EventMsg::TurnComplete(event) if event.error.is_none()));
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
    let store = RegistryStore::new(test.home.path());
    let primary = store.read()?.accounts[0].id.clone();
    assert_eq!(
        store.turn_outcome_counts(&test.config.sqlite).await?,
        HashMap::from([(
            primary,
            AccountTurnCounts {
                success: 1,
                server_overloaded: 0,
            },
        )])
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum UnsuccessfulCapacityTurn {
    ExhaustedRetries,
    UsageLimit,
    Interrupted,
}

#[test_case::test_case(UnsuccessfulCapacityTurn::ExhaustedRetries; "overload")]
#[test_case::test_case(UnsuccessfulCapacityTurn::UsageLimit; "unrelated_failure")]
#[test_case::test_case(UnsuccessfulCapacityTurn::Interrupted; "cancellation")]
#[tokio::test(flavor = "current_thread")]
async fn unsuccessful_capacity_turn_counts_only_terminal_overload(
    outcome: UnsuccessfulCapacityTurn,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let server = responses::start_mock_server().await;
    let home = failover_home_with_aliases(&server, &["a"]).await?;
    let rejection = ResponseTemplate::new(/*s*/ 503)
        .insert_header("Retry-After", "332")
        .set_body_json(json!({"error":{"code":"server_is_overloaded"}}));
    let (script, expected_error) = match outcome {
        UnsuccessfulCapacityTurn::ExhaustedRetries => (
            vec![rejection.clone(), rejection],
            Some(CodexErrorInfo::ServerOverloaded),
        ),
        UnsuccessfulCapacityTurn::UsageLimit => (
            vec![rejection, usage_rejection()],
            Some(CodexErrorInfo::UsageLimitExceeded),
        ),
        UnsuccessfulCapacityTurn::Interrupted => (vec![rejection], None),
    };
    let mock = responses::mount_response_sequence(&server, script).await;
    let test = failover_builder(home, &server)
        .with_config(|config| config.model_provider.stream_max_retries = Some(1))
        .build_with_auto_env(&server)
        .await?;
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "Run the requested turn".into(),
            text_elements: vec![],
        }]))
        .await?;
    let _retry = telemetry.next_retry().await;
    assert_eq!(mock.requests().len(), 1);

    let counts_overload = matches!(expected_error, Some(CodexErrorInfo::ServerOverloaded));
    if let Some(expected_error) = expected_error {
        tokio::task::yield_now().await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(333)).await;
        tokio::time::resume();
        let complete = wait_for_event(&test.codex, |event| {
            matches!(event, EventMsg::TurnComplete(_))
        })
        .await;
        let EventMsg::TurnComplete(complete) = complete else {
            unreachable!("waited for the turn to complete");
        };
        let error = complete
            .error
            .expect("unsuccessful turn must report its error");
        assert_eq!(error.codex_error_info, Some(expected_error));
    } else {
        test.codex.submit(Op::Interrupt).await?;
        wait_for_event(&test.codex, |event| {
            matches!(event, EventMsg::TurnAborted(_))
        })
        .await;
    }

    test.codex.shutdown_and_wait().await?;
    let store = RegistryStore::new(test.home.path());
    let primary = store.read()?.accounts[0].id.clone();
    let expected = if counts_overload {
        HashMap::from([(
            primary,
            AccountTurnCounts {
                success: 0,
                server_overloaded: 1,
            },
        )])
    } else {
        HashMap::new()
    };
    assert_eq!(
        store.turn_outcome_counts(&test.config.sqlite).await?,
        expected
    );
    Ok(())
}

enum ProtectedProgress {
    Output,
    AnswerModeration,
}

#[test_case::test_case(ProtectedProgress::Output; "partial_output")]
#[test_case::test_case(ProtectedProgress::AnswerModeration; "answer_moderation")]
#[tokio::test(flavor = "current_thread")]
async fn long_capacity_rejections_after_response_progress_do_not_replay_on_another_account(
    progress: ProtectedProgress,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let probes = responses::start_mock_server().await;
    let home = failover_home(&probes).await?;
    let error = json!({"type":"error","status":503,"error":{"code":"server_is_overloaded"},
        "headers":{"Retry-After":"332"}});
    let protected_event = match progress {
        ProtectedProgress::Output => {
            responses::ev_assistant_message("partial", "Already generated output")
        }
        ProtectedProgress::AnswerModeration => json!({
            "type": "response.metadata",
            "metadata": {"openai_chatgpt_moderation_metadata": {
                "final_answer_moderation": {"item_id": "answer", "moderated": true}
            }}
        }),
    };
    let ws = responses::start_websocket_server(vec![
        vec![
            vec![
                responses::ev_response_created("prewarm"),
                responses::ev_completed("prewarm"),
            ],
            vec![
                responses::ev_response_created("already-started"),
                protected_event,
                json!({"type": "response.metadata", "metadata": {
                    "openai_chatgpt_moderation_metadata": {}
                }}),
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

#[test_case::test_case("local", false, false; "local_http_rejection")]
#[test_case::test_case("remote", false, false; "remote_http_rejection")]
#[test_case::test_case("local", true, false; "local_created_then_overloaded")]
#[test_case::test_case("remote", true, false; "remote_created_then_overloaded")]
#[test_case::test_case("local", true, true; "local_created_then_quota_rejection")]
#[test_case::test_case("remote", true, true; "remote_created_then_quota_rejection")]
#[tokio::test(flavor = "current_thread")]
async fn required_compaction_switches_after_two_long_capacity_rejections(
    backend: &'static str,
    created_before_rejection: bool,
    backup_quota_rejection: bool,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let mut telemetry = RetryTelemetryCapture::install();
    let server = responses::start_mock_server().await;
    let home = if backup_quota_rejection {
        failover_home_with_aliases(&server, &["a", "b", "c"]).await?
    } else {
        failover_home(&server).await?
    };
    let rejection = |response_id: &str| {
        if created_before_rejection {
            responses::sse_response(responses::sse(vec![
                responses::ev_response_created(response_id),
                json!({"type":"response.failed","response":{"id":response_id,
                    "error":{"code":"server_is_overloaded","headers":{"Retry-After":"332"}}}}),
            ]))
        } else {
            ResponseTemplate::new(/*s*/ 503)
                .insert_header("Retry-After", "332")
                .set_body_json(json!({"error":{"code":"server_is_overloaded"}}))
        }
    };
    let mut sequence = vec![
        responses::sse_response(responses::sse(vec![
            responses::ev_assistant_message("seed", "Before compaction"),
            responses::ev_completed_with_tokens("seed", /*total_tokens*/ 200_000),
        ])),
        rejection("compact-rejected-first"),
        rejection("compact-rejected-second"),
    ];
    if backup_quota_rejection {
        sequence.push(usage_rejection());
    }
    sequence.extend([
        compaction_success(backend),
        responses::sse_response(responses::sse(vec![
            responses::ev_assistant_message("answer", "continued"),
            responses::ev_completed("answer"),
        ])),
    ]);
    let mock = responses::mount_response_sequence(&server, sequence).await;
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
    if backend == "local" && created_before_rejection {
        // Local compaction exposes stream retries through its chat event, while
        // transport retries and remote compaction also emit retry telemetry.
        wait_for_event(&test.codex, |event| {
            matches!(event, EventMsg::StreamError(_))
        })
        .await;
    } else {
        let retry = telemetry.next_retry().await;
        assert!(retry.delay > Duration::from_secs(300));
    }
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
    let completed_compaction = if backup_quota_rejection { 4 } else { 3 };
    let final_alias = if backup_quota_rejection { "c" } else { "b" };
    let mut owners = vec!["a", "a", "a"];
    if backup_quota_rejection {
        owners.push("b");
    }
    owners.extend([final_alias, final_alias]);
    assert_eq!(requests.len(), completed_compaction + 2);
    assert_eq!(
        requests
            .iter()
            .map(|r| r.header("authorization"))
            .collect::<Vec<_>>(),
        owners
            .into_iter()
            .map(|alias| Some(format!("Bearer {alias}-access")))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        requests[1].body_json()["input"],
        requests[completed_compaction].body_json()["input"]
    );
    assert_ne!(
        requests[1].header("thread-id"),
        requests[completed_compaction].header("thread-id")
    );
    if backup_quota_rejection {
        assert_eq!(
            requests[1].body_json()["input"],
            requests[3].body_json()["input"]
        );
        assert_ne!(
            requests[3].header("thread-id"),
            requests[completed_compaction].header("thread-id")
        );
    }
    assert_eq!(
        requests[completed_compaction].header("thread-id"),
        requests[completed_compaction + 1].header("thread-id")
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
