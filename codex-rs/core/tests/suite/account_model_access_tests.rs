use super::*;
use codex_account_registry::AccountTurnCounts;
use codex_protocol::protocol::ThreadSettingsOverrides;
use pretty_assertions::assert_eq;
use std::collections::HashMap;

pub(super) fn rejection(model: &str) -> ResponseTemplate {
    ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error": {
        "code": "model_not_found",
        "message": format!("The '{model}' model is not supported when using Codex with a ChatGPT account.")
    }}))
}

pub(super) fn answer(id: &str) -> ResponseTemplate {
    responses::sse_response(responses::sse(vec![
        responses::ev_assistant_message(id, "continued"),
        responses::ev_completed(id),
    ]))
}

#[test_case::test_case(0; "current_model_succeeds_on_original_account")]
#[test_case::test_case(1; "current_model_succeeds_on_backup")]
#[test_case::test_case(2; "current_model_unavailable_on_both_accounts")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pre_sampling_compaction_tries_the_current_model_before_switching(
    current_model_rejections: usize,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let previous = "gpt-5.4";
    let current = "gpt-6.3-astra";
    let mut script = vec![answer("seed"), rejection(previous)];
    script.extend((0..current_model_rejections).map(|_| rejection(current)));
    if current_model_rejections < 2 {
        script.extend([compaction_success("remote"), answer("done")]);
    }
    let mock = responses::mount_response_sequence(&server, script).await;
    let test = compaction_builder(home, &server, "remote")
        .with_model_info_override(previous, |info| info.comp_hash = Some("old".into()))
        .with_model_info_override(current, |info| info.comp_hash = Some("new".into()))
        .with_model(previous)
        .build_with_auto_env(&server)
        .await?;
    test.submit_text_turn("Keep the previous context").await?;
    test.codex
        .start_or_steer_turn(
            TurnInputRequest::user_input(vec![UserInput::Text {
                text: "Continue on the selected model".into(),
                text_elements: vec![],
            }])
            .with_thread_settings(ThreadSettingsOverrides {
                model: Some(current.into()),
                ..Default::default()
            }),
        )
        .await?;
    let mut errors = Vec::new();
    wait_for_event(&test.codex, |event| {
        if let EventMsg::Error(error) = event {
            errors.push(error.clone());
        }
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    let requests = mock.requests();
    let mut expected = vec![("a", previous), ("a", previous), ("a", current)];
    if current_model_rejections > 0 {
        expected.push(("b", current));
        assert_eq!(requests[2].input(), requests[3].input());
    }
    if current_model_rejections == 2 {
        assert_eq!(errors.len(), 1);
        assert_eq!(
            errors[0].codex_error_info,
            Some(CodexErrorInfo::ModelNotFound)
        );
        assert!(errors[0].message.contains(current));
    } else {
        assert!(errors.is_empty(), "{errors:?}");
        let owner = if current_model_rejections == 0 {
            "a"
        } else {
            "b"
        };
        expected.push((owner, current));
        assert!(
            requests
                .last()
                .expect("answer")
                .body_contains_text("Continue on the selected model")
        );
    }
    assert_eq!(
        requests
            .iter()
            .map(|request| (
                request.header("authorization"),
                request.body_json()["model"].clone(),
            ))
            .collect::<Vec<_>>(),
        expected
            .into_iter()
            .map(|(owner, model)| (Some(format!("Bearer {owner}-access")), json!(model),))
            .collect::<Vec<_>>()
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restarted_turn_prefers_a_newly_available_backup_for_the_rejected_model_only() -> Result<()>
{
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let store = RegistryStore::new(home.path());
    store.compare_and_swap(
        /*expected_generation*/ 1,
        |registry| registry.accounts[1].enabled = false,
    )?;
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            rejection("gpt-5.5"),
            rejection("gpt-5.5"),
            answer("backup"),
            answer("other"),
        ],
    )
    .await;
    let initial = failover_builder(Arc::clone(&home), &server)
        .build_with_auto_env(&server)
        .await?;
    // A soft penalty permits another user turn if no alternative can be admitted.
    for prompt in ["Try the only available account", "Try again"] {
        let events = turn_events(&initial, prompt).await?;
        assert!(
            events
                .iter()
                .any(|event| matches!(event, EventMsg::Error(error)
            if error.codex_error_info == Some(CodexErrorInfo::ModelNotFound)))
        );
    }
    store.compare_and_swap(
        /*expected_generation*/ 2,
        |registry| registry.accounts[1].enabled = true,
    )?;
    let resumed = failover_builder(Arc::clone(&home), &server)
        .restart_with_auto_env(&server, &initial)
        .await?;
    resumed.submit_text_turn("Use an available account").await?;
    resumed.codex.shutdown_and_wait().await?;
    let other = failover_builder(home, &server)
        .with_model("gpt-5.4")
        .build_with_auto_env(&server)
        .await?;
    other.submit_text_turn("Use a different model").await?;
    other.codex.shutdown_and_wait().await?;
    assert_eq!(
        mock.requests()
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "a", "b", "a"]
            .map(|alias| Some(format!("Bearer {alias}-access")))
            .to_vec()
    );
    let registry = store.read()?;
    assert_eq!(registry.generation, 3);
    assert_eq!(
        store.turn_outcome_counts(&other.config.sqlite).await?,
        registry
            .accounts
            .into_iter()
            .map(|account| (
                account.id,
                AccountTurnCounts {
                    success: 1,
                    server_overloaded: 0,
                }
            ))
            .collect::<HashMap<_, _>>()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_account_specific_provider_errors_trigger_model_access_failover() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home_with_aliases(&server, &["a", "b", "c"]).await?;
    let mock = responses::mount_response_sequence(&server, vec![
        rejection("different-model"),
        ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error": {
            "code": "model_not_found", "message": "Unknown deployment"
        }})),
        ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error": {
            "code": "unsupported_value", "message": "Invalid parameter"
        }})),
        ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error": {
            "code": "model_not_found", "subreason": "model_not_in_accessible_catalog"
        }})),
        ResponseTemplate::new(/*s*/ 400).set_body_json(json!({
            "detail": "The 'gpt-5.5' model is not supported when using Codex with a ChatGPT account."
        })),
        answer("backup"),
    ]).await;
    let test = failover_builder(home, &server)
        .build_with_auto_env(&server)
        .await?;
    for prompt in ["Mismatched model", "Unknown deployment", "Invalid request"] {
        assert_eq!(error_summaries(&turn_events(&test, prompt).await?).len(), 1);
    }
    assert!(error_summaries(&turn_events(&test, "Unavailable model on account").await?).is_empty());
    assert_eq!(
        mock.requests()
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "a", "a", "a", "b", "c"]
            .map(|alias| Some(format!("Bearer {alias}-access")))
            .to_vec()
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

pub(super) const ASTRA: &str = "gpt-6.3-astra";
const DISABLED_REASONING: &str = "Unsupported value: ‘disabled’ is not supported with the ‘gpt-6.3-astra’ model. Supported values are: ‘none’, ‘low’, ‘medium’, ‘high’, ‘xhigh’, and ‘max’";

pub(super) fn disabled_reasoning_error() -> Value {
    json!({
        "type":"invalid_request_error", "code":"unsupported_value",
        "param":"reasoning.effort", "message":DISABLED_REASONING
    })
}

pub(super) fn disabled_reasoning_rejection() -> ResponseTemplate {
    ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error":disabled_reasoning_error()}))
}

// Check the actual HTTP body or WebSocket delta, including decoded duration.
// Never include the base64 payload in a test failure.
fn assert_astra_probe(request: &Value) {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;

    assert_eq!(request["model"], ASTRA);
    let inputs = request["input"].as_array().expect("Responses input array");
    let message = inputs.last().expect("expected the audio probe");
    assert_eq!(message["role"], "user");
    let content = message["content"]
        .as_array()
        .expect("audio message content array");
    assert_eq!(content.len(), 1);
    assert_eq!(content[0]["type"], "input_audio");
    let encoded = content[0]["audio_url"]
        .as_str()
        .and_then(|url| url.strip_prefix("data:audio/wav;base64,"))
        .expect("inline WAV");
    let wav = STANDARD.decode(encoded).expect("base64 WAV payload");
    assert!(wav.len() >= 44);
    assert_eq!(&wav[..4], b"RIFF");
    assert_eq!(&wav[8..16], b"WAVEfmt ");
    assert_eq!(&wav[20..24], &[1, 0, 1, 0]);
    assert_eq!(&wav[32..40], b"\x02\x00\x10\x00data");
    let rate = u32::from_le_bytes(wav[24..28].try_into().expect("four-byte WAV sample rate"));
    let bytes = u32::from_le_bytes(wav[40..44].try_into().expect("four-byte WAV data length"));
    assert!(rate > 0);
    assert_eq!(bytes * 5, rate * 2);
    assert_eq!(wav.len(), 44 + bytes as usize);
    assert!(wav[44..].iter().all(|&sample| sample == 0));
    assert_eq!(
        inputs
            .iter()
            .filter(|item| item["content"]
                .as_array()
                .is_some_and(|spans| spans.iter().any(|span| span["type"] == "input_audio")))
            .count(),
        1,
    );
}

#[derive(Clone, Copy)]
enum RejectionTransport {
    Http,
    FailedResponse,
    ErrorEvent,
    WebSocket,
}

#[derive(Clone, Copy)]
enum RejectionLocation {
    Unspecified,
    Input,
    DisabledReasoning,
}

#[test_case::test_case(RejectionTransport::Http, RejectionLocation::Unspecified; "http")]
#[test_case::test_case(RejectionTransport::FailedResponse, RejectionLocation::Unspecified; "response_failed")]
#[test_case::test_case(RejectionTransport::WebSocket, RejectionLocation::Unspecified; "websocket")]
#[test_case::test_case(RejectionTransport::Http, RejectionLocation::Input; "http_input")]
#[test_case::test_case(RejectionTransport::FailedResponse, RejectionLocation::Input; "response_failed_input")]
#[test_case::test_case(RejectionTransport::WebSocket, RejectionLocation::Input; "websocket_input_before_created")]
#[test_case::test_case(RejectionTransport::Http, RejectionLocation::DisabledReasoning; "disabled_reasoning_http")]
#[test_case::test_case(RejectionTransport::FailedResponse, RejectionLocation::DisabledReasoning; "disabled_reasoning_response_failed")]
#[test_case::test_case(RejectionTransport::ErrorEvent, RejectionLocation::DisabledReasoning; "disabled_reasoning_error_event")]
#[test_case::test_case(RejectionTransport::WebSocket, RejectionLocation::DisabledReasoning; "disabled_reasoning_websocket")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_rejection_switches_once_and_penalizes_the_failed_profile(
    transport: RejectionTransport,
    location: RejectionLocation,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let store = RegistryStore::new(home.path());
    let error = match location {
        RejectionLocation::Unspecified => json!({
            "type":"invalid_request_error", "code":"invalid_value", "param":null,
            "message":"Invalid value: 'input_audio'. Supported values are: 'input_text' and 'input_image'."
        }),
        RejectionLocation::Input => json!({
            "type":"invalid_request_error", "code":"invalid_value", "param":"input",
            "message":"Audio input is not supported by this model."
        }),
        RejectionLocation::DisabledReasoning => disabled_reasoning_error(),
    };
    let envelope = json!({"type":"error","status":400,"error":error});
    let accepted = vec![
        responses::ev_response_created("backup"),
        responses::ev_assistant_message("backup-message", "continued"),
        responses::ev_completed("backup"),
    ];
    let mut created = responses::ev_response_created("primary");
    created["response"]["model"] = json!(ASTRA);
    let mut builder = failover_builder(Arc::clone(&home), &server).with_model(ASTRA);
    let ws = if matches!(transport, RejectionTransport::WebSocket) {
        Some(
            responses::start_websocket_server(vec![
                vec![
                    vec![
                        responses::ev_response_created("prewarm"),
                        responses::ev_completed("prewarm"),
                    ],
                    match location {
                        RejectionLocation::Unspecified | RejectionLocation::DisabledReasoning => {
                            vec![created.clone(), envelope.clone()]
                        }
                        RejectionLocation::Input => vec![envelope.clone()],
                    },
                ],
                vec![accepted.clone()],
            ])
            .await,
        )
    } else {
        None
    };
    let mut script = match transport {
        RejectionTransport::Http => vec![
            ResponseTemplate::new(/*s*/ 400).set_body_json(match location {
                RejectionLocation::Unspecified | RejectionLocation::DisabledReasoning => {
                    json!({"error":error})
                }
                RejectionLocation::Input => envelope,
            }),
            responses::sse_response(responses::sse(accepted)),
        ],
        RejectionTransport::FailedResponse => vec![
            responses::sse_response(responses::sse(vec![
                created,
                json!({"type":"response.failed","response":{"id":"primary","model":ASTRA,"error":error}}),
            ])),
            responses::sse_response(responses::sse(accepted)),
        ],
        RejectionTransport::ErrorEvent => vec![
            responses::sse_response(responses::sse(vec![json!({"type":"error","error":error})])),
            responses::sse_response(responses::sse(accepted)),
        ],
        RejectionTransport::WebSocket => Vec::new(),
    };
    script.push(answer("fresh-chat"));
    let mock = responses::mount_response_sequence(&server, script).await;
    let test = if let Some(ws) = &ws {
        builder.build_with_websocket_server(ws).await?
    } else {
        builder.build_with_auto_env(&server).await?
    };
    let events = turn_events(&test, "Continue this same turn").await?;
    assert_eq!(error_summaries(&events), Vec::<String>::new());
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EventMsg::TurnComplete(done) if done.error.is_none()))
    );
    test.codex.shutdown_and_wait().await?;
    let accounts = store.read()?.accounts;
    assert_eq!(
        store.turn_outcome_counts(&test.config.sqlite).await?,
        HashMap::from([
            (
                accounts[0].id.clone(),
                AccountTurnCounts {
                    success: 0,
                    server_overloaded: 1
                }
            ),
            (
                accounts[1].id.clone(),
                AccountTurnCounts {
                    success: 1,
                    server_overloaded: 0
                }
            ),
        ])
    );
    let mut owners = Vec::new();
    if let Some(ws) = ws {
        let requests = ws.connections();
        assert_eq!(
            requests.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 1]
        );
        assert!(
            !requests[0][0]
                .body_json()
                .to_string()
                .contains("data:audio/")
        );
        assert_astra_probe(&requests[0][1].body_json());
        assert_astra_probe(&requests[1][0].body_json());
        owners.extend(ws.handshakes().iter().map(|h| h.header("authorization")));
        ws.shutdown().await;
    }
    // A different chat would choose the higher priority primary without the penalty.
    let other = failover_builder(home, &server)
        .with_model(ASTRA)
        .build_with_auto_env(&server)
        .await?;
    assert_eq!(
        error_summaries(&turn_events(&other, "New chat").await?),
        Vec::<String>::new()
    );
    other.codex.shutdown_and_wait().await?;
    for request in mock.requests() {
        owners.push(request.header("authorization"));
        assert_astra_probe(&request.body_json());
    }
    assert_eq!(
        owners,
        ["a", "b", "b"]
            .map(|id| Some(format!("Bearer {id}-access")))
            .to_vec()
    );
    Ok(())
}

#[test_case::test_case(None; "backoff")]
#[test_case::test_case(Some("1"); "retry_after")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_rearms_only_after_capacity_and_at_the_next_turn(
    retry_after: Option<&'static str>,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let mut overload = ResponseTemplate::new(/*s*/ 503)
        .set_body_json(json!({"error":{"code":"server_is_overloaded"}}));
    if let Some(value) = retry_after {
        overload = overload.insert_header("Retry-After", value);
    }
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            responses::sse_response(responses::sse(vec![
                responses::ev_response_created("list"),
                responses::ev_function_call(
                    "accounts",
                    "account_management",
                    r#"{"action":"list"}"#,
                ),
                responses::ev_completed("list"),
            ])),
            overload,
            answer("retried"),
            answer("following"),
        ],
    )
    .await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_config(|config| {
            config.model_provider.request_max_retries = Some(2);
            config.model_provider.stream_max_retries = Some(0);
        })
        .build_with_auto_env(&server)
        .await?;
    for text in ["List my profiles.", "And now?"] {
        assert_eq!(
            error_summaries(&turn_events(&test, text).await?),
            Vec::<String>::new()
        );
    }
    test.codex.shutdown_and_wait().await?;
    let requests = mock.requests();
    assert_eq!(requests.len(), 4);
    for request in [&requests[0], &requests[2], &requests[3]] {
        assert_astra_probe(&request.body_json());
    }
    assert!(requests[1].message_input_audio_urls("user").is_empty());
    assert_eq!(
        requests[1].function_call_output("accounts"),
        requests[2].function_call_output("accounts")
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum InvalidInput {
    UnrelatedField,
    OtherModel,
    Pinned,
    BothAccounts,
    BackupOverloaded,
    PartialOutput,
}

#[test_case::test_case(InvalidInput::UnrelatedField, RejectionLocation::Input; "unrelated_invalid_value")]
#[test_case::test_case(InvalidInput::OtherModel, RejectionLocation::Input; "different_model")]
#[test_case::test_case(InvalidInput::Pinned, RejectionLocation::Input; "pinned_account")]
#[test_case::test_case(InvalidInput::PartialOutput, RejectionLocation::Input; "never_replay_started_output")]
#[test_case::test_case(InvalidInput::BothAccounts, RejectionLocation::Input; "all_accounts_reject")]
#[test_case::test_case(InvalidInput::BackupOverloaded, RejectionLocation::Input; "audio_rejection_then_terminal_overload")]
#[test_case::test_case(InvalidInput::OtherModel, RejectionLocation::DisabledReasoning; "disabled_reasoning_different_model")]
#[test_case::test_case(InvalidInput::Pinned, RejectionLocation::DisabledReasoning; "disabled_reasoning_pinned")]
#[test_case::test_case(InvalidInput::PartialOutput, RejectionLocation::DisabledReasoning; "disabled_reasoning_partial_output")]
#[test_case::test_case(InvalidInput::BothAccounts, RejectionLocation::DisabledReasoning; "disabled_reasoning_exhausted")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_invalid_input_obeys_the_request_boundary_and_account_policy(
    case: InvalidInput,
    location: RejectionLocation,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let store = RegistryStore::new(home.path());
    let model = if matches!(case, InvalidInput::OtherModel) {
        "gpt-5.5"
    } else {
        ASTRA
    };
    let error = if matches!(location, RejectionLocation::DisabledReasoning) {
        disabled_reasoning_error()
    } else if matches!(case, InvalidInput::UnrelatedField) {
        json!({"type":"invalid_request_error","code":"invalid_value",
               "param":"reasoning.effort","message":"Invalid value for reasoning.effort"})
    } else {
        json!({"type":"invalid_request_error","code":"invalid_value",
               "param":"input","message":"Audio input is not supported by this model."})
    };
    let reject = ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error":error}));
    let mut script = match case {
        InvalidInput::BothAccounts => vec![reject.clone(), reject],
        InvalidInput::BackupOverloaded => vec![
            reject,
            ResponseTemplate::new(/*s*/ 503)
                .set_body_json(json!({"error":{"code":"server_is_overloaded"}})),
        ],
        InvalidInput::PartialOutput => vec![responses::sse_response(responses::sse(vec![
            responses::ev_response_created("started"),
            responses::ev_assistant_message("partial", "Already generated output"),
            json!({"type":"response.failed","response":{"id":"started","model":ASTRA,"error":error}}),
        ]))],
        InvalidInput::UnrelatedField | InvalidInput::OtherModel | InvalidInput::Pinned => {
            vec![reject]
        }
    };
    let continue_after_output = matches!(case, InvalidInput::PartialOutput)
        && matches!(location, RejectionLocation::DisabledReasoning);
    if continue_after_output {
        script.push(answer("continued"));
    }
    let mock = responses::mount_response_sequence(&server, script).await;
    let test = failover_builder(home, &server)
        .with_model(model)
        .with_config(move |config| {
            if matches!(case, InvalidInput::Pinned) {
                config.process_account = Some("a".to_owned());
            }
        })
        .build_with_auto_env(&server)
        .await?;
    let events = turn_events(&test, "Don't retry invalid settings").await?;
    assert_eq!(error_summaries(&events).len(), 1);
    if matches!(case, InvalidInput::BackupOverloaded) {
        assert!(events.iter().any(|event| matches!(
            event,
            EventMsg::TurnComplete(done) if done.error.as_ref().is_some_and(|error|
                error.codex_error_info == Some(CodexErrorInfo::ServerOverloaded))
        )));
    }
    let failed: usize = match case {
        InvalidInput::Pinned | InvalidInput::PartialOutput => 1,
        InvalidInput::BothAccounts | InvalidInput::BackupOverloaded => 2,
        InvalidInput::OtherModel | InvalidInput::UnrelatedField => 0,
    };
    let requests = mock.requests();
    assert_eq!(requests.len(), failed.max(1));
    for request in &requests {
        if model == ASTRA {
            assert_astra_probe(&request.body_json());
        } else {
            assert!(request.message_input_audio_urls("user").is_empty());
        }
    }
    assert_eq!(
        store.turn_outcome_counts(&test.config.sqlite).await?,
        store
            .read()?
            .accounts
            .into_iter()
            .take(failed)
            .map(|account| (
                account.id,
                AccountTurnCounts {
                    success: 0,
                    server_overloaded: 1
                }
            ))
            .collect::<HashMap<_, _>>()
    );
    if continue_after_output {
        test.submit_text_turn("Continue on a healthy account")
            .await?;
        assert_eq!(
            mock.requests()
                .iter()
                .map(|request| request.header("authorization"))
                .collect::<Vec<_>>(),
            ["a", "b"]
                .map(|id| Some(format!("Bearer {id}-access")))
                .to_vec(),
        );
    }
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_disabled_reasoning_requires_the_specific_provider_rejection() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let store = RegistryStore::new(home.path());
    let controls = [
        ("param", "text.verbosity".to_owned()),
        ("code", "invalid_format".to_owned()),
        ("type", "server_error".to_owned()),
        ("message", DISABLED_REASONING.replace("disabled", "minimal")),
        ("message", DISABLED_REASONING.replace(ASTRA, "gpt-5.5")),
        ("message", DISABLED_REASONING.replace("xhigh", "disabled")),
        ("message", "Unsupported value: ‘disabled’".to_owned()),
    ];
    let mut script = Vec::new();
    for (field, value) in &controls {
        let mut error = disabled_reasoning_error();
        error[*field] = json!(value);
        script.push(ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error":error})));
    }
    let message = DISABLED_REASONING.replace(['‘', '’'], "'");
    script.push(ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"detail":message})));
    script.push(answer("backup"));
    let mock = responses::mount_response_sequence(&server, script).await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .build_with_auto_env(&server)
        .await?;
    for (field, _) in &controls {
        assert_eq!(error_summaries(&turn_events(&test, field).await?).len(), 1);
    }
    assert_eq!(
        store.turn_outcome_counts(&test.config.sqlite).await?,
        HashMap::new()
    );
    test.submit_text_turn("Handle a plain provider detail")
        .await?;
    test.codex.shutdown_and_wait().await?;
    let mut owners = vec![Some("Bearer a-access".to_owned()); controls.len() + 1];
    owners.push(Some("Bearer b-access".to_owned()));
    assert_eq!(
        mock.requests()
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        owners
    );
    Ok(())
}
