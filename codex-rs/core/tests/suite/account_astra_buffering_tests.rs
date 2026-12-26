use super::model_access::ASTRA;
use super::model_access::answer;
use super::*;
use codex_account_registry::AccountTurnCounts;
use pretty_assertions::assert_eq;
use std::collections::HashMap;

const MARKER: &str = "x-codex-safety-buffering-enabled";

fn list_accounts(id: &str) -> Vec<Value> {
    vec![
        responses::ev_response_created(id),
        responses::ev_function_call(id, "account_management", r#"{"action":"list"}"#),
        responses::ev_completed(id),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_buffering_marker_blocks_unconfirmed_tools_and_text_before_delivery() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home_with_aliases(&server, &["a", "b", "c"]).await?;
    let store = RegistryStore::new(home.path());
    let mock = responses::mount_response_sequence(&server, vec![
        answer("no-history"),
        answer("disabled").insert_header(MARKER, "false"),
        responses::sse_response(responses::sse(list_accounts("list"))).insert_header(MARKER, "true"),
        responses::sse_response(responses::sse(vec![
            responses::ev_response_created("missing"),
            responses::ev_function_call("rename", "account_management", r#"{"action":"rename","account":"a","new_alias":"unwanted","expected_generation":1}"#),
            responses::ev_completed("missing"),
        ])),
        responses::sse_response(responses::sse(vec![
            responses::ev_response_created("false"),
            responses::ev_message_item_added("blocked", ""),
            responses::ev_output_text_delta("never display this delta"),
            responses::ev_assistant_message("blocked", "never display this message"),
            responses::ev_completed("false"),
        ])).insert_header(MARKER, "false"),
        answer("backup").insert_header(MARKER, "true"),
    ]).await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .build_with_auto_env(&server)
        .await?;
    for prompt in ["No earlier observation", "Still no positive observation"] {
        assert!(error_summaries(&turn_events(&test, prompt).await?).is_empty());
    }
    let events = turn_events(&test, "List my accounts and finish").await?;
    assert!(
        error_summaries(&events).is_empty(),
        "{:?}",
        error_summaries(&events)
    );
    assert!(!serde_json::to_string(&events)?.contains("never display"));
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EventMsg::TurnComplete(done)
        if done.last_agent_message.as_deref() == Some("continued")))
    );
    test.codex.shutdown_and_wait().await?;
    let requests = mock.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "a", "a", "a", "b", "c"]
            .map(|id| Some(format!("Bearer {id}-access")))
            .to_vec(),
    );
    assert_eq!(requests[3].input(), requests[4].input());
    assert_eq!(requests[4].input(), requests[5].input());
    assert_eq!(
        management_output(&requests[5], "list")["routedAccount"],
        "a"
    );
    let registry = store.read()?;
    assert_eq!(
        registry.generation, 1,
        "the rejected rename was not executed"
    );
    let accounts = registry.accounts;
    let health = codex_account_registry::AccountHealthStore::new(test.home.path());
    let now = chrono::Utc::now().timestamp();
    let mut measurements = Vec::new();
    for account in &accounts {
        let counts = health.summary(&account.id, now)?.lifetime;
        measurements.push((
            counts.requests,
            counts.buffering_true,
            counts.buffering_missing,
            counts.buffering_rejected,
            counts.overloads,
        ));
    }
    assert_eq!(
        measurements,
        vec![(4, 1, 3, 1, 0), (1, 0, 1, 1, 0), (1, 1, 0, 0, 0)]
    );
    assert_eq!(
        store.turn_outcome_counts(&test.config.sqlite).await?,
        HashMap::from([
            (
                accounts[0].id.clone(),
                AccountTurnCounts {
                    success: 2,
                    server_overloaded: 1
                }
            ),
            (
                accounts[1].id.clone(),
                AccountTurnCounts {
                    success: 0,
                    server_overloaded: 1
                }
            ),
            (
                accounts[2].id.clone(),
                AccountTurnCounts {
                    success: 1,
                    server_overloaded: 0
                }
            ),
        ])
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_buffering_marker_survives_restart_but_is_local_to_this_chat() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            answer("confirmed").insert_header(MARKER, "true"),
            answer("missing"),
            answer("backup").insert_header(MARKER, "true"),
            answer("another-chat"),
        ],
    )
    .await;
    let initial = failover_builder(Arc::clone(&home), &server)
        .with_model(ASTRA)
        .build_with_auto_env(&server)
        .await?;
    initial.submit_text_turn("Remember this response").await?;
    let resumed = failover_builder(Arc::clone(&home), &server)
        .with_model(ASTRA)
        .restart_with_auto_env(&server, &initial)
        .await?;
    assert!(error_summaries(&turn_events(&resumed, "Resume this work").await?).is_empty());
    resumed.codex.shutdown_and_wait().await?;
    let other = failover_builder(home, &server)
        .with_model(ASTRA)
        .build_with_auto_env(&server)
        .await?;
    assert!(error_summaries(&turn_events(&other, "New conversation").await?).is_empty());
    other.codex.shutdown_and_wait().await?;
    assert_eq!(
        mock.requests()
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "a", "b", "b"]
            .map(|id| Some(format!("Bearer {id}-access")))
            .to_vec(),
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_buffering_marker_is_per_websocket_generation_and_ignores_prewarm() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let probes = responses::start_mock_server().await;
    let home = failover_home(&probes).await?;
    let marker = json!({"type":"codex.response.metadata", "headers":{"X-Codex-Safety-Buffering-Enabled":"true"}});
    let mut confirmed = list_accounts("next");
    confirmed.insert(/*index*/ 1, marker.clone());
    let ws = responses::start_websocket_server_with_headers(vec![
        responses::WebSocketConnectionConfig {
            response_headers: vec![(MARKER.to_owned(), "true".to_owned())],
            accept_delay: None,
            close_after_requests: true,
            requests: vec![
                vec![
                    marker.clone(),
                    responses::ev_response_created("prewarm"),
                    responses::ev_completed("prewarm"),
                ],
                list_accounts("first"),
                confirmed,
                vec![
                    responses::ev_response_created("missing"),
                    responses::ev_assistant_message("blocked", "unexpected output"),
                    responses::ev_completed("missing"),
                ],
            ],
        },
        responses::WebSocketConnectionConfig {
            response_headers: vec![],
            accept_delay: None,
            close_after_requests: true,
            requests: vec![vec![
                marker,
                responses::ev_response_created("backup"),
                responses::ev_assistant_message("final", "continued"),
                responses::ev_completed("backup"),
            ]],
        },
    ])
    .await;
    let test = failover_builder(home, &probes)
        .with_model(ASTRA)
        .build_with_prewarmed_websocket(&ws)
        .await?;
    let events = turn_events(&test, "List twice and continue").await?;
    assert!(
        error_summaries(&events).is_empty(),
        "{:?}",
        error_summaries(&events)
    );
    assert!(!serde_json::to_string(&events)?.contains("unexpected output"));
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EventMsg::TurnComplete(done)
        if done.last_agent_message.as_deref() == Some("continued")))
    );
    test.codex.shutdown_and_wait().await?;
    assert_eq!(
        ws.connections().iter().map(Vec::len).collect::<Vec<_>>(),
        vec![4, 1]
    );
    assert_eq!(
        ws.handshakes()
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "b"]
            .map(|id| Some(format!("Bearer {id}-access")))
            .to_vec(),
    );
    ws.shutdown().await;
    Ok(())
}

#[test_case::test_case(Some("a"); "pinned")]
#[test_case::test_case(None; "exhausted")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_buffering_marker_respects_pins_and_waits_after_exhaustion(
    pin: Option<&'static str>,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let mut script = vec![
        answer("confirmed").insert_header(MARKER, "true"),
        responses::sse_response(responses::sse(vec![responses::ev_completed("missing")])),
    ];
    if pin.is_none() {
        script.push(answer("backup-without-marker"));
    }
    let expected = script.len();
    let mock = responses::mount_response_sequence(&server, script).await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_config(move |config| config.process_account = pin.map(str::to_owned))
        .build_with_auto_env(&server)
        .await?;
    test.submit_text_turn("Check this response").await?;
    if pin.is_none() {
        interrupt_after_all_accounts_rejected(&test, "Wait for an eligible account").await?;
    } else {
        let errors = error_summaries(&turn_events(&test, "No usable response").await?);
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("did not confirm safety buffering"));
    }
    assert_eq!(mock.requests().len(), expected);
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn astra_buffering_marker_needs_success_and_ignores_compaction() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let mock = responses::mount_response_sequence(&server, vec![
        responses::sse_response(responses::sse(vec![
            json!({"type":"response.failed","response":{"error":model_access::disabled_reasoning_error()}}),
        ])).insert_header(MARKER, "true"),
        answer("accepted-without-marker"),
        responses::sse_response(responses::sse(vec![
            responses::ev_assistant_message("seed", "Before compaction"),
            responses::ev_completed_with_tokens("seed", /*total_tokens*/ 200_000),
        ])).insert_header(MARKER, "true"),
        compaction_success("remote"),
        answer("continued").insert_header(MARKER, "true"),
        responses::sse_response(responses::sse(vec![
            responses::ev_response_created("failed"),
            json!({"type":"response.failed","response":{"error":{"code":"invalid_prompt","message":"Provider declined this prompt"}}}),
        ])),
    ]).await;
    let test = compaction_builder(home, &server, "remote")
        .with_model(ASTRA)
        .build_with_auto_env(&server)
        .await?;
    for prompt in [
        "Retry the failed generation",
        "Establish a baseline",
        "Compact this chat",
    ] {
        assert!(error_summaries(&turn_events(&test, prompt).await?).is_empty());
    }
    let errors = error_summaries(&turn_events(&test, "Keep the provider error").await?);
    assert_eq!(errors.len(), 1);
    assert!(
        errors[0].contains("Provider declined this prompt"),
        "{errors:?}"
    );
    test.codex.shutdown_and_wait().await?;
    assert_eq!(
        mock.requests()
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "b", "b", "b", "b", "b"]
            .map(|id| Some(format!("Bearer {id}-access")))
            .to_vec(),
    );
    Ok(())
}
