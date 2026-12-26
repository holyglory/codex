use super::*;
use codex_core::TurnInputRequest;
use codex_core::UsageWorkAction;
use codex_protocol::protocol::CodexErrorInfo;
use codex_protocol::protocol::EventMsg;
use codex_protocol::user_input::UserInput;
use codex_usage::TimeRange;
use codex_usage::UsageFilter;
use codex_usage::UsageReader;
use codex_usage::WorkBindingTransition;
use codex_usage::WorkBindingUpdate;
use core_test_support::test_codex::TestCodex;
use core_test_support::test_codex::TestCodexBuilder;
use core_test_support::wait_for_event;
use pretty_assertions::assert_eq;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use tempfile::TempDir;
use wiremock::MockServer;

async fn failover_home(server: &MockServer) -> Result<Arc<TempDir>> {
    failover_home_with_aliases(server, &["a", "b"]).await
}

async fn failover_home_with_aliases(server: &MockServer, aliases: &[&str]) -> Result<Arc<TempDir>> {
    let home = Arc::new(tempfile::tempdir()?);
    seed_profiles_with_aliases(home.path(), AuthMode::Chatgpt, aliases)?;
    RegistryStore::new(home.path()).compare_and_swap(
        /*expected_generation*/ 0,
        |registry| {
            registry.auto_selection.enabled = true;
            for (index, account) in registry.accounts.iter_mut().enumerate() {
                account.priority = 2000 - index as u32;
            }
        },
    )?;
    for alias in aliases {
        mount_available_quota(server, alias).await;
    }
    Ok(home)
}

async fn mount_available_quota(server: &MockServer, alias: &str) {
    Mock::given(method("GET"))
        .and(path("/backend-api/wham/usage"))
        .and(header("chatgpt-account-id", format!("{alias}-workspace")))
        .respond_with(ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
            "plan_type": "pro", "rate_limit": {
                "allowed": true, "limit_reached": false,
                "primary_window": {"used_percent": 0, "limit_window_seconds": 18000,
                    "reset_after_seconds": 3600, "reset_at": 2000000000},
                "secondary_window": {"used_percent": 10, "limit_window_seconds": 604800,
                    "reset_after_seconds": 3600, "reset_at": 2000000000}
            }
        })))
        .mount(server)
        .await;
}

fn failover_builder(home: Arc<TempDir>, server: &MockServer) -> TestCodexBuilder {
    let backend = format!("{}/backend-api", server.uri());
    test_codex()
        .with_home(home)
        .with_auth(CodexAuth::from_api_key("legacy"))
        .with_config(move |config| {
            config.cli_auth_credentials_store_mode = AuthCredentialsStoreMode::File;
            config.chatgpt_base_url = backend;
            // These fixtures script real chat dispatches. Cases that exercise
            // the independent diagnostic opt in after this shared setup.
            config.account_routing.wav_diagnostic = false;
            config.model_provider.request_max_retries = Some(0);
            config.model_provider.stream_max_retries = Some(0);
            config
                .features
                .disable(Feature::UseAgentIdentity)
                .expect("disable agent identity");
        })
}

fn usage_error() -> Value {
    json!({"type": "usage_limit_reached", "plan_type": "pro",
        "resets_at": 2000000000, "limit_window_minutes": 10080})
}

fn usage_rejection() -> ResponseTemplate {
    ResponseTemplate::new(/*s*/ 429).set_body_json(json!({"error": usage_error()}))
}

async fn turn_events(test: &TestCodex, prompt: &str) -> Result<Vec<EventMsg>> {
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: prompt.to_string(),
            text_elements: Vec::new(),
        }]))
        .await?;
    let mut events = Vec::new();
    wait_for_event(&test.codex, |event| {
        events.push(event.clone());
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    Ok(events)
}

// Once every eligible account has a temporary penalty the turn waits for
// expiry. Interrupt it after the last failure is durably recorded.
async fn interrupt_after_all_accounts_rejected(test: &TestCodex, prompt: &str) -> Result<()> {
    let store = RegistryStore::new(test.home.path());
    let expected = store.read()?.accounts.len();
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: prompt.to_owned(),
            text_elements: Vec::new(),
        }]))
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let counts = store.turn_outcome_counts(&test.config.sqlite).await?;
            if counts
                .values()
                .filter(|row| row.server_overloaded > 0)
                .count()
                == expected
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    test.codex
        .submit(codex_protocol::protocol::Op::Interrupt)
        .await?;
    wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnAborted(_))
    })
    .await;
    Ok(())
}

fn error_summaries(events: &[EventMsg]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| {
            let EventMsg::Error(error) = event else {
                return None;
            };
            let message = error.message.chars().take(/*n*/ 240).collect::<String>();
            Some(format!("{:?}: {message}", error.codex_error_info))
        })
        .take(/*n*/ 4)
        .collect()
}

async fn declare_failover_work(test: &TestCodex) -> Result<WorkBindingTransition> {
    let thread_id = test.session_configured.thread_id;
    let receipt = test
        .thread_manager
        .usage_work(
            thread_id,
            UsageWorkAction::Set {
                native_project_id: "failover-fixture-project".into(),
                workstream_id: Some("weekly-limit-workstream".into()),
                outcome_id: Some("continue-existing-job".into()),
                expected_revision: 0,
            },
        )
        .await
        .map_err(anyhow::Error::msg)?;
    assert_eq!(receipt.revision, 1);
    let transition = receipt.transition.expect("persisted work declaration");
    assert_eq!(
        transition.update,
        WorkBindingUpdate {
            version: 1,
            native_project_id: Some("failover-fixture-project".into()),
            thread_id: thread_id.to_string(),
            workstream_id: Some("weekly-limit-workstream".into()),
            outcome_id: Some("continue-existing-job".into()),
            transition_sequence: 1,
            source: "agent_declared".into(),
            authority: "agent_declared".into(),
        }
    );
    Ok(transition)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ExpectedWorkUsage {
    model_requests: u64,
    tools: u64,
    retries: u64,
    provider_total_tokens: u64,
    missing_provider_totals: u64,
}

fn assert_failover_work_usage(
    test: &TestCodex,
    transition: &WorkBindingTransition,
    expected_accounts: &[ExpectedWorkUsage],
) -> Result<()> {
    assert_eq!(
        codex_usage::read_work_binding_transitions(test.home.path())?,
        vec![transition.clone()],
        "retries, account changes and compaction must not redeclare the job"
    );
    let ended_at_ms: i64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis()
        .try_into()?;
    let range = TimeRange::from_millis(transition.captured_at_ms, ended_at_ms.saturating_add(1))?;
    let reader = UsageReader::open(test.home.path())?;
    assert_eq!(reader.pending_entries(), 0);
    let accounts = RegistryStore::new(test.home.path()).read()?.accounts;
    assert_eq!(accounts.len(), expected_accounts.len());
    let total = expected_accounts
        .iter()
        .fold(ExpectedWorkUsage::default(), |sum, account| {
            ExpectedWorkUsage {
                model_requests: sum.model_requests + account.model_requests,
                tools: sum.tools + account.tools,
                retries: sum.retries + account.retries,
                provider_total_tokens: sum.provider_total_tokens + account.provider_total_tokens,
                missing_provider_totals: sum.missing_provider_totals
                    + account.missing_provider_totals,
            }
        });
    let filters = std::iter::once((None, total)).chain(
        accounts
            .iter()
            .zip(expected_accounts)
            .map(|(account, expected)| (Some(account.id.to_string()), *expected)),
    );
    for (account_id, expected) in filters {
        let filter = UsageFilter {
            account_id,
            thread_id: Some(test.session_configured.thread_id.to_string()),
            ..UsageFilter::default()
        };
        let report = reader.performance_review(range, &filter)?;
        let tokens = report["tokens"]
            .as_array()
            .expect("token categories")
            .iter()
            .find(|row| row["category"] == "total_tokens")
            .expect("provider total category");
        assert_eq!(
            (
                &report["counts"]["model_requests"],
                &report["counts"]["tools"],
                &report["links"]["retryOperations"],
                &tokens["measuredTokens"],
                &report["coverage"]["modelRequestsWithoutProviderTotal"],
            ),
            (
                &json!(expected.model_requests),
                &json!(expected.tools),
                &json!(expected.retries),
                &json!(expected.provider_total_tokens),
                &json!(expected.missing_provider_totals),
            ),
            "account {:?}",
            filter.account_id
        );
        let rows = report["outcomes"]["rows"].as_array().expect("outcome rows");
        assert_eq!(rows.len(), 1, "account {:?}", filter.account_id);
        let row = &rows[0];
        assert_eq!(
            json!({
                "nativeProjectId": row["nativeProjectId"],
                "workstreamId": row["workstreamId"],
                "outcomeId": row["outcomeId"],
                "operations": row["effort"]["operations"],
                "retryOperations": row["effort"]["retryOperations"],
                "providerTotalTokens": row["effort"]["providerTotalTokens"]["measured"],
            }),
            json!({
                "nativeProjectId": "failover-fixture-project",
                "workstreamId": "weekly-limit-workstream",
                "outcomeId": "continue-existing-job",
                "operations": expected.model_requests + expected.tools,
                "retryOperations": expected.retries,
                "providerTotalTokens": expected.provider_total_tokens,
            }),
            "account {:?}",
            filter.account_id
        );
        assert_eq!(report["outcomes"]["totalRows"], 1);
        assert_eq!(report["outcomes"]["attributed"], row["effort"]);
        assert_eq!(
            report["workBindings"]["boundOperations"],
            expected.model_requests + expected.tools
        );
        assert_eq!(report["outcomes"]["unattributed"]["operations"], 0);
        assert_eq!(
            report["outcomes"]["unattributed"]["providerTotalTokens"]["measured"],
            0
        );
        // Rejected-response usage remains unknown. Captured lifecycle intervals
        // independently establish this single attributed outcome's time unions.
        assert_eq!(report["outcomes"]["coverage"], "partial");
        assert!(row["effort"]["providerTotalTokens"]["exact"].is_null());
        assert_eq!(row["effort"]["activeAgentMs"], report["timing"]["activeMs"]);
        assert_eq!(
            row["effort"]["elapsedExecutionMs"],
            report["timing"]["elapsedMs"]
        );
    }
    Ok(())
}

fn compaction_builder(
    home: Arc<TempDir>,
    server: &MockServer,
    backend: &'static str,
) -> TestCodexBuilder {
    failover_builder(home, server).with_config(move |config| {
        config.model_provider.name = if backend == "remote" {
            "OpenAI"
        } else {
            "OpenAI (test)"
        }
        .into();
        config.model_auto_compact_token_limit = Some(100_000);
        config.model_post_turn_compact_threshold_percent = 0;
        config
            .features
            .disable(Feature::AsyncCompaction)
            .expect("disable speculative compaction");
    })
}

fn compaction_success(backend: &str) -> ResponseTemplate {
    let output = if backend == "remote" {
        json!({"type":"response.output_item.done", "item":{
            "type":"compaction", "encrypted_content":"retained history"}})
    } else {
        responses::ev_assistant_message("summary", "Retained history")
    };
    responses::sse_response(responses::sse(vec![
        output,
        responses::ev_completed("compact"),
    ]))
}

#[test_case::test_case(usage_rejection(), "gpt-5.5"; "usage_limit")]
#[test_case::test_case(model_access::rejection("gpt-5.5"), "gpt-5.5"; "model_access")]
#[test_case::test_case(model_access::disabled_reasoning_rejection(), model_access::ASTRA; "disabled_reasoning")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_compaction_and_following_sampling_can_switch_accounts_in_the_same_turn(
    rejection: ResponseTemplate,
    model: &str,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    for backend in ["local", "remote"] {
        let server = responses::start_mock_server().await;
        let home = failover_home_with_aliases(&server, &["a", "b", "c"]).await?;
        let mock = responses::mount_response_sequence(
            &server,
            vec![
                responses::sse_response(responses::sse(vec![
                    responses::ev_assistant_message("seed", "Before compaction"),
                    responses::ev_completed_with_tokens("seed", /*total_tokens*/ 200_000),
                ])),
                rejection.clone(),
                compaction_success(backend),
                rejection.clone(),
                responses::sse_response(responses::sse(vec![
                    responses::ev_function_call(
                        "list",
                        "account_management",
                        "{\"action\":\"list\"}",
                    ),
                    responses::ev_completed_with_tokens("listed", /*total_tokens*/ 13),
                ])),
                responses::sse_response(responses::sse(vec![
                    responses::ev_assistant_message("done", "Continued the same work"),
                    responses::ev_completed_with_tokens("done", /*total_tokens*/ 17),
                ])),
            ],
        )
        .await;
        let test = compaction_builder(Arc::clone(&home), &server, backend)
            .with_model(model)
            .build_with_auto_env(&server)
            .await?;
        let binding = declare_failover_work(&test).await?;
        turn_events(&test, "Keep this history").await?;
        let events = turn_events(&test, "Preserve this pending input and finish").await?;
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, EventMsg::Error(_))),
            "{backend}: {:?}",
            error_summaries(&events)
        );
        let requests = mock.requests();
        assert_eq!(requests.len(), 6, "{backend}");
        assert_eq!(
            requests[1].input(),
            requests[2].input(),
            "compaction request must be unchanged"
        );
        assert_eq!(
            requests[3].input(),
            requests[4].input(),
            "sampling input must be unchanged"
        );
        assert!(requests[3].body_contains_text("Preserve this pending input and finish"));
        assert_eq!(
            management_output(&requests[5], "list")["routedAccount"],
            "c"
        );
        assert_eq!(
            requests
                .iter()
                .map(|request| request.header("authorization"))
                .collect::<Vec<_>>(),
            ["a", "a", "b", "b", "c", "c"]
                .map(|alias| Some(format!("Bearer {alias}-access")))
                .to_vec()
        );
        test.codex.shutdown_and_wait().await?;
        let records = codex_usage::UsageJournal::new(
            home.path()
                .join(codex_usage::USAGE_DIRECTORY_NAME)
                .join("events.jsonl"),
        )
        .records()?;
        let attempts = records
            .iter()
            .filter(|record| record.event.as_deref() == Some("model_request_started"))
            .collect::<Vec<_>>();
        assert_eq!(attempts.len(), 6);
        assert_eq!(
            (
                &attempts[2].retry_of_operation_id,
                &attempts[4].retry_of_operation_id
            ),
            (&attempts[1].operation_id, &attempts[3].operation_id)
        );
        assert_failover_work_usage(
            &test,
            &binding,
            &[
                ExpectedWorkUsage {
                    model_requests: 2,
                    tools: 0,
                    retries: 0,
                    provider_total_tokens: 200_000,
                    missing_provider_totals: 1,
                },
                ExpectedWorkUsage {
                    model_requests: 2,
                    tools: 0,
                    retries: 1,
                    provider_total_tokens: 0,
                    missing_provider_totals: 1,
                },
                ExpectedWorkUsage {
                    model_requests: 2,
                    tools: 1,
                    retries: 1,
                    provider_total_tokens: 30,
                    missing_provider_totals: 0,
                },
            ],
        )?;
    }
    Ok(())
}

#[test_case::test_case("local", usage_rejection(), "gpt-5.5"; "local compaction")]
#[test_case::test_case("remote", usage_rejection(), "gpt-5.5"; "remote compaction")]
#[test_case::test_case("local", model_access::disabled_reasoning_rejection(), model_access::ASTRA; "local_disabled_reasoning")]
#[test_case::test_case("remote", model_access::disabled_reasoning_rejection(), model_access::ASTRA; "remote_disabled_reasoning")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_compaction_failover_preserves_completed_tools_and_rebuilds_tool_auth(
    backend: &'static str,
    rejection: ResponseTemplate,
    model: &str,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    Mock::given(method("POST")).and(path("/v1/images/generations"))
        .and(header("authorization", "Bearer b-access"))
        .and(header("chatgpt-account-id", "b-workspace"))
        .respond_with(ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
            "created":1, "data":[{"b64_json":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg=="}]
        }))).expect(/*r*/ 1).mount(&server).await;
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            responses::sse_response(responses::sse(vec![
            responses::ev_function_call("rename", "account_management", &json!({
                "action":"rename", "account":"a", "new_alias":"active", "expected_generation":1
            }).to_string()),
            responses::ev_completed_with_tokens("renamed", /*total_tokens*/ 200_000),
        ])),
            rejection,
            compaction_success(backend),
            responses::sse_response(responses::sse(vec![
                responses::ev_function_call_with_namespace(
                    "image",
                    "image_gen",
                    "imagegen",
                    "{\"prompt\":\"paint a blue whale\"}",
                ),
                responses::ev_completed_with_tokens("image", /*total_tokens*/ 23),
            ])),
            responses::sse_response(responses::sse(vec![
                responses::ev_assistant_message("done", "Finished"),
                responses::ev_completed_with_tokens("done", /*total_tokens*/ 29),
            ])),
        ],
    )
    .await;
    let mut extensions =
        codex_extension_api::ExtensionRegistryBuilder::<codex_core::config::Config>::new();
    codex_image_generation_extension::install(
        &mut extensions,
        codex_core::test_support::auth_manager_from_auth(CodexAuth::from_api_key("legacy")),
        |_config| None,
    );
    let test = compaction_builder(Arc::clone(&home), &server, backend)
        .with_model(model)
        .with_extensions(Arc::new(extensions.build()))
        .build_with_auto_env(&server)
        .await?;
    let binding = declare_failover_work(&test).await?;
    let events = turn_events(&test, "Rename my profile, create an image, and finish").await?;
    let request_owners = mock
        .requests()
        .iter()
        .map(|request| request.header("authorization"))
        .collect::<Vec<_>>();
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventMsg::Error(_))),
        "{backend}: {:?}; request owners: {request_owners:?}",
        error_summaries(&events)
    );
    let requests = mock.requests();
    assert_eq!(requests.len(), 5, "{backend}");
    assert_eq!(requests[1].input(), requests[2].input());
    assert_eq!(RegistryStore::new(home.path()).read()?.generation, 2);
    assert_eq!(
        requests
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "a", "b", "b", "b"]
            .map(|alias| Some(format!("Bearer {alias}-access")))
            .to_vec()
    );
    server.verify().await;
    test.codex.shutdown_and_wait().await?;
    assert_failover_work_usage(
        &test,
        &binding,
        &[
            ExpectedWorkUsage {
                model_requests: 2,
                tools: 1,
                retries: 0,
                provider_total_tokens: 200_000,
                missing_provider_totals: 1,
            },
            ExpectedWorkUsage {
                model_requests: 3,
                tools: 1,
                retries: 1,
                provider_total_tokens: 52,
                missing_provider_totals: 0,
            },
        ],
    )?;
    Ok(())
}

#[test_case::test_case(false; "saved replacement remains assigned after the primary recovers")]
#[test_case::test_case(true; "exhausted primary keeps backup")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restarted_chat_verifies_the_profile_selected_by_usage_failover(
    primary_exhausted: bool,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            usage_rejection(),
            responses::sse_response(responses::sse(vec![
                responses::ev_assistant_message("initial", "Using the backup account"),
                responses::ev_completed("initial"),
            ])),
            responses::sse_response(responses::sse(vec![
                responses::ev_assistant_message("resumed", "Continued the same chat"),
                responses::ev_completed("resumed"),
            ])),
        ],
    )
    .await;
    let mut builder = failover_builder(home, &server);
    let initial = builder.build_with_auto_env(&server).await?;
    let events = turn_events(&initial, "Start a chat").await?;
    assert!(
        error_summaries(&events).is_empty(),
        "{:?}",
        error_summaries(&events)
    );

    if primary_exhausted {
        Mock::given(method("GET"))
            .and(path("/backend-api/wham/usage"))
            .and(header("chatgpt-account-id", "a-workspace"))
            .respond_with(ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
                "plan_type": "pro", "rate_limit": {
                    "allowed": false, "limit_reached": true,
                    "primary_window": {"used_percent": 100, "limit_window_seconds": 604800,
                        "reset_after_seconds": 3600, "reset_at": 2000000000}
                }
            })))
            .with_priority(/*p*/ 1)
            .mount(&server)
            .await;
    }
    let requests_before_restart = server
        .received_requests()
        .await
        .expect("recorded mock requests")
        .len();
    // The restart needs its own config mutator to point profile capacity probes at the mock.
    let resumed = failover_builder(Arc::clone(&initial.home), &server)
        .restart_with_auto_env(&server, &initial)
        .await?;
    let events = turn_events(&resumed, "Continue this chat").await?;
    assert!(
        error_summaries(&events).is_empty(),
        "{:?}",
        error_summaries(&events)
    );
    assert!(
        server
            .received_requests()
            .await
            .expect("recorded mock requests")
            .iter()
            .skip(requests_before_restart)
            .any(|request| {
                request.url.path() == "/backend-api/wham/usage"
                    && request
                        .headers
                        .get("chatgpt-account-id")
                        .is_some_and(|account| account == "b-workspace")
            }),
        "the restarted chat should verify capacity on its saved profile"
    );
    let requests = mock.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "b", "b"]
            .map(|alias| Some(format!("Bearer {alias}-access")))
            .to_vec(),
    );
    Ok(())
}

#[test_case::test_case(usage_rejection(), "gpt-5.5"; "usage_limit")]
#[test_case::test_case(model_access::disabled_reasoning_rejection(), model_access::ASTRA; "disabled_reasoning")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_turn_compaction_failover_preserves_the_completed_answer_and_next_turn(
    rejection: ResponseTemplate,
    model: &str,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    for backend in ["local", "remote"] {
        let server = responses::start_mock_server().await;
        let home = failover_home(&server).await?;
        let mock = responses::mount_response_sequence(
            &server,
            vec![
                responses::sse_response(responses::sse(vec![
                    responses::ev_assistant_message("answer", "Completed answer"),
                    responses::ev_completed_with_tokens("answer", /*total_tokens*/ 200_000),
                ])),
                rejection.clone(),
                compaction_success(backend),
                responses::sse_response(responses::sse(vec![
                    responses::ev_assistant_message("next", "Work continued"),
                    responses::ev_completed_with_tokens("next", /*total_tokens*/ 31),
                ])),
            ],
        )
        .await;
        let test = compaction_builder(home, &server, backend)
            .with_model(model)
            .with_config(|config| {
                config.model_auto_compact_token_limit = Some(100_000);
                config.model_post_turn_compact_threshold_percent = 1;
            })
            .build_with_auto_env(&server)
            .await?;
        let binding = declare_failover_work(&test).await?;
        let events = turn_events(
            &test,
            "Finish this answer, then keep the conversation available",
        )
        .await?;
        assert!(events.iter().any(|event| matches!(event, EventMsg::TurnComplete(completed)
            if completed.error.is_none() && completed.last_agent_message.as_deref() == Some("Completed answer"))),
            "{backend}: {:?}", error_summaries(&events));
        if model == model_access::ASTRA {
            let store = RegistryStore::new(test.home.path());
            let rejected = store.read()?.accounts[0].id.clone();
            assert_eq!(
                store.turn_outcome_counts(&test.config.sqlite).await?,
                std::collections::HashMap::from([(
                    rejected,
                    codex_account_registry::AccountTurnCounts {
                        success: 0,
                        server_overloaded: 1,
                    }
                )])
            );
        }
        let events = turn_events(&test, "Continue this chat").await?;
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, EventMsg::Error(_))),
            "{backend}: {:?}",
            error_summaries(&events)
        );
        let requests = mock.requests();
        assert_eq!(requests.len(), 4, "{backend}");
        assert_eq!(requests[1].input(), requests[2].input());
        assert_eq!(
            requests
                .iter()
                .map(|request| request.header("authorization"))
                .collect::<Vec<_>>(),
            ["a", "a", "b", "b"]
                .map(|alias| Some(format!("Bearer {alias}-access")))
                .to_vec()
        );
        test.codex.shutdown_and_wait().await?;
        assert_failover_work_usage(
            &test,
            &binding,
            &[
                ExpectedWorkUsage {
                    model_requests: 2,
                    tools: 0,
                    retries: 0,
                    provider_total_tokens: 200_000,
                    missing_provider_totals: 1,
                },
                ExpectedWorkUsage {
                    model_requests: 2,
                    tools: 0,
                    retries: 1,
                    provider_total_tokens: 31,
                    missing_provider_totals: 0,
                },
            ],
        )?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_compaction_refuses_started_responses_pins_and_unavailable_backups() -> Result<()>
{
    core_test_support::skip_if_no_network!(Ok(()));
    for backend in ["local", "remote"] {
        for case in [
            "started",
            "pinned",
            "unknown",
            "exhausted",
            "manual",
            "manual_overload",
        ] {
            let server = responses::start_mock_server().await;
            let home = failover_home(&server).await?;
            if case == "unknown" {
                Mock::given(method("GET"))
                    .and(path("/backend-api/wham/usage"))
                    .and(header("chatgpt-account-id", "b-workspace"))
                    .respond_with(ResponseTemplate::new(/*s*/ 503))
                    .with_priority(/*p*/ 1)
                    .mount(&server)
                    .await;
            }
            let mut script = vec![responses::sse_response(responses::sse(vec![
                responses::ev_assistant_message("seed", "Before compaction"),
                responses::ev_completed_with_tokens("seed", /*total_tokens*/ 200_000),
            ]))];
            if case == "started" {
                script.push(responses::sse_response(responses::sse(vec![
                    responses::ev_response_created("partial"),
                ])));
            }
            script.push(if case == "manual_overload" {
                ResponseTemplate::new(/*s*/ 503)
                    .insert_header("Retry-After", "101")
                    .set_body_json(json!({"error":{"code":"server_is_overloaded"}}))
            } else {
                usage_rejection()
            });
            if case == "exhausted" {
                script.push(usage_rejection());
            }
            let mock = responses::mount_response_sequence(&server, script).await;
            let test = compaction_builder(home, &server, backend)
                .with_config(move |config| {
                    if case == "pinned" {
                        config.process_account = Some("a".into());
                    }
                    if case == "started" {
                        config.model_provider.stream_max_retries = Some(1);
                    }
                })
                .build_with_auto_env(&server)
                .await?;
            turn_events(&test, "Seed the compacted history").await?;
            let events = if matches!(case, "manual" | "manual_overload") {
                test.codex
                    .submit(codex_protocol::protocol::Op::Compact)
                    .await?;
                let mut events = Vec::new();
                wait_for_event(&test.codex, |event| {
                    events.push(event.clone());
                    matches!(event, EventMsg::TurnComplete(_))
                })
                .await;
                events
            } else {
                let events = turn_events(&test, "Keep this pending input after rejection").await?;
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| matches!(event, EventMsg::UserMessage(message)
                    if message.message == "Keep this pending input after rejection"))
                        .count(),
                    1
                );
                events
            };
            let expected_error = if case == "manual_overload" {
                // A manual compact cannot move the chat. The rejected request
                // still affects account health for subsequent automatic routing.
                let primary = RegistryStore::new(test.home.path()).read()?.accounts[0]
                    .id
                    .clone();
                let penalties = codex_login::account_penalties(
                    test.home.path(),
                    chrono::Utc::now().timestamp(),
                )?;
                assert_eq!(
                    penalties
                        .get(&primary)
                        .and_then(|entries| entries.first())
                        .map(|entry| entry.reason.as_str()),
                    Some("long_overload"),
                    "{backend}/{case}"
                );
                codex_protocol::protocol::CodexErrorInfo::ServerOverloaded
            } else {
                codex_protocol::protocol::CodexErrorInfo::UsageLimitExceeded
            };
            assert!(
                events
                    .iter()
                    .any(|event| matches!(event, EventMsg::Error(error)
                if error.codex_error_info.as_ref() == Some(&expected_error))),
                "{backend}/{case}: {:?}",
                error_summaries(&events)
            );
            let expected = match case {
                "started" => vec!["a", "a", "a"],
                "exhausted" => vec!["a", "a", "b"],
                _ => vec!["a", "a"],
            };
            assert_eq!(
                mock.requests()
                    .iter()
                    .map(|request| request.header("authorization"))
                    .collect::<Vec<_>>(),
                expected
                    .iter()
                    .map(|alias| Some(format!("Bearer {alias}-access")))
                    .collect::<Vec<_>>(),
                "{backend}/{case}"
            );
            test.codex.shutdown_and_wait().await?;
        }
    }
    Ok(())
}

#[test_case::test_case(usage_rejection(), "gpt-5.5"; "usage_limit")]
#[test_case::test_case(model_access::rejection("gpt-5.5"), "gpt-5.5"; "model_access")]
#[test_case::test_case(model_access::disabled_reasoning_rejection(), model_access::ASTRA; "disabled_reasoning")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_failover_keeps_completed_tools_and_usage_lineage(
    rejection: ResponseTemplate,
    model: &str,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let accounts = RegistryStore::new(home.path()).read()?.accounts;
    let mut script =
        vec![
            responses::sse_response(responses::sse(vec![
            responses::ev_response_created("tool"),
            responses::ev_function_call("rename", "account_management", &json!({
                "action":"rename", "account":"a", "new_alias":"active", "expected_generation":1
            }).to_string()),
            responses::ev_completed_with_tokens("tool", /*total_tokens*/ 11),
        ])),
            rejection,
            responses::sse_response(responses::sse(vec![
                responses::ev_response_created("backup-tool"),
                responses::ev_function_call("list", "account_management", "{\"action\":\"list\"}"),
                responses::ev_completed_with_tokens("backup-tool", /*total_tokens*/ 13),
            ])),
        ];
    for (id, total_tokens) in [("done", 17), ("next", 19)] {
        script.push(responses::sse_response(responses::sse(vec![
            responses::ev_response_created(id),
            responses::ev_assistant_message(id, "continued"),
            responses::ev_completed_with_tokens(id, total_tokens),
        ])));
    }
    let mock = responses::mount_response_sequence(&server, script).await;
    let test = failover_builder(Arc::clone(&home), &server)
        .with_model(model)
        .build_with_auto_env(&server)
        .await?;
    let binding = declare_failover_work(&test).await?;
    let events = turn_events(&test, "Rename my first profile, then finish the work").await?;
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventMsg::Error(_))),
        "unexpected turn errors: {:?}",
        error_summaries(&events)
    );
    let requests = mock.requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[1].input(), requests[2].input());
    if model == model_access::ASTRA {
        assert!(requests[1].message_input_audio_urls("user").is_empty());
        assert_eq!(
            requests[1].body_json()["reasoning"],
            requests[2].body_json()["reasoning"]
        );
    }
    assert_eq!(
        management_output(&requests[3], "list")["routedAccount"],
        "b"
    );
    let registry = RegistryStore::new(home.path()).read()?;
    assert_eq!(registry.generation, 2);
    assert_eq!(registry.accounts[0].alias.as_str(), "active");
    let events = turn_events(&test, "Keep using the available profile").await?;
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EventMsg::Error(_))),
        "unexpected next-turn errors: {:?}",
        error_summaries(&events)
    );
    assert_eq!(
        mock.requests()
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "a", "b", "b", "b"]
            .map(|alias| Some(format!("Bearer {alias}-access")))
            .to_vec()
    );
    test.codex.shutdown_and_wait().await?;
    let records = codex_usage::UsageJournal::new(
        home.path()
            .join(codex_usage::USAGE_DIRECTORY_NAME)
            .join("events.jsonl"),
    )
    .records()?;
    let attempts = records
        .iter()
        .filter(|record| record.event.as_deref() == Some("model_request_started"))
        .collect::<Vec<_>>();
    assert_eq!(
        attempts
            .iter()
            .map(|record| record.account_id.clone())
            .collect::<Vec<_>>(),
        [0, 0, 1, 1, 1]
            .map(|index| Some(accounts[index].id.to_string()))
            .to_vec()
    );
    assert_eq!(
        (
            &attempts[1].turn_id,
            &attempts[2].turn_id,
            &attempts[2].retry_of_operation_id
        ),
        (
            &attempts[0].turn_id,
            &attempts[0].turn_id,
            &attempts[1].operation_id
        )
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| record.event.as_deref() == Some("turn_finished"))
            .count(),
        2
    );
    assert_failover_work_usage(
        &test,
        &binding,
        &[
            ExpectedWorkUsage {
                model_requests: 2,
                tools: 1,
                retries: 0,
                provider_total_tokens: 11,
                missing_provider_totals: 1,
            },
            ExpectedWorkUsage {
                model_requests: 3,
                tools: 1,
                retries: 1,
                provider_total_tokens: 49,
                missing_provider_totals: 0,
            },
        ],
    )?;
    Ok(())
}

#[test_case::test_case(usage_rejection(), CodexErrorInfo::UsageLimitExceeded; "usage_limit")]
#[test_case::test_case(model_access::rejection("gpt-5.5"), CodexErrorInfo::ModelNotFound; "model_access")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_failover_respects_pins_manual_external_unknown_and_exhausted_profiles(
    rejection: ResponseTemplate,
    expected_error: CodexErrorInfo,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    for case in [
        "pinned",
        "manual",
        "external",
        "unknown",
        "exhausted",
        "partial",
        "created",
    ] {
        let server = responses::start_mock_server().await;
        let home = failover_home(&server).await?;
        if case == "manual" {
            RegistryStore::new(home.path()).compare_and_swap(
                /*expected_generation*/ 1,
                |registry| registry.auto_selection.enabled = false,
            )?;
        }
        if case == "unknown" {
            Mock::given(method("GET"))
                .and(path("/backend-api/wham/usage"))
                .and(header("chatgpt-account-id", "b-workspace"))
                .respond_with(ResponseTemplate::new(/*s*/ 503))
                .with_priority(/*p*/ 1)
                .mount(&server)
                .await;
        }
        let mut script = Vec::new();
        if matches!(case, "partial" | "created") {
            let mut events = vec![responses::ev_response_created("partial")];
            if case == "partial" {
                events.push(responses::ev_assistant_message(
                    "partial-message",
                    "Already visible",
                ));
            }
            script.push(responses::sse_response(responses::sse(events)));
        }
        script.push(rejection.clone());
        if case == "exhausted" {
            script.push(rejection.clone());
        }
        let mock = responses::mount_response_sequence(&server, script).await;
        let test = failover_builder(home, &server)
            .with_config(move |config| {
                if case == "pinned" {
                    config.process_account = Some("a".to_string());
                }
                if case == "external" {
                    config.model_provider.experimental_bearer_token = Some("external".into());
                }
                if matches!(case, "partial" | "created") {
                    config.model_provider.stream_max_retries = Some(1);
                }
            })
            .build_with_auto_env(&server)
            .await?;
        let events = turn_events(
            &test,
            "Continue only when the selected account can safely change",
        )
        .await?;
        assert!(
            events
                .iter()
                .any(|event| matches!(event, EventMsg::Error(error)
            if error.codex_error_info.as_ref() == Some(&expected_error))),
            "{case}: expected {expected_error:?}; observed errors: {:?}",
            error_summaries(&events)
        );
        let expected = match case {
            "external" => vec![Some("Bearer external".to_string())],
            "exhausted" => vec![
                Some("Bearer a-access".to_string()),
                Some("Bearer b-access".to_string()),
            ],
            "partial" | "created" => vec![Some("Bearer a-access".to_string()); 2],
            _ => vec![Some("Bearer a-access".to_string())],
        };
        assert_eq!(
            mock.requests()
                .iter()
                .map(|request| request.header("authorization"))
                .collect::<Vec<_>>(),
            expected,
            "{case}"
        );
        test.codex.shutdown_and_wait().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_account_failover_requires_no_response_items() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    for (case, expect_failover) in [
        ("codex", true),
        ("codex-partial", false),
        ("model-access", true),
        ("model-access-partial", false),
        ("premium", true),
        ("premium-prior-account", true),
        ("premium-partial", false),
        ("premium-window", false),
        ("premium-reset-conflict", false),
        ("premium-drift", true),
        ("premium-drift-available", false),
        ("premium-drift-failed", false),
        ("premium-drift-wrong-reset", false),
        ("premium-drift-no-reason", false),
        ("premium-drift-spend", false),
        ("premium-drift-other-bucket", false),
        ("premium-drift-created", false),
        ("premium-drift-no-window", false),
        ("premium-drift-two-seconds", false),
        ("premium-workspace-limit", false),
        ("premium-superseded-main", false),
    ] {
        let probes = responses::start_mock_server().await;
        let prior_account_only = case == "premium-prior-account";
        let home = if prior_account_only {
            failover_home_with_aliases(&probes, &["a", "b", "c"]).await?
        } else {
            failover_home(&probes).await?
        };
        let drift = case.starts_with("premium-drift");
        if drift || case == "premium-reset-conflict" {
            // Only the rejected profile may be rechecked. Its ordinary
            // admission probe initially permits this turn.
            let calls = AtomicUsize::new(0);
            let confirm = drift
                && !matches!(
                    case,
                    "premium-drift-created"
                        | "premium-drift-no-window"
                        | "premium-drift-two-seconds"
                );
            Mock::given(method("GET"))
                .and(path("/backend-api/wham/usage"))
                .and(header("chatgpt-account-id", "a-workspace"))
                .and(header("authorization", "Bearer a-access"))
                .respond_with(move |_: &wiremock::Request| {
                    let fresh = calls.fetch_add(1, Ordering::SeqCst) != 0;
                    if fresh && case == "premium-drift-failed" {
                        return ResponseTemplate::new(/*s*/ 503);
                    }
                    let exhausted = fresh && case != "premium-drift-available";
                    let mut status = json!({
                        "plan_type": "pro", "rate_limit": {
                            "allowed": !exhausted, "limit_reached": exhausted,
                            "primary_window": {"used_percent": if exhausted { 100 } else { 10 },
                                "limit_window_seconds": 604800, "reset_after_seconds": 3600,
                                "reset_at": if fresh && case == "premium-drift-wrong-reset" { 1999999999 } else { 2000000000 }}
                        },
                        "spend_control": {"reached": fresh && case == "premium-drift-spend"}
                    });
                    if exhausted && case != "premium-drift-no-reason" {
                        status["rate_limit_reached_type"] = json!({"type": "rate_limit_reached"});
                    }
                    if fresh && case == "premium-drift-other-bucket" {
                        status["additional_rate_limits"] = json!([{
                            "limit_name": "premium", "metered_feature": "premium",
                            "rate_limit": status["rate_limit"]
                        }]);
                    }
                    ResponseTemplate::new(/*s*/ 200).set_body_json(status)
                })
                .with_priority(/*p*/ 1)
                .expect(/*r*/ if confirm { 2 } else { 1 })
                .mount(&probes)
                .await;
        }
        let mut rejection = Vec::new();
        let mut error = usage_error();
        let mut headers = json!({
            "x-codex-secondary-used-percent": "100",
            "x-codex-secondary-window-minutes": "10080",
            "x-codex-secondary-reset-at": "2000000000",
        });
        if case.starts_with("premium") {
            let mut main = json!({
                "type": "codex.rate_limits",
                "metered_limit_name": "codex",
                "rate_limits": {
                    "primary": {"used_percent": 100, "window_minutes": 10080, "reset_at": 2000000000}
                },
            });
            rejection.push(main.clone());
            headers = json!({"x-codex-active-limit": "premium"});
            if drift {
                error["resets_at"] = json!(1999999999);
            }
            match case {
                "premium" => rejection.push(json!({
                    "type": "codex.rate_limits",
                    "credits": {"has_credits": false, "unlimited": false},
                })),
                "premium-window" => headers["x-premium-primary-used-percent"] = json!("100"),
                "premium-reset-conflict" => error["resets_at"] = json!(2000000001),
                "premium-drift-two-seconds" => error["resets_at"] = json!(1999999998),
                "premium-drift-no-window" => error["limit_window_minutes"] = Value::Null,
                "premium-drift-created" => {
                    rejection.push(responses::ev_response_created("started"))
                }
                "premium-workspace-limit" => {
                    headers["x-codex-rate-limit-reached-type"] =
                        json!("workspace_member_usage_limit_reached");
                }
                "premium-superseded-main" => {
                    main["rate_limits"]["primary"]["used_percent"] = json!(99);
                    rejection.push(main);
                }
                _ => {}
            }
        }
        if case.ends_with("-partial") {
            rejection.push(responses::ev_message_item_added("partial", ""));
            rejection.push(responses::ev_output_text_delta("Already visible"));
        }
        let rejection_error = if case.starts_with("model-access") {
            json!({"type": "response.failed", "response": {"error": {
                "code": "model_not_found",
                "message": "The 'gpt-5.5' model is not supported when using Codex with a ChatGPT account."
            }}})
        } else {
            json!({"type": "error", "status": 429, "error": error, "headers": headers})
        };
        rejection.push(rejection_error.clone());
        let mut connections = vec![vec![
            vec![
                responses::ev_response_created("prewarm"),
                responses::ev_completed("prewarm"),
            ],
            rejection,
        ]];
        if prior_account_only {
            connections.push(vec![vec![rejection_error]]);
        }
        if expect_failover {
            connections.push(vec![vec![
                responses::ev_response_created("backup"),
                responses::ev_assistant_message("backup-message", "continued"),
                responses::ev_completed("backup"),
            ]]);
        }
        let server = responses::start_websocket_server(connections).await;
        // An early turn can skip speculative warmup. Its first generation must
        // receive the rejection in both the cold and the prewarmed case.
        server.allow_skipping_warmup(/*connection_index*/ 0);
        let test = failover_builder(home, &probes)
            .build_with_websocket_server(&server)
            .await?;
        let events = turn_events(&test, "Finish this same turn after an account rejection").await?;
        assert_eq!(
            events
                .iter()
                .any(|event| matches!(event, EventMsg::Error(_))),
            !expect_failover || prior_account_only,
            "{case}: observed errors: {:?}",
            error_summaries(&events)
        );
        let expected = if expect_failover {
            vec!["a", "b"]
        } else {
            vec!["a"]
        };
        assert_eq!(
            server
                .handshakes()
                .iter()
                .map(|handshake| handshake.header("authorization"))
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|alias| Some(format!("Bearer {alias}-access")))
                .collect::<Vec<_>>(),
            "{case}"
        );
        if expect_failover {
            assert_eq!(
                server.connections()[1][0].body_json()["previous_response_id"],
                Value::Null
            );
        }
        test.codex.shutdown_and_wait().await?;
        probes.verify().await;
        server.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn idle_startup_prewarm_does_not_hold_removed_profile() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let probes = responses::start_mock_server().await;
    let home = failover_home(&probes).await?;
    let store = RegistryStore::new(home.path());
    let registry = store.read()?;
    let server = responses::start_websocket_server(vec![
        vec![vec![
            responses::ev_response_created("prewarm"),
            responses::ev_completed("prewarm"),
        ]],
        vec![vec![
            responses::ev_response_created("backup"),
            responses::ev_assistant_message("backup-message", "continued"),
            responses::ev_completed("backup"),
        ]],
    ])
    .await;
    let test = failover_builder(home, &probes)
        .build_with_websocket_server(&server)
        .await?;
    let deadline = std::time::Duration::from_secs(15);
    tokio::time::timeout(
        deadline,
        server.wait_for_request(/*connection_index*/ 0, /*request_index*/ 0),
    )
    .await?;
    // The prewarm may still be receiving its response. No user turn should be
    // needed for its completed session to release account A.
    let removed = tokio::time::timeout(deadline, async {
        loop {
            match codex_login::ProfileAuthRouter::remove_persistent_account(
                &test.config.auth_config(),
                &registry.accounts[0].id,
                registry.generation,
            ) {
                Err(codex_login::ProfileAuthRouterError::AccountInUse) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                result => return result,
            }
        }
    })
    .await??;
    assert_eq!(
        removed.default_account_id,
        Some(registry.accounts[1].id.clone())
    );
    let events = turn_events(&test, "Continue with the remaining account").await?;
    assert!(error_summaries(&events).is_empty());
    assert_eq!(
        server
            .handshakes()
            .iter()
            .map(|handshake| handshake.header("authorization"))
            .collect::<Vec<_>>(),
        vec![
            Some("Bearer a-access".to_string()),
            Some("Bearer b-access".to_string())
        ],
    );
    test.codex.shutdown_and_wait().await?;
    server.shutdown().await;
    Ok(())
}

#[path = "account_affinity_tests.rs"]
mod affinity;
#[path = "account_astra_buffering_tests.rs"]
mod astra_buffering;
#[path = "account_astra_diagnostic_tests.rs"]
mod astra_diagnostic;
#[path = "account_capacity_failover_tests.rs"]
mod capacity;
#[path = "account_model_access_tests.rs"]
mod model_access;
