use super::model_access::ASTRA;
use super::model_access::answer;
use super::*;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::WavResult;
use codex_protocol::models::AudioReference;
use codex_protocol::openai_models::InputModality;
use pretty_assertions::assert_eq;
use std::time::Duration;

fn audio_too_short() -> ResponseTemplate {
    ResponseTemplate::new(/*s*/ 400).set_body_json(json!({
        "error": {"code":"audio_too_short","message":"Audio must contain samples."}
    }))
}

fn assert_diagnostic(request: &responses::ResponsesRequest) -> Result<()> {
    let urls = request.message_input_audio_urls("user");
    let [url] = urls.as_slice() else {
        anyhow::bail!("expected exactly one diagnostic recording");
    };
    let (mime, wav) = codex_utils_audio::decode_audio(url)?;
    assert_eq!(mime, "audio/wav");
    assert_eq!(wav.len(), 44);
    assert_eq!(&wav[..4], b"RIFF");
    assert_eq!(&wav[4..8], &36_u32.to_le_bytes());
    assert_eq!(&wav[8..16], b"WAVEfmt ");
    assert_eq!(&wav[36..44], b"data\0\0\0\0");
    assert_eq!(
        request.body_json(),
        json!({
            "model":ASTRA, "store":false, "stream":true,
            "input":[{"type":"message","role":"user","content":[
                {"type":"input_text","text":"Reply OK."},
                {"type":"input_audio","audio_url":url}
            ]}]
        })
    );
    assert_eq!(request.header("thread-id"), None);
    assert_eq!(request.header("x-codex-turn-state"), None);
    Ok(())
}

#[test_case::test_case(true; "accepted_empty_recording")]
#[test_case::test_case(false; "explicit_unsupported_audio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diagnostic_failure_switches_before_the_first_real_prompt(accepted: bool) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let accounts = RegistryStore::new(home.path()).read()?.accounts;
    let first = if accepted {
        answer("accepted-empty-wav")
    } else {
        ResponseTemplate::new(/*s*/ 400).set_body_json(json!({
            "error":{"code":"invalid_value","param":"input",
                "message":"Audio input is not supported by this model."}
        }))
    };
    let mock = responses::mount_response_sequence(
        &server,
        vec![first, audio_too_short(), answer("real"), answer("next")],
    )
    .await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_model_info_override(ASTRA, |info| {
            if !info.input_modalities.contains(&InputModality::Audio) {
                info.input_modalities.push(InputModality::Audio);
            }
        })
        .with_config(|config| config.account_routing.wav_diagnostic = true)
        .build_with_auto_env(&server)
        .await?;
    let wav = crate::suite::audio_truncation::pcm_wav_data_url(/*sample_count*/ 4_000);
    test.codex
        .start_or_steer_turn(TurnInputRequest::user_input(vec![
            UserInput::Text {
                text: "Describe this private recording".into(),
                text_elements: vec![],
            },
            UserInput::Audio {
                audio: AudioReference::Inline {
                    audio_url: wav.clone(),
                },
            },
        ]))
        .await?;
    let done = wait_for_event(&test.codex, |event| {
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    assert!(matches!(done, EventMsg::TurnComplete(event) if event.error.is_none()));
    assert!(error_summaries(&turn_events(&test, "Continue this chat").await?).is_empty());
    test.codex.shutdown_and_wait().await?;

    let requests = mock.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.header("authorization"))
            .collect::<Vec<_>>(),
        ["a", "b", "b", "b"]
            .map(|id| Some(format!("Bearer {id}-access")))
            .to_vec()
    );
    assert_diagnostic(&requests[0])?;
    assert_diagnostic(&requests[1])?;
    assert_eq!(requests[2].message_input_audio_urls("user"), vec![wav]);
    for request in &requests[2..] {
        assert!(!request.body_json().to_string().contains("Reply OK."));
    }
    let health = AccountHealthStore::new(test.home.path());
    let now = chrono::Utc::now().timestamp();
    let a = health.summary(&accounts[0].id, now)?;
    let b = health.summary(&accounts[1].id, now)?;
    assert_eq!(
        (
            a.last_diagnostic,
            a.lifetime.requests,
            a.lifetime.wav_failed
        ),
        (Some(WavResult::Failed), 1, 1)
    );
    assert_eq!(
        (
            b.last_diagnostic,
            b.lifetime.requests,
            b.lifetime.wav_passed
        ),
        (Some(WavResult::Passed), 3, 1)
    );
    let penalty = codex_login::account_penalties(test.home.path(), now)?;
    assert_eq!(penalty.len(), 1);
    assert_eq!(penalty[&accounts[0].id].len(), 1);
    let outcomes = RegistryStore::new(test.home.path())
        .turn_outcome_counts(&test.config.sqlite)
        .await?;
    assert!(!outcomes.contains_key(&accounts[0].id));
    assert_eq!(outcomes[&accounts[1].id].success, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_checks_validate_enabled_idle_profiles_without_chat_work() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home_with_aliases(&server, &["a", "b", "c"]).await?;
    let store = RegistryStore::new(home.path());
    let registry = store.compare_and_swap(
        /*expected_generation*/ 1,
        |registry| registry.accounts[2].enabled = false,
    )?;
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            responses::sse_response(responses::sse(vec![json!({
                "type":"response.failed","response":{"error":{"code":"audio_too_short"}}
            })])),
            ResponseTemplate::new(/*s*/ 503)
                .set_body_json(json!({"error":{"code":"server_error"}})),
        ],
    )
    .await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_config(|config| {
            config.account_routing.wav_diagnostic = true;
            config.model_provider.request_max_retries = Some(3);
        })
        .build_with_auto_env(&server)
        .await?;
    let health = AccountHealthStore::new(test.home.path());
    let monitor = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(
        codex_core::run_account_health_monitor(
            Arc::new(test.config.clone()),
            test.thread_manager
                .profile_auth_router()
                .expect("managed profiles"),
        ),
    ));
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let now = chrono::Utc::now().timestamp();
            if registry.accounts[..2].iter().all(|account| {
                health
                    .diagnostic_state(&account.id, now)
                    .is_ok_and(|state| state.last_diagnostic.is_some())
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    monitor.abort();
    assert!(
        monitor
            .await
            .expect_err("monitor was cancelled")
            .is_cancelled()
    );
    test.codex.shutdown_and_wait().await?;
    let mut owners = Vec::new();
    for request in mock.requests() {
        assert_diagnostic(&request)?;
        owners.push(request.header("authorization"));
    }
    owners.sort();
    assert_eq!(
        owners,
        vec![
            Some("Bearer a-access".into()),
            Some("Bearer b-access".into())
        ]
    );
    let now = chrono::Utc::now().timestamp();
    let mut observed = (0, 0, 0, 0);
    for account in &registry.accounts {
        let state = health.summary(&account.id, now)?;
        if !account.enabled {
            assert_eq!(state.last_diagnostic, None);
        }
        let counts = state.lifetime;
        observed.0 += counts.wav_passed;
        observed.1 += counts.wav_inconclusive;
        observed.2 += counts.wav_failed;
        observed.3 += counts.requests;
    }
    assert_eq!(observed, (1, 1, 0, 2));
    assert!(codex_login::account_penalties(test.home.path(), now)?.is_empty());
    assert!(
        store
            .turn_outcome_counts(&test.config.sqlite)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overloaded_diagnostic_respects_the_configured_threshold_before_sending_input() -> Result<()>
{
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let accounts = RegistryStore::new(home.path()).read()?.accounts;
    let overloaded = |seconds: &'static str| {
        ResponseTemplate::new(/*s*/ 503)
            .insert_header("Retry-After", seconds)
            .set_body_json(json!({"error":{"code":"server_is_overloaded"}}))
    };
    let mock = responses::mount_response_sequence(
        &server,
        vec![overloaded("42"), overloaded("41"), answer("real")],
    )
    .await;
    let started = chrono::Utc::now().timestamp();
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_config(|config| {
            config.account_routing.wav_diagnostic = true;
            config.account_routing.overload_retry_threshold_seconds = 41;
            config.account_routing.overload_penalty_seconds = 7300;
        })
        .build_with_auto_env(&server)
        .await?;
    test.submit_turn("One prompt after separate probes").await?;
    let requests = mock.requests();
    assert_eq!(requests.len(), 3);
    assert_diagnostic(&requests[0])?;
    assert_diagnostic(&requests[1])?;
    assert!(requests[2].message_input_audio_urls("user").is_empty());
    assert_eq!(
        requests[2].header("authorization").as_deref(),
        Some("Bearer b-access")
    );
    let now = chrono::Utc::now().timestamp();
    let penalties = codex_login::account_penalties(test.home.path(), now)?;
    assert_eq!(penalties.len(), 1);
    let penalty = &penalties[&accounts[0].id][0];
    assert_eq!(penalty.reason, "long_overload");
    assert!((started + 7300..=now + 7300).contains(&penalty.expires_at));
    let health = AccountHealthStore::new(test.home.path());
    for (account, expected) in accounts.iter().zip([(1, 42_000, 1), (2, 41_000, 0)]) {
        let summary = health.summary(&account.id, now)?;
        let counts = &summary.last_24h;
        assert_eq!(counts, &summary.lifetime);
        assert_eq!(
            (counts.overloads, counts.wav_requests, counts.wav_overloads),
            (1, 1, 1)
        );
        assert_eq!(
            (
                counts.requests,
                counts.retry_after.total_ms,
                counts.retry_after.above_threshold
            ),
            expected
        );
        assert_eq!(summary.last_diagnostic, Some(WavResult::Inconclusive));
        assert_eq!(summary.lifetime.wav_failed, 0);
    }
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[test_case::test_case(None; "manual_default")]
#[test_case::test_case(Some("b"); "process_pin")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_fixed_selection_checks_quota_before_hosted_astra_turn(
    pin: Option<&'static str>,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    if pin.is_none() {
        RegistryStore::new(home.path()).compare_and_swap(
            /*expected_generation*/ 1,
            |registry| registry.auto_selection.enabled = false,
        )?;
    }
    let mock = responses::mount_response_sequence(
        &server,
        vec![audio_too_short(), answer("real"), answer("next")],
    )
    .await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_config(move |config| {
            config.account_routing.wav_diagnostic = true;
            config.process_account = pin.map(str::to_owned);
        })
        .with_thread_extension(codex_core::AgentRuntimeOwnership::Host)
        .with_thread_extension(Arc::new(crate::suite::agent_control::HostRuntime)
            as Arc<dyn codex_core::AgentTurnAdmission>)
        .build_with_auto_env(&server)
        .await?;
    for prompt in ["First", "Second"] {
        let events = turn_events(&test, prompt).await?;
        assert!(error_summaries(&events).is_empty());
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, EventMsg::TurnStarted(_)))
                .count(),
            1
        );
    }
    test.codex.shutdown_and_wait().await?;
    let requests = mock.requests();
    let alias = pin.unwrap_or("a");
    assert_eq!(
        requests
            .iter()
            .map(|r| r.header("authorization"))
            .collect::<Vec<_>>(),
        vec![Some(format!("Bearer {alias}-access")); 3]
    );
    assert_diagnostic(&requests[0])?;
    assert!(
        requests[1..]
            .iter()
            .all(|r| r.message_input_audio_urls("user").is_empty())
    );
    Ok(())
}

#[test_case::test_case(None; "all_profiles")]
#[test_case::test_case(Some("b"); "pinned_profile_only")]
#[tokio::test]
async fn account_monitor_samples_idle_quota_but_rechecks_only_running_jobs(
    pin: Option<&'static str>,
) -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let accounts = RegistryStore::new(home.path()).read()?.accounts;
    let mock = responses::mount_response_once(&server, audio_too_short()).await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_config(move |config| {
            config.account_routing.wav_diagnostic = true;
            config.process_account = pin.map(str::to_owned);
        })
        .build_with_auto_env(&server)
        .await?;
    // Two completed initial checks are past due, but neither profile is active.
    let health = AccountHealthStore::new(test.home.path());
    let now = chrono::Utc::now().timestamp();
    for account in &accounts {
        assert!(health.claim_diagnostic(
            &account.id,
            (now - 1800) * 1000,
            /*active*/ false
        )?);
        health.finish_diagnostic(
            &account.id,
            now - 1800,
            WavResult::Passed,
            (now - 300) * 1000,
        )?;
    }
    let router = test
        .thread_manager
        .profile_auth_router()
        .expect("managed profiles");
    // A cold chat may check quota for startup prewarm at the same time. Give the
    // sampler a separate metering endpoint so only its own reads count here.
    let metering = MockServer::start().await;
    for account in &accounts {
        mount_available_quota(&metering, account.alias.as_str()).await;
    }
    let mut config = test.config.clone();
    config.chatgpt_base_url = format!("{}/backend-api", metering.uri());
    let usage_reads = || async {
        let mut workspaces = metering
            .received_requests()
            .await
            .expect("quota requests")
            .into_iter()
            .filter(|request| request.url.path() == "/backend-api/wham/usage")
            .map(|request| {
                request.headers["chatgpt-account-id"]
                    .to_str()
                    .expect("fixture workspace")
                    .to_owned()
            })
            .collect::<Vec<_>>();
        workspaces.sort();
        workspaces
    };
    let sampled = if pin.is_some() {
        &accounts[1..]
    } else {
        &accounts[..]
    };
    let expected = sampled
        .iter()
        .map(|account| format!("{}-workspace", account.alias))
        .collect::<Vec<_>>();
    let monitor = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(
        codex_core::run_account_health_monitor(Arc::new(config), router.clone()),
    ));
    tokio::time::timeout(Duration::from_secs(10), async {
        while usage_reads().await.len() < sampled.len()
            || sampled.iter().any(|account| {
                let at = chrono::Utc::now().timestamp();
                !router.has_available_quota(&account.id, at)
                    || !health
                        .usage(&account.id, at)
                        .is_ok_and(|usage| usage.hour_samples > 0)
            })
        {
            tokio::time::sleep(Duration::from_millis(/*millis*/ 10)).await;
        }
    })
    .await?;
    assert!(mock.requests().is_empty());
    assert_eq!(usage_reads().await, expected);
    for account in &accounts {
        assert_eq!(
            health.try_claim_sampler(&account.id)?.is_none(),
            sampled.iter().any(|sample| sample.id == account.id)
        );
    }
    assert_eq!(
        router.has_available_quota(&accounts[0].id, chrono::Utc::now().timestamp()),
        pin.is_none()
    );
    let active = router
        .lease_for_turn_with_external_auth_and_assignment(
            codex_login::RouterExternalAuthState::default(),
            Some(&accounts[1].id),
        )
        .await?
        .expect("live turn");
    assert_eq!(active.account_id(), &accounts[1].id);
    // Startup at :00 has the longest wait (80s). Even when starting near :59,
    // a late wake should run one round, with no catch-up probes. UTC stays real.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(/*secs*/ 81)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let at = chrono::Utc::now().timestamp();
            if usage_reads().await.len() >= 2 * sampled.len()
                && health
                    .summary(&accounts[1].id, at)
                    .is_ok_and(|s| s.lifetime.wav_passed == 2)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(/*millis*/ 10)).await;
        }
    })
    .await?;
    monitor.abort();
    assert!(
        monitor
            .await
            .expect_err("monitor was cancelled")
            .is_cancelled()
    );
    drop(active);
    let mut both_ticks = expected;
    both_ticks.extend_from_within(..);
    both_ticks.sort();
    assert_eq!(usage_reads().await, both_ticks);
    let at = chrono::Utc::now().timestamp();
    let idle = health.summary(&accounts[0].id, at)?;
    let running = health.summary(&accounts[1].id, at)?;
    assert_eq!(idle.lifetime.wav_passed, 1);
    assert_eq!(running.lifetime.wav_requests, 1);
    let delay = running.next_diagnostic_at.expect("next check")
        - running.last_diagnostic_at.expect("last check");
    assert!((900..=1500).contains(&delay));
    let request = mock.single_request();
    assert_diagnostic(&request)?;
    assert_eq!(
        request.header("authorization").as_deref(),
        Some("Bearer b-access")
    );
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_websocket_warmup_never_precedes_the_initial_wav_diagnostic() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    Mock::given(method("GET"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(/*s*/ 426))
        .mount(&server)
        .await;
    let mock =
        responses::mount_response_sequence(&server, vec![audio_too_short(), answer("real")]).await;
    let test = failover_builder(home, &server)
        .with_model(ASTRA)
        .with_config(|config| {
            config.model_provider.supports_websockets = true;
            config.account_routing.wav_diagnostic = true;
        })
        .build_with_auto_env(&server)
        .await?;
    test.submit_turn("Only after the diagnostic").await?;
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    assert_diagnostic(&requests[0])?;
    assert!(requests[1].message_input_audio_urls("user").is_empty());
    let methods = server
        .received_requests()
        .await
        .expect("request log")
        .into_iter()
        .filter(|request| request.url.path() == "/v1/responses")
        .map(|request| request.method.to_string())
        .collect::<Vec<_>>();
    assert_eq!(methods, ["POST", "GET", "POST"]);
    test.codex.shutdown_and_wait().await?;
    Ok(())
}
