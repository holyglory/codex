use super::*;
use crate::PromptCacheKey;
use crate::client::ResponsesHttpExecutor;
use crate::cyber_access_program::RequiredCyberAccessPrograms;
use crate::rollout_budget::RolloutBudget;
use crate::rollout_budget::ThreadBudgetAccount;
use crate::rollout_budget::ThreadBudgetPolicy;
use codex_api::Compression;
use codex_login::AuthManagerLease;
use codex_protocol::turn_input::CyberAccessProgram;
use pretty_assertions::assert_eq;
use pretty_assertions::assert_ne;
use std::sync::OnceLock;

#[test]
fn encoded_route_observation_distinguishes_wire_fields_without_retaining_content() {
    use crate::client::account_routing::observe_encoded_route;

    let wire = serde_json::json!({
        "type": "response.create",
        "prompt_cache_key": "account-a-route",
        "previous_response_id": "old-response",
        "client_metadata": {
            "session_id": "account-a-route",
            "thread_id": "account-a-route",
            "x-codex-turn-state": "old-sticky-route"
        },
        "input": [{"text": "private-prompt-marker"}],
        "authorization": "private-credential-marker"
    });
    let first = observe_encoded_route(&serde_json::to_vec(&wire).unwrap()).unwrap();
    assert!(first.generation);
    assert_eq!(first.session, first.thread);
    assert_eq!(first.thread, first.cache);
    assert!(first.sticky.is_some());
    assert!(first.previous_response.is_some());
    let rendered = format!("{first:?}");
    for raw in [
        "account-a-route",
        "old-response",
        "old-sticky-route",
        "private-prompt-marker",
        "private-credential-marker",
    ] {
        assert!(!rendered.contains(raw));
    }

    let next = observe_encoded_route(
        &serde_json::to_vec(&serde_json::json!({
            "generate": false,
            "prompt_cache_key": "account-b-route",
            "client_metadata": {
                "session_id": "account-b-route",
                "thread_id": "account-b-route"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(!next.generation);
    assert_ne!(first.thread, next.thread);
    assert_eq!(next.thread, next.session);
    assert_eq!(next.thread, next.cache);
    assert_eq!(next.sticky, None);
    assert_eq!(next.previous_response, None);

    let mut mismatched = wire;
    mismatched["prompt_cache_key"] = serde_json::json!("different-cache-route");
    let mismatch = observe_encoded_route(&serde_json::to_vec(&mismatched).unwrap()).unwrap();
    assert_ne!(mismatch.thread, mismatch.cache);
    assert_eq!(mismatch.thread, first.thread);
    assert!(observe_encoded_route(b"invalid json").is_err());
}

#[test_case::test_case(false; "fresh_transport")]
#[test_case::test_case(true; "cached_transport")]
fn account_switch_preserves_current_request_policies(reuse_transport: bool) -> anyhow::Result<()> {
    let mut client = test_model_client(SessionSource::Cli);
    let manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("selected-account"));
    let lease = Arc::new(AuthManagerLease::legacy(Arc::clone(&manager)));
    if reuse_transport {
        // Populate the connection cache before installing the current turn's policies.
        client.for_auth_lease(Arc::clone(&lease), /*model_capacity_router*/ None)?;
    }
    let budget = Arc::new(RolloutBudget::default());
    client = client.with_budget_policy(ThreadBudgetPolicy::new(ThreadBudgetAccount::Shared(
        Arc::clone(&budget),
    ))?);
    client.required_cyber_access_programs = Some(Arc::new(RequiredCyberAccessPrograms {
        allowed: vec![CyberAccessProgram::Standard],
    }));
    let selected =
        client.for_auth_lease(Arc::clone(&lease), /*model_capacity_router*/ None)?;
    let metadata = test_responses_metadata_for_client(
        &selected,
        Some("turn"),
        "window".into(),
        /*parent_thread_id*/ None,
        TestCodexResponsesRequestKind::Turn,
    );
    assert!(Arc::ptr_eq(
        &selected.auth_manager().expect("selected auth"),
        &manager
    ));
    selected.check_generation_start(&metadata)?;
    selected.validate_required_cyber_access_program(Some(CyberAccessProgram::Standard.into()))?;
    assert!(
        selected
            .validate_required_cyber_access_program(/*programs*/ None)
            .is_err()
    );
    budget.stop_new_work();
    assert!(matches!(
        selected
            .check_generation_start(&metadata)
            .expect_err("exhausted rollout")
            .details(),
        codex_protocol::error::CodexErrorDetails::SessionBudgetExceeded
    ));
    // Re-entering with the already selected account must preserve the same stop.
    let same_account = selected.for_auth_lease(lease, /*model_capacity_router*/ None)?;
    assert!(matches!(
        same_account
            .check_generation_start(&metadata)
            .expect_err("exhausted rollout")
            .details(),
        codex_protocol::error::CodexErrorDetails::SessionBudgetExceeded
    ));
    assert!(
        same_account
            .validate_required_cyber_access_program(/*programs*/ None)
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn account_switch_refreshes_all_wire_identities_but_preserves_local_chat()
-> anyhow::Result<()> {
    let mut client = test_model_client(SessionSource::Cli);
    let manager_a = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("a"));
    let manager_b = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("b"));
    // The base can already own A: returning from B must not take a same-owner shortcut.
    let info = client.state.provider.info().clone();
    Arc::get_mut(&mut client.state).unwrap().provider =
        codex_model_provider::create_model_provider(info, Some(Arc::clone(&manager_a)));
    let a = Arc::new(AuthManagerLease::legacy(manager_a));
    let b = Arc::new(AuthManagerLease::legacy(manager_b));
    let metadata = test_responses_metadata_for_client(
        &client,
        Some("turn"),
        "window".into(),
        /*parent_thread_id*/ None,
        TestCodexResponsesRequestKind::Turn,
    );
    let original_thread = metadata.thread_id.clone();
    let mut last_route = None;
    for (index, lease) in [Arc::clone(&a), b, a].into_iter().enumerate() {
        let selected =
            client.for_auth_lease(Arc::clone(&lease), /*model_capacity_router*/ None)?;
        let route = selected.responses_session_id(&metadata);
        if index > 0 {
            assert_ne!(route, original_thread);
        }
        assert_ne!(Some(route.clone()), last_route);
        assert_eq!(selected.state.thread_id, client.state.thread_id);
        assert_eq!(selected.prompt_cache_key(&metadata), Some(route.clone()));
        let headers = selected.build_websocket_headers(&metadata).await;
        for key in ["session_id", "thread_id"] {
            let wire = selected.build_ws_client_metadata(
                &metadata, /*include_internal*/ true, /*use_responses_lite*/ false,
                /*session_attribution_route_allowed*/ true,
            );
            assert_eq!(wire.get(key), Some(&route));
        }
        for key in ["session_id", "thread_id"] {
            let wire: serde_json::Value =
                serde_json::from_str(headers.get("x-codex-turn-metadata").unwrap().to_str()?)?;
            assert_eq!(wire[key], route);
        }
        for key in ["session-id", "thread-id", "x-client-request-id"] {
            assert_eq!(headers.get(key).unwrap().to_str()?, route);
        }
        let mut old_session = selected.new_session();
        assert!(
            !old_session
                .websocket_session
                .last_response_from_untraced_warmup
        );
        old_session
            .turn_state
            .token
            .set("old-sticky-route".into())
            .unwrap();
        old_session
            .websocket_session
            .last_response_from_untraced_warmup = true;
        drop(old_session);
        let options = ResponsesHttpExecutor::new(&selected)
            .build_responses_options(
                &Arc::new(OnceLock::new()),
                &metadata,
                Compression::None,
                /*use_responses_lite*/ false,
            )
            .await;
        assert_eq!(options.session_id, Some(route.clone()));
        assert_eq!(options.thread_id, Some(route.clone()));
        let same = client.for_auth_lease(lease, /*model_capacity_router*/ None)?;
        assert_eq!(same.responses_session_id(&metadata), route);
        assert!(Arc::ptr_eq(&selected.state, &same.state));
        assert!(same.new_session().turn_state.token.get().is_none());
        assert_eq!(metadata.thread_id, original_thread);
        last_route = Some(route);
    }
    Ok(())
}

#[test]
fn account_switch_rotates_custom_cache_but_respects_cache_omission() -> anyhow::Result<()> {
    let mut client = test_model_client(SessionSource::Cli);
    client.prompt_cache_key_policy = PromptCacheKey::Custom("old-cache".into());
    client.session_id_override = Some("old-session".into());
    let manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("a"));
    let selected = client.for_auth_lease(
        Arc::new(AuthManagerLease::legacy(manager)),
        /*model_capacity_router*/ None,
    )?;
    let metadata = test_responses_metadata_for_client(
        &client,
        Some("turn"),
        "window".into(),
        /*parent_thread_id*/ None,
        TestCodexResponsesRequestKind::Turn,
    );
    assert_ne!(
        selected.prompt_cache_key(&metadata),
        Some("old-cache".into())
    );
    assert_ne!(selected.responses_session_id(&metadata), "old-session");
    let mut omitted = selected;
    omitted.prompt_cache_key_policy = PromptCacheKey::Omit;
    assert_eq!(omitted.prompt_cache_key(&metadata), None);
    Ok(())
}
