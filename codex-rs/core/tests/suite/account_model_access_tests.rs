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

fn answer(id: &str) -> ResponseTemplate {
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
