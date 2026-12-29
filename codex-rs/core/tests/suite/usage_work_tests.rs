//! Sparse job declarations through real model dispatch, persistence, and restart.

use anyhow::Context;
use anyhow::Result;
use codex_core::StartThreadOptions;
use codex_core::TurnInputRequest;
use codex_core::UsageWorkAction;
use codex_protocol::ThreadId;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::InternalSessionSource;
use codex_protocol::protocol::SessionSource;
use codex_protocol::user_input::UserInput;
use codex_usage::UsageJournal;
use codex_usage::read_work_binding_transitions;
use core_test_support::is_remote_test_environment;
use core_test_support::responses;
use core_test_support::responses::ResponsesRequest;
use core_test_support::test_codex::test_codex;
use core_test_support::wait_for_event;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;

fn output(request: &ResponsesRequest, id: &str) -> Result<Value> {
    let (content, _) = request
        .function_call_output_content_and_success(id)
        .context("tool receipt")?;
    let content = content.context("JSON receipt")?;
    serde_json::from_str(&content)
        .with_context(|| format!("tool {id} returned a non-JSON receipt: {content:.512}"))
}

fn boundary_prompt_count(request: &ResponsesRequest) -> usize {
    request
        .message_input_text_groups("user")
        .iter()
        .flatten()
        .filter(|text| text.contains("<usage_work_boundary>"))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparse_switches_follow_model_tools_without_per_operation_metadata() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let set = |revision, outcome| {
        json!({"action":"set", "expected_revision":revision,
        "native_project_id":"project-private-id", "workstream_id":"workstream-private-id", "outcome_id":outcome})
    };
    let plan = json!({"plan":[{"step":"private plan", "status":"in_progress"}]}).to_string();
    let mut payloads = Vec::new();
    for (index, (name, args)) in [
        ("update_plan", plan.clone()),
        ("usage_work", set(0, "outcome-private-a").to_string()),
        ("update_plan", plan.clone()),
        ("usage_work", set(1, "outcome-private-b").to_string()),
        ("update_plan", plan.clone()),
    ]
    .into_iter()
    .enumerate()
    {
        payloads.push(responses::sse(vec![
            responses::ev_response_created(&format!("response-{index}")),
            responses::ev_function_call(&format!("call-{index}"), name, &args),
            responses::ev_completed(&format!("response-{index}")),
        ]));
    }
    payloads.push(responses::sse(vec![
        responses::ev_response_created("bound-final"),
        responses::ev_assistant_message("bound-message", "done"),
        responses::ev_completed("bound-final"),
    ]));
    let first = responses::mount_sse_sequence(&server, payloads).await;
    let test = test_codex().build_with_auto_env(&server).await?;
    test.submit_turn("work on two outcomes").await?;
    let thread_id = test.session_configured.thread_id;
    let a = output(&first.requests()[2], "call-1")?;
    let b = output(&first.requests()[4], "call-3")?;
    assert_eq!((&a["revision"], &b["revision"]), (&json!(1), &json!(2)));
    let current = test
        .thread_manager
        .usage_work(thread_id, UsageWorkAction::Status)
        .await
        .map_err(anyhow::Error::msg)?;
    let current_value = serde_json::to_value(&current)?;
    assert_eq!(
        (&current_value["revision"], &current_value["transition"]),
        (&b["revision"], &b["transition"]),
        "host and tool receipts share the persisted binding; turn-only boundary status is extra",
    );
    // A lost reply and an unchanged declaration both recover the same receipt.
    for expected_revision in [1, 2] {
        assert_eq!(
            test.thread_manager
                .usage_work(
                    thread_id,
                    UsageWorkAction::Set {
                        native_project_id: "project-private-id".into(),
                        workstream_id: Some("workstream-private-id".into()),
                        outcome_id: Some("outcome-private-b".into()),
                        expected_revision,
                    }
                )
                .await
                .map_err(anyhow::Error::msg)?,
            current
        );
    }
    assert!(
        test.thread_manager
            .usage_work(
                thread_id,
                UsageWorkAction::Clear {
                    expected_revision: 1
                }
            )
            .await
            .is_err()
    );
    assert!(
        test.thread_manager
            .usage_work(ThreadId::new(), UsageWorkAction::Status)
            .await
            .is_err()
    );
    let child = test
        .thread_manager
        .start_thread(test.start_thread_options().await)
        .await?;
    let unbound = test
        .thread_manager
        .usage_work(child.thread_id, UsageWorkAction::Status)
        .await
        .map_err(anyhow::Error::msg)?;
    assert_eq!(
        serde_json::to_value(unbound)?,
        json!({"revision":0,"transition":null})
    );
    child.thread.shutdown_and_wait().await?;

    let mut review =
        json!({"action":"performance_review", "scope":"current_chat", "outcome_limit":1});
    let second = responses::mount_sse_sequence(
        &server,
        vec![
            responses::sse(vec![
                responses::ev_response_created("clear-response"),
                responses::ev_function_call(
                    "clear",
                    "usage_work",
                    &json!({"action":"clear","expected_revision":2}).to_string(),
                ),
                responses::ev_completed("clear-response"),
            ]),
            responses::sse(vec![
                responses::ev_response_created("cleared-plan"),
                responses::ev_function_call("cleared", "update_plan", &plan),
                responses::ev_completed("cleared-plan"),
            ]),
            responses::sse(vec![
                responses::ev_response_created("review-response"),
                responses::ev_function_call("review", "usage_stats", &review.to_string()),
                responses::ev_completed("review-response"),
            ]),
            responses::sse(vec![
                responses::ev_response_created("unbound-final"),
                responses::ev_assistant_message("unbound-message", "done"),
                responses::ev_completed("unbound-final"),
            ]),
        ],
    )
    .await;
    let restarted = test_codex().restart(&server, &test).await?;
    assert_eq!(
        restarted
            .thread_manager
            .usage_work(thread_id, UsageWorkAction::Status)
            .await
            .map_err(anyhow::Error::msg)?,
        current
    );
    restarted.submit_turn("clear the completed job").await?;
    let cleared = output(&second.requests()[1], "clear")?;
    assert_eq!(cleared["revision"], json!(3));
    assert_eq!(
        cleared["transition"]["update"]["nativeProjectId"],
        Value::Null
    );
    let switches = read_work_binding_transitions(test.home.path())?;
    assert_eq!(switches.len(), 3, "only A, B and clear create transitions");
    assert!(
        switches
            .iter()
            .all(|entry| entry.update.thread_id == thread_id.to_string()
                && entry.update.source == "agent_declared"
                && entry.update.authority == "agent_declared")
    );
    let mut page = output(&second.requests()[3], "review")?;
    let watermark = page["journalWatermark"].clone();
    let mut rows = Vec::new();
    let mut unattributed = page["outcomes"]["unattributed"].clone();
    let mut cursors = std::collections::BTreeSet::new();
    let mut requests = second.requests();
    loop {
        assert_eq!(page["journalWatermark"], watermark);
        rows.extend_from_slice(
            page["outcomes"]["rows"]
                .as_array()
                .context("outcome rows")?,
        );
        for section in page["reportSections"].as_array().into_iter().flatten() {
            if section["path"] == "/outcomes/unattributed" {
                unattributed = section["value"].clone();
            }
        }
        let Some(cursor) = page["outcomes"]["nextCursor"].as_str() else {
            break;
        };
        assert!(cursors.insert(cursor.to_owned()));
        review["outcome_cursor"] = json!(cursor);
        let id = format!("next-review-{}", cursors.len());
        let next = responses::mount_sse_sequence(
            &server,
            vec![
                responses::sse(vec![
                    responses::ev_response_created(&id),
                    responses::ev_function_call(&id, "usage_stats", &review.to_string()),
                    responses::ev_completed(&id),
                ]),
                responses::sse(vec![
                    responses::ev_response_created("received"),
                    responses::ev_assistant_message("result", "done"),
                    responses::ev_completed("received"),
                ]),
            ],
        )
        .await;
        restarted.submit_turn("continue the same review").await?;
        page = output(&next.requests()[1], &id)?;
        requests.extend(next.requests());
    }
    restarted.codex.shutdown_and_wait().await?;
    assert!(!cursors.is_empty());
    assert_eq!(
        rows.iter()
            .map(|row| (&row["outcomeId"], &row["effort"]["operations"]))
            .collect::<Vec<_>>(),
        vec![
            (&json!("outcome-private-a"), &json!(4)),
            (&json!("outcome-private-b"), &json!(5))
        ]
    );
    assert!(
        unattributed["operations"]
            .as_u64()
            .context("unattributed")?
            > 0
    );
    let facts = UsageJournal::new(
        test.home
            .path()
            .join(codex_usage::USAGE_DIRECTORY_NAME)
            .join("events.jsonl"),
    )
    .records()?;
    assert!(
        facts
            .iter()
            .any(|record| record.event.as_deref() == Some("model_request_finished"))
    );
    let encoded_facts = serde_json::to_string(&facts)?;
    for id in [
        "project-private-id",
        "workstream-private-id",
        "outcome-private-a",
        "outcome-private-b",
    ] {
        assert!(
            !encoded_facts.contains(id),
            "bindings are sparse, never copied onto each fact"
        );
    }
    for request in first.requests().iter().chain(requests.iter()) {
        for field in ["instructions", "metadata"] {
            let encoded = request.body_json()[field].to_string();
            for id in [
                "project-private-id",
                "workstream-private-id",
                "outcome-private-a",
                "outcome-private-b",
            ] {
                assert!(!encoded.contains(id), "no work ID injected into {field}");
            }
        }
        for name in [
            "x-codex-turn-metadata",
            "x-codex-work-context",
            "x-codex-outcome-id",
            "x-codex-project-id",
        ] {
            let header = request.header(name).unwrap_or_default();
            assert!(
                !header.contains("private-"),
                "no work ID injected into headers"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boundary_prompt_is_one_shot_and_explicit_unknown_is_retained() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let first = responses::mount_sse_sequence(
        &server,
        vec![
            responses::sse(vec![
                responses::ev_response_created("boundary-request"),
                responses::ev_function_call("boundary-call", "usage_work_boundary", "{}"),
                responses::ev_completed("boundary-request"),
            ]),
            responses::sse(vec![
                responses::ev_response_created("boundary-answer"),
                responses::ev_function_call(
                    "boundary-answer-call",
                    "usage_work_boundary",
                    &json!({"state":"unknown"}).to_string(),
                ),
                responses::ev_completed("boundary-answer"),
            ]),
            responses::sse(vec![
                responses::ev_response_created("boundary-final"),
                responses::ev_assistant_message("boundary-message", "done"),
                responses::ev_completed("boundary-final"),
            ]),
        ],
    )
    .await;
    let test = test_codex().build_with_auto_env(&server).await?;
    test.submit_turn("start an unattributed job").await?;
    let requests = first.requests();
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|request| boundary_prompt_count(request) == 1)
    );
    assert!(requests.iter().any(|request| {
        request
            .body_json()
            .to_string()
            .contains("A usage-work attribution boundary is missing")
    }));
    let first_request = requests
        .iter()
        .find(|request| request.has_function_call("boundary-call"))
        .expect("boundary request");
    let second_request = requests
        .iter()
        .find(|request| request.has_function_call("boundary-answer-call"))
        .expect("boundary answer request");
    let first_status = output(first_request, "boundary-call")?;
    assert_eq!(first_status["state"], json!("unknown"));
    assert!(first_status.get("request").is_none());
    let second_status = output(second_request, "boundary-answer-call")?;
    assert_eq!(second_status["state"], json!("unknown"));
    assert!(second_status.get("request").is_none());
    test.codex.shutdown_and_wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inherited_and_resumed_bindings_skip_boundary_prompt() -> Result<()> {
    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let first = responses::mount_sse_sequence(
        &server,
        vec![
            responses::sse(vec![
                responses::ev_response_created("parent-response"),
                responses::ev_assistant_message("parent-message", "parent done"),
                responses::ev_completed_with_tokens("parent-response", /*total_tokens*/ 11),
            ]),
            responses::sse(vec![
                responses::ev_response_created("child-response"),
                responses::ev_assistant_message("child-message", "child done"),
                responses::ev_completed_with_tokens("child-response", /*total_tokens*/ 13),
            ]),
            responses::sse(vec![
                responses::ev_response_created("resumed-response"),
                responses::ev_assistant_message("resumed-message", "resumed done"),
                responses::ev_completed_with_tokens("resumed-response", /*total_tokens*/ 17),
            ]),
        ],
    )
    .await;
    let test = test_codex()
        .with_config(|config| {
            if !is_remote_test_environment() {
                assert!(
                    std::process::Command::new("git")
                        .args(["init", "--quiet"])
                        .current_dir(config.cwd.as_path())
                        .status()
                        .expect("local checkout")
                        .success()
                );
            }
        })
        .build_with_auto_env(&server)
        .await?;
    let parent_id = test.session_configured.thread_id;
    test.thread_manager
        .usage_work(
            parent_id,
            UsageWorkAction::Set {
                native_project_id: "project-child".into(),
                workstream_id: None,
                outcome_id: None,
                expected_revision: 0,
            },
        )
        .await
        .map_err(anyhow::Error::msg)?;
    test.thread_manager
        .usage_work(
            parent_id,
            UsageWorkAction::Set {
                native_project_id: "project-child".into(),
                workstream_id: Some("stream-child".into()),
                outcome_id: Some("outcome-child".into()),
                expected_revision: 1,
            },
        )
        .await
        .map_err(anyhow::Error::msg)?;
    test.submit_turn("continue the bound parent job").await?;
    assert_eq!(boundary_prompt_count(&first.requests()[0]), 0);

    let child = test
        .thread_manager
        .spawn_internal_session(
            parent_id,
            StartThreadOptions {
                session_source: Some(SessionSource::Internal(InternalSessionSource::Guardian)),
                ..StartThreadOptions::new(test.config.clone())
            },
        )
        .await?;
    child
        .thread
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "continue the inherited child job".into(),
            text_elements: Vec::new(),
        }]))
        .await?;
    wait_for_event(&child.thread, |event| {
        matches!(event, EventMsg::TurnComplete(_))
    })
    .await;
    assert_eq!(boundary_prompt_count(&first.requests()[1]), 0);
    child.thread.shutdown_and_wait().await?;

    // The restart uses a fresh workspace. Work remains bound across the
    // boundary, while checkout capture follows the new operation directory.
    let resumed = test_codex().restart_with_auto_env(&server, &test).await?;
    resumed
        .submit_turn("continue the resumed parent job")
        .await?;
    assert_eq!(boundary_prompt_count(&first.requests()[2]), 0);
    resumed.codex.shutdown_and_wait().await?;
    let facts = UsageJournal::new(
        test.home
            .path()
            .join(codex_usage::USAGE_DIRECTORY_NAME)
            .join("events.jsonl"),
    )
    .records()?;
    let expected = if is_remote_test_environment() {
        None
    } else {
        Some(
            codex_core::usage_checkout_identity(test.config.cwd.as_path())
                .1
                .context("local checkout key")?,
        )
    };
    for (id, checkout) in [
        ("parent-response", expected.as_ref()),
        ("child-response", expected.as_ref()),
        ("resumed-response", None),
    ] {
        let finished = facts
            .iter()
            .find(|fact| {
                fact.event.as_deref() == Some("model_request_finished")
                    && fact.response_id.as_deref() == Some(id)
            })
            .context("completed request")?;
        assert_eq!(finished.worktree_key.as_ref(), checkout);
    }
    let reader = codex_usage::UsageReader::open(test.home.path())?;
    for (thread, expected_tokens) in [(parent_id, 28), (child.thread_id, 13)] {
        let report = reader.performance_review(
            codex_usage::TimeRange::all(),
            &codex_usage::UsageFilter::default().for_thread(thread.to_string()),
        )?;
        let outcomes = &report["outcomes"];
        let row = &outcomes["rows"][0];
        assert_eq!(
            json!([
                outcomes["totalRows"],
                row["nativeProjectId"],
                row["workstreamId"],
                row["outcomeId"],
                row["effort"]["providerTotalTokens"]["measured"],
                outcomes["unattributed"]["providerTotalTokens"]["measured"]
            ]),
            json!([
                1,
                "project-child",
                "stream-child",
                "outcome-child",
                expected_tokens,
                0
            ])
        );
    }
    Ok(())
}
