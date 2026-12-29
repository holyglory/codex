//! Exercise sparse control, durable capture and the public usage reader together.
use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::create_mock_responses_server_repeating_assistant;
use codex_app_server::INVALID_PARAMS_ERROR_CODE;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::JSONRPCErrorError;
use codex_app_server_protocol::LocalUsageBindingStatusParams;
use codex_app_server_protocol::LocalUsageBindingStatusResponse;
use codex_app_server_protocol::LocalUsageBindingTransitionParams;
use codex_app_server_protocol::LocalUsageBindingTransitionResponse;
use codex_app_server_protocol::LocalUsageSummaryParams;
use codex_app_server_protocol::LocalUsageSummaryResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::UserInput;
use codex_usage::UsageRecord;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use tempfile::TempDir;

use super::local_usage::fixture_fact;

fn captured_pair(finish: UsageRecord) -> [UsageRecord; 2] {
    let mut start = finish.clone();
    start.id = format!(
        "{}-started",
        start.operation_id.as_deref().expect("fixture operation ID")
    );
    start.event = Some("model_request_started".into());
    start.observed_at_ms = start.started_at_ms;
    start.observed_at = start
        .started_at_ms
        .expect("fixture start time")
        .div_euclid(1_000);
    start.ended_at_ms = None;
    start.ended_at = None;
    start.duration_ms = None;
    start.outcome = None;
    start.input_tokens = 0;
    start.output_tokens = 0;
    start.provider_total_tokens = None;
    [start, finish]
}

async fn invalid_request(
    server: &mut TestAppServer,
    method: &str,
    params: Value,
) -> Result<JSONRPCErrorError> {
    let request_id = server.send_request(method, Some(params)).await?;
    let result = server
        .read_stream_until_error_message(RequestId::Integer(request_id))
        .await?;
    assert_eq!(result.error.code, INVALID_PARAMS_ERROR_CODE);
    Ok(result.error)
}

#[tokio::test]
async fn local_usage_sparse_switches_survive_restart_and_do_not_scale_with_operations() -> Result<()>
{
    let home = TempDir::new()?;
    let responses = create_mock_responses_server_repeating_assistant("fixture complete").await;
    MockResponsesConfig::new(&responses.uri()).write(home.path())?;
    let mut server = TestAppServer::builder()
        .with_codex_home(home.path())
        .build_initialized()
        .await?;
    let started = server.start_thread(ThreadStartParams::default()).await?;
    let thread = started.thread.id.as_str();
    server
        .start_turn_and_wait_for_completion(TurnStartParams {
            thread_id: thread.into(),
            input: vec![UserInput::Text {
                text: "persist the fixture thread".into(),
                text_elements: vec![],
            }],
            ..Default::default()
        })
        .await?;
    let base = chrono::Utc::now().timestamp_millis().max(1_796_947_200_000);
    let initial: LocalUsageBindingStatusResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingStatus {
            request_id,
            params: LocalUsageBindingStatusParams {
                version: None,
                thread_id: thread.into(),
            },
        })
        .await?;
    assert_eq!(
        serde_json::to_value(&initial)?,
        json!({"version":1,"revision":0,"transition":null})
    );
    invalid_request(
        &mut server,
        "localUsage/bindingStatus",
        json!({"version":2,"threadId":thread}),
    )
    .await?;
    invalid_request(
        &mut server,
        "localUsage/bindingStatus",
        json!({"threadId":"00000000-0000-4000-8000-000000000001"}),
    )
    .await?;
    let invalid_id = invalid_request(
        &mut server,
        "localUsage/bindingStatus",
        json!({"threadId":"private invalid thread"}),
    )
    .await?;
    assert!(!invalid_id.message.contains("private invalid thread"));
    let params = |expected_revision, outcome: Option<&str>| LocalUsageBindingTransitionParams {
        version: 1,
        native_project_id: outcome.map(|_| "project".into()),
        thread_id: thread.into(),
        workstream_id: outcome.map(|_| "workstream".into()),
        outcome_id: outcome.map(str::to_owned),
        expected_revision,
    };
    let mut unloaded = params(/*expected_revision*/ 0, Some("unloaded"));
    unloaded.thread_id = "00000000-0000-4000-8000-000000000001".into();
    invalid_request(
        &mut server,
        "localUsage/bindingTransition",
        serde_json::to_value(unloaded)?,
    )
    .await?;
    let mut unsupported = params(/*expected_revision*/ 0, Some("unsupported"));
    unsupported.version = 2;
    invalid_request(
        &mut server,
        "localUsage/bindingTransition",
        serde_json::to_value(unsupported)?,
    )
    .await?;
    let project_only = LocalUsageBindingTransitionParams {
        native_project_id: Some("project".into()),
        ..params(/*expected_revision*/ 0, /*outcome*/ None)
    };
    let initial_project: LocalUsageBindingTransitionResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingTransition {
            request_id,
            params: project_only,
        })
        .await?;
    assert_eq!(initial_project.revision, 1);
    codex_usage::capture_records(
        home.path(),
        captured_pair(fixture_fact(
            "before", thread, "turn", "repo", base, /*tokens*/ 5,
        ))
        .into(),
    )?;
    let first: LocalUsageBindingTransitionResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingTransition {
            request_id,
            params: params(/*expected_revision*/ 1, Some("job-a")),
        })
        .await?;
    assert_eq!(first.revision, 2);
    assert!(first.effective_capture_sequence > initial_project.effective_capture_sequence);
    for expected_revision in [1, 2] {
        let repeated: LocalUsageBindingTransitionResponse = server
            .request(|request_id| ClientRequest::LocalUsageBindingTransition {
                request_id,
                params: params(expected_revision, Some("job-a")),
            })
            .await?;
        assert_eq!(
            repeated, first,
            "lost receipt and unchanged binding return the actual existing revision"
        );
    }
    let mut forged = serde_json::to_value(params(/*expected_revision*/ 2, Some("forged")))?;
    forged["source"] = json!("verified_user");
    forged["authority"] = json!("verified_assignment");
    invalid_request(&mut server, "localUsage/bindingTransition", forged).await?;
    let encoded_before = std::fs::metadata(home.path().join("usage-v2/work-bindings.jsonl"))?.len();
    let records = (0..300).map(|index| {
        fixture_fact(
            &format!("a-{index}"),
            thread,
            "turn",
            "repo",
            base,
            /*tokens*/ 1,
        )
    });
    let mut retry = fixture_fact("retry", thread, "turn", "repo", base, /*tokens*/ 10);
    retry.account_id = Some("failover-account".into());
    retry.attempt_number = Some(2);
    retry.retry_of_operation_id = Some("a-0".into());
    let mut compaction = fixture_fact(
        "compaction",
        thread,
        "compact-turn",
        "repo",
        base,
        /*tokens*/ 11,
    );
    compaction.model = Some("compaction-model".into());
    let [compaction_start, compaction_finish] = captured_pair(compaction);
    let mut records = records
        .chain([retry])
        .flat_map(captured_pair)
        .collect::<Vec<_>>();
    records.push(compaction_start);
    codex_usage::capture_records(home.path(), records)?;
    assert_eq!(
        std::fs::metadata(home.path().join("usage-v2/work-bindings.jsonl"))?.len(),
        encoded_before
    );
    // A different scope in the same repository cannot inherit the assignment.
    codex_usage::capture_records(
        home.path(),
        captured_pair(fixture_fact(
            "other",
            "other-thread",
            "turn",
            "repo",
            base,
            /*tokens*/ 7,
        ))
        .into(),
    )?;
    assert!(server.shutdown_gracefully().await?.success());
    drop(server);
    let mut server = TestAppServer::builder()
        .with_codex_home(home.path())
        .build_initialized()
        .await?;
    let resume_id = server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: thread.into(),
            ..Default::default()
        })
        .await?;
    let resumed_thread: ThreadResumeResponse = server.read_response(resume_id).await?;
    assert_eq!(resumed_thread.thread.id, thread);
    let resumed: LocalUsageBindingStatusResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingStatus {
            request_id,
            params: LocalUsageBindingStatusParams {
                version: Some(1),
                thread_id: thread.into(),
            },
        })
        .await?;
    assert_eq!(resumed.revision, first.revision);
    assert_eq!(
        resumed.transition.as_ref().unwrap().source,
        "agent_declared"
    );
    assert_eq!(
        resumed.transition.as_ref().unwrap().authority,
        "agent_declared"
    );
    codex_usage::capture_records(
        home.path(),
        captured_pair(fixture_fact(
            "resumed",
            thread,
            "resumed-turn",
            "repo",
            base,
            /*tokens*/ 12,
        ))
        .into(),
    )?;
    let second: LocalUsageBindingTransitionResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingTransition {
            request_id,
            params: params(/*expected_revision*/ 2, Some("job-b")),
        })
        .await?;
    assert!(second.effective_capture_sequence > first.effective_capture_sequence);
    codex_usage::capture_record(home.path(), compaction_finish)?;
    let [start, mut finish] = captured_pair(
        fixture_fact(
            "exception",
            thread,
            "turn-b",
            "repo",
            base,
            /*tokens*/ 30,
        )
        .with_activity("integration_testing", "testing"),
    );
    finish.input_tokens = 25;
    finish.cached_input_tokens = 5;
    finish.cache_write_input_tokens = Some(3);
    finish.output_tokens = 5;
    finish.reasoning_output_tokens = 2;
    let price = |fact: &UsageRecord, metadata: Option<&Value>| -> Result<_> {
        Ok(codex_usage::price_observation(
            codex_usage::PricingRequest {
                model: "gpt-6.3-astra",
                provider_name: "OpenAI",
                provider: codex_usage::PricingProvider::OpenAiDirect,
                service_tier: Some("standard"),
                region: None,
                input_tokens: fact.input_tokens.try_into()?,
                cached_tokens: fact.cached_input_tokens.try_into()?,
                write_tokens: fact.cache_write_input_tokens.unwrap().try_into()?,
                output_tokens: fact.output_tokens.try_into()?,
                reasoning_tokens: fact.reasoning_output_tokens.try_into()?,
                observed_at_ms: base + 2_000,
            },
            metadata,
        ))
    };
    finish.cost_provenance = Some(price(
        &finish,
        Some(
            &json!({"input_tokens_details":{"cache_write_tokens_details":{
            "ttl_30m_tokens":2,"ttl_12h_tokens":1}}}),
        ),
    )?);
    let mut records = captured_pair(fixture_fact(
        "b", thread, "turn-b", "repo", base, /*tokens*/ 20,
    ))
    .to_vec();
    records.extend([start, finish]);
    codex_usage::capture_records(home.path(), records)?;
    // A delayed retry belongs to its original operation even after a real switch.
    let mut late_retry = fixture_fact(
        "late-retry",
        thread,
        "turn-b",
        "repo",
        base,
        /*tokens*/ 13,
    );
    late_retry.retry_of_operation_id = Some("a-0".into());
    late_retry.attempt_number = Some(2);
    let mut unknown_retry = fixture_fact(
        "unknown-retry",
        thread,
        "turn-b",
        "repo",
        base,
        /*tokens*/ 17,
    );
    unknown_retry.retry_of_operation_id = Some("missing-predecessor".into());
    let [retry_start, mut retry_finish] = captured_pair(late_retry);
    retry_finish.cache_write_input_tokens = Some(0);
    retry_finish.cost_provenance = Some(price(&retry_finish, /*metadata*/ None)?);
    let mut records = vec![retry_start, retry_finish];
    records.push(unknown_retry); // A terminal without an observed start stays unattributed.
    codex_usage::capture_records(home.path(), records)?;
    let cleared: LocalUsageBindingTransitionResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingTransition {
            request_id,
            params: params(/*expected_revision*/ 3, None),
        })
        .await?;
    let repeated: LocalUsageBindingTransitionResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingTransition {
            request_id,
            params: params(/*expected_revision*/ 3, None),
        })
        .await?;
    assert_eq!(cleared, repeated);
    codex_usage::capture_records(
        home.path(),
        captured_pair(fixture_fact(
            "cleared", thread, "turn-c", "repo", base, /*tokens*/ 40,
        ))
        .into(),
    )?;
    invalid_request(
        &mut server,
        "localUsage/bindingTransition",
        serde_json::to_value(params(/*expected_revision*/ 1, Some("stale")))?,
    )
    .await?;
    let status: LocalUsageBindingStatusResponse = server
        .request(|request_id| ClientRequest::LocalUsageBindingStatus {
            request_id,
            params: LocalUsageBindingStatusParams {
                version: None,
                thread_id: thread.into(),
            },
        })
        .await?;
    assert_eq!(status.revision, 4);
    assert_eq!(status.transition.unwrap().native_project_id, None);
    // Before testing an operation-specific override, read the sparse
    // assignment on its own. Project-only facts keep their project and no outcome.
    let sparse: LocalUsageSummaryResponse = server
        .request(|request_id| ClientRequest::LocalUsageSummary {
            request_id,
            params: LocalUsageSummaryParams {
                from_at_ms: Some(base),
                to_at_ms: Some(base + 3_000),
                repository_id: Some("repo".into()),
                include_review: true,
                ..Default::default()
            },
        })
        .await?;
    let groups = &sparse.review.as_ref().unwrap()["outcomes"];
    let rows = groups["rows"].as_array().unwrap();
    let job_a = rows.iter().find(|row| row["outcomeId"] == "job-a").unwrap();
    let job_b = rows.iter().find(|row| row["outcomeId"] == "job-b").unwrap();
    assert_eq!(
        json!({
            "stream":job_b["workstreamId"],
            "tokens":job_b["effort"]["providerTotalTokens"]["measured"],
            "unassigned":groups["unattributed"]["providerTotalTokens"]["measured"],
            "cost":job_b["effort"]["cost"]["estimated_usd_micros"],
            "activities":job_b["effort"]["activities"].as_object().unwrap().keys().collect::<std::collections::BTreeSet<_>>()
        }),
        json!({"stream":"workstream","tokens":50,"unassigned":69,"cost":378,"activities":["coding","integration_testing"]})
    );
    let assigned_cost = &job_b["effort"]["cost"];
    assert_eq!(assigned_cost["priced_observations"], 1);
    assert_eq!(assigned_cost["unknown_tokens"], 20);
    let retry_cost = &job_a["effort"]["cost"];
    assert_eq!(retry_cost["estimated_usd_micros"], 104);
    assert_eq!(retry_cost["priced_observations"], 1);
    assert_eq!(
        retry_cost["rate_card_refs"],
        assigned_cost["rate_card_refs"]
    );
    assert_eq!(groups["totals"]["cost"]["priced_observations"], 2);
    assert_eq!(groups["totals"]["cost"]["estimated_usd_micros"], 482);
    let declaration = serde_json::from_value(
        json!({"schemaVersion":1,"operationId":"exception","capturedAtMs":base,
        "workContext":{"schemaVersion":1,"id":"exception-context","repositoryId":null,"nativeProjectId":"project",
            "threadId":thread,"turnId":"turn-b","workstreamId":"workstream","outcomeId":"exception-job","experimentRef":null}}),
    )?;
    let response: LocalUsageSummaryResponse = server
        .request(|request_id| ClientRequest::LocalUsageSummary {
            request_id,
            params: LocalUsageSummaryParams {
                from_at_ms: Some(base),
                to_at_ms: Some(base + 3_000),
                repository_id: Some("repo".into()),
                include_review: true,
                work_context_bindings: Some(vec![declaration]),
                ..Default::default()
            },
        })
        .await?;
    let outcomes = &response.review.as_ref().unwrap()["outcomes"];
    assert_eq!(outcomes["totals"]["providerTotalTokens"]["measured"], 465);
    assert_eq!(
        outcomes["attributed"]["providerTotalTokens"]["measured"],
        396
    );
    assert_eq!(
        outcomes["unattributed"]["providerTotalTokens"]["measured"],
        69
    );
    let report = response.review.as_ref().unwrap();
    let testing = report["activities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["activity"] == "integration_testing")
        .unwrap();
    let exception = outcomes["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["outcomeId"] == "exception-job")
        .unwrap();
    let cost = &exception["effort"]["cost"];
    for key in [
        "rate_card_refs",
        "estimated_usd_micros",
        "input_usd_micros",
        "cached_input_usd_micros",
        "cache_write_usd_micros",
        "output_usd_micros",
    ] {
        assert_eq!(assigned_cost[key], cost[key], "same observation for {key}");
    }
    assert_eq!(testing["cost"], *cost);
    assert_eq!(
        exception["effort"]["activities"],
        json!({"integration_testing":{"measured":30,"exact":30,"unknown":0}})
    );
    assert_eq!(
        json!({
            "tokens":[cost["input_tokens"],cost["uncached_input_tokens"],cost["cached_input_tokens"],cost["cache_write_tokens"],cost["output_tokens"],cost["reasoning_tokens"]],
            "charges":[cost["input_usd_micros"],cost["cached_input_usd_micros"],cost["cache_write_usd_micros"],cost["output_usd_micros"],cost["reasoning_usd_micros"]],
            "total":cost["estimated_usd_micros"],"cards":cost["rate_card_refs"],
            "coverage":[cost["status"],cost["priced_observations"],cost["unknown_observations"],cost["unknown_tokens"]]
        }),
        json!({"tokens":[25,17,5,3,5,2],"charges":[136,2,40,200,80],"total":378,
        "cards":["openai-api-2026-12-11-v1:gpt-6.3-astra:standard:short@openai-api-2026-12-11-v1"],
        "coverage":["complete",1,0,0]})
    );
    assert_eq!(outcomes["totals"]["cost"], groups["totals"]["cost"]);
    assert_eq!(outcomes["unattributed"]["cost"]["unknown_tokens"], 69);
    assert_eq!(
        report["time"]["request_to_delivery"],
        json!({"measured_ms":0,"unknown_intervals":1})
    );
    let actual = outcomes["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["outcomeId"].as_str().unwrap(),
                row["effort"]["providerTotalTokens"]["measured"]
                    .as_u64()
                    .unwrap(),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        actual,
        std::collections::BTreeMap::from([("job-a", 346), ("job-b", 20), ("exception-job", 30)])
    );
    assert_eq!(response.report["workBindings"]["boundOperations"], 307);
    assert_eq!(response.report["workBindings"]["unknownOperations"], 3);
    let elapsed = json!({"measured":1_000,"exact":1_000,"unknown":0});
    let active = json!({"measured":2_000,"exact":2_000,"unknown":0});
    assert_eq!(
        json!({"totals":[outcomes["totals"]["elapsedExecutionMs"],outcomes["totals"]["activeAgentMs"]],
            "attributed":[outcomes["attributed"]["elapsedExecutionMs"],outcomes["attributed"]["activeAgentMs"]],
            "unattributed":[outcomes["unattributed"]["elapsedExecutionMs"],outcomes["unattributed"]["activeAgentMs"]],
            "rows":outcomes["rows"].as_array().unwrap().iter().map(|row|
                (row["outcomeId"].as_str().unwrap(),row["effort"]["elapsedExecutionMs"].clone()))
                .collect::<std::collections::BTreeMap<_,_>>()}),
        json!({"totals":[elapsed,active],"attributed":[elapsed,elapsed],"unattributed":[elapsed,active],
            "rows":{"job-a":elapsed,"job-b":elapsed,"exception-job":elapsed}})
    );
    assert_eq!(
        response.operation_bindings.len(),
        1,
        "native assignment must remain sparse"
    );
    let transitions = codex_usage::read_work_binding_transitions(home.path())?;
    assert_eq!(
        transitions.len(),
        4,
        "one durable event per accepted job switch"
    );
    assert_eq!(transitions.last().unwrap().update.native_project_id, None);
    let facts =
        codex_usage::UsageJournal::new(home.path().join("usage-v2/events.jsonl")).records()?;
    assert!(
        facts
            .iter()
            .all(|fact| serde_json::to_string(fact).unwrap().find("job-a").is_none())
    );
    let native = codex_usage::UsageReader::open(home.path())?.performance_review(
        codex_usage::TimeRange::from_millis(base, base + 3_000)?,
        &codex_usage::UsageFilter::default().for_repository("repo"),
    )?;
    assert_eq!(native["workBindings"]["boundOperations"], 307);
    assert_eq!(
        native["outcomes"]["attributed"]["providerTotalTokens"]["measured"],
        396
    );
    assert_eq!(
        native["outcomes"]["unattributed"]["providerTotalTokens"]["measured"],
        69
    );
    eprintln!(
        "sparse attribution fixture: 310 operations, 4 transitions, 0 operation/model metadata additions; transition bytes unchanged across 302 operations"
    );
    Ok(())
}
