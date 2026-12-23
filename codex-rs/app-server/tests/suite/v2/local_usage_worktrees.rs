//! Public checkout identity and reporting over a private app-server home.
use super::*;
use app_test_support::MockResponsesConfig;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::UserInput;
use codex_features::Feature;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use std::process::Command;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

async fn identity(
    server: &mut TestAppServer,
    path: &Path,
) -> Result<LocalUsageRepositoryIdentityResponse> {
    let response: LocalUsageRepositoryIdentityResponse = server
        .request(|request_id| ClientRequest::LocalUsageRepositoryIdentity {
            request_id,
            params: LocalUsageRepositoryIdentityParams {
                path: path.to_string_lossy().into_owned(),
                contract_version: Some(1),
            },
        })
        .await?;
    assert!(!serde_json::to_string(&response)?.contains(path.to_string_lossy().as_ref()));
    Ok(response)
}

async fn summary(
    server: &mut TestAppServer,
    params: LocalUsageSummaryParams,
) -> Result<LocalUsageSummaryResponse> {
    server
        .request(|request_id| ClientRequest::LocalUsageSummary { request_id, params })
        .await
}

#[tokio::test]
async fn local_usage_tracks_each_turn_in_real_linked_checkouts_after_restart() -> Result<()> {
    let home = TempDir::new()?;
    let primary = fixture_repository()?;
    let other = TempDir::new()?;
    let linked = other.path().join("private-checkout");
    let git = |cwd: &Path| {
        let mut command = Command::new("git");
        command.current_dir(cwd).args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
        ]);
        command
    };
    assert!(
        git(primary.path())
            .args([
                "commit",
                "--quiet",
                "--no-gpg-sign",
                "--allow-empty",
                "-m",
                "root"
            ])
            .status()?
            .success()
    );
    assert!(
        git(primary.path())
            .args(["worktree", "add", "--quiet", "--detach"])
            .arg(&linked)
            .status()?
            .success()
    );
    let nested = linked.join("private-folder");
    std::fs::create_dir(&nested)?;
    let cmd = if cfg!(windows) {
        "$line = Read-Host; Write-Output \"received-$line\""
    } else {
        "read -r line; printf 'received-%s\\n' \"$line\""
    };
    let command = json!({"cmd":cmd,"workdir":nested,"tty":true,"yield_time_ms":100});
    let responses = responses::start_mock_server().await;
    let index = AtomicUsize::new(0);
    let requests = responses::mount_response_handler(&responses, move |request| {
        let (id, event, tokens) = match index.fetch_add(1, Ordering::Relaxed) {
            0 => (
                "command",
                responses::ev_function_call("local-command", "exec_command", &command.to_string()),
                5,
            ),
            1 => {
                let session_id = request
                    .function_call_output_text("local-command")
                    .expect("terminal output")
                    .lines()
                    .find_map(|line| line.strip_prefix("Process running with session ID "))
                    .expect("live terminal")
                    .parse::<i32>()
                    .unwrap();
                let input =
                    json!({"session_id":session_id,"chars":"checkout\n","yield_time_ms":5000});
                (
                    "input",
                    responses::ev_function_call("input", "write_stdin", &input.to_string()),
                    7,
                )
            }
            2 => {
                let missing = json!({"session_id":-1,"chars":""});
                (
                    "missing",
                    responses::ev_function_call("missing", "write_stdin", &missing.to_string()),
                    3,
                )
            }
            3 => (
                "first",
                responses::ev_assistant_message("msg-first", "done"),
                11,
            ),
            4 => (
                "second",
                responses::ev_assistant_message("msg-second", "done"),
                17,
            ),
            _ => panic!("unexpected model request"),
        };
        responses::sse_response(responses::sse(vec![
            responses::ev_response_created(id),
            event,
            responses::ev_completed_with_tokens(id, tokens),
        ]))
    })
    .await;
    MockResponsesConfig::new(&responses.uri())
        .enable_feature(Feature::UnifiedExec)
        .write(home.path())?;
    // Both checkouts are local to the app host, even under a remote executor test run.
    let start = || {
        TestAppServer::builder()
            .with_codex_home(home.path())
            .without_auto_env()
    };
    let mut server = start().build_initialized().await?;
    let a = identity(&mut server, primary.path()).await?;
    let b = identity(&mut server, &linked).await?;
    assert!(a.repository_id.is_some() && a.worktree_key.is_some() && b.worktree_key.is_some());
    assert_eq!(a.repository_id, b.repository_id);
    assert_ne!(a.worktree_key, b.worktree_key);
    assert_eq!(b, identity(&mut server, &nested).await?);
    let started: ThreadStartResponse = server
        .request(|request_id| ClientRequest::ThreadStart {
            request_id,
            params: ThreadStartParams {
                cwd: Some(primary.path().to_string_lossy().into_owned()),
                ..Default::default()
            },
        })
        .await?;
    let from = chrono::Utc::now().timestamp_millis();
    for path in [primary.path(), nested.as_path()] {
        server
            .start_turn_and_wait_for_completion(TurnStartParams {
                thread_id: started.thread.id.clone(),
                cwd: Some(path.to_path_buf()),
                input: vec![UserInput::Text {
                    text: "private input".into(),
                    text_elements: vec![],
                }],
                ..Default::default()
            })
            .await?;
    }
    let to = chrono::Utc::now().timestamp_millis() + 1;
    let requests = requests.requests();
    assert_eq!(requests.len(), 5);
    let input = requests[2]
        .function_call_output_text("input")
        .context("terminal response")?;
    assert!(input.contains("received-checkout"), "{input}");
    assert!(server.shutdown_gracefully().await?.success());
    assert!(
        git(&linked)
            .args(["checkout", "--quiet", "-b", "private-branch"])
            .status()?
            .success()
    );
    let mut server = start().build_initialized().await?;
    assert_eq!(b, identity(&mut server, &linked).await?);
    let clone = other.path().join("private-clone");
    assert!(
        git(primary.path())
            .args(["clone", "--quiet", "."])
            .arg(&clone)
            .status()?
            .success()
    );
    let separate = identity(&mut server, &clone).await?;
    assert_ne!(a.repository_id, separate.repository_id);
    assert_ne!(a.worktree_key, separate.worktree_key);
    std::fs::remove_dir(&nested)?;
    assert!(
        git(primary.path())
            .args(["worktree", "remove"])
            .arg(&linked)
            .status()?
            .success()
    );
    assert!(
        git(primary.path())
            .args(["worktree", "add", "--quiet", "--detach"])
            .arg(&linked)
            .status()?
            .success()
    );
    let replacement = identity(&mut server, &linked).await?;
    assert_eq!(b.repository_id, replacement.repository_id);
    assert!(replacement.worktree_key.is_some());
    assert_ne!(b.worktree_key, replacement.worktree_key);
    let mut params = LocalUsageSummaryParams {
        from_at_ms: Some(from),
        to_at_ms: Some(to),
        repository_id: a.repository_id.clone(),
        thread_id: Some(started.thread.id),
        include_review: true,
        record_limit: 50,
        operation_limit: 50,
        ..Default::default()
    };
    for (key, total, observations, tools) in [
        (a.worktree_key.unwrap(), 26, 4, 0),
        (b.worktree_key.unwrap(), 17, 1, 2),
    ] {
        params.worktree_keys = Some(vec![key.clone()]);
        let result = summary(&mut server, params.clone()).await?;
        params.expected_snapshot = Some(result.snapshot.source_watermark.clone());
        assert_eq!(result.report["providerTokens"][0]["exactTokens"], total);
        assert_eq!(
            result.report["worktreeCoverage"]["assignedTokenObservationCount"],
            observations
        );
        assert_eq!(result.report["worktrees"][0]["worktreeKey"], key);
        assert_eq!(result.report["worktrees"][0]["toolCount"], tools);
        for rows in [
            result.observations.as_ref().unwrap(),
            result.operations.as_ref().unwrap(),
        ] {
            assert!(!rows.is_empty());
            assert!(rows.iter().all(|row| row["worktree_key"] == key));
        }
        let json = serde_json::to_string(&result)?;
        for private in [
            "private-checkout",
            "private-folder",
            "private-branch",
            "private input",
        ] {
            assert!(!json.contains(private));
        }
    }
    // Unknown terminal IDs have no checkout, even when the turn is in a repository.
    params.repository_id = None;
    params.worktree_keys = Some(Vec::new());
    params.include_unassigned = Some(true);
    let missing = summary(&mut server, params).await?;
    let unassigned = missing.operations.unwrap();
    assert_eq!(
        unassigned
            .iter()
            .filter_map(|row| row["tool"].as_str())
            .collect::<Vec<_>>(),
        ["write_stdin"]
    );
    assert!(unassigned.iter().all(|row| row["worktree_key"].is_null()));
    Ok(())
}

#[tokio::test]
async fn local_usage_selects_exact_sets_and_legacy_gaps_across_both_projections() -> Result<()> {
    let home = TempDir::new()?;
    let repo = fixture_repository()?;
    let mut server = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    let identity = identity(&mut server, repo.path()).await?;
    let repository = identity.repository_id.context("repository identity")?;
    let a = identity.worktree_key.context("checkout identity")?;
    let b = format!(
        "{}{}",
        &a[..a.len() - 1],
        if a.ends_with('0') { '1' } else { '0' }
    );
    assert!(server.shutdown_gracefully().await?.success());
    let base = (chrono::Utc::now().timestamp_millis() - 10_000).max(1_796_947_200_000);
    let mut store = UsageStore::open(home.path())?;
    let fixture = |id, total| fixture_fact(id, "thread", "turn", &repository, base, total);
    let mut priced = fixture("priced", 120);
    priced.worktree_key = Some(a.clone());
    priced.context_size = Some(UsageContextSize {
        prompt_tokens: Some(120),
        context_tokens: Some(120),
        cache_tokens: Some(0),
        context_window_tokens: Some(4096),
        ..Default::default()
    });
    priced.cost_provenance = Some(price_observation(
        PricingRequest {
            model: "gpt-6.1-sol",
            provider_name: "OpenAI",
            provider: PricingProvider::OpenAiDirect,
            service_tier: Some("priority"),
            region: None,
            input_tokens: 120,
            cached_tokens: 0,
            write_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            observed_at_ms: base,
        },
        /*metadata*/ None,
    ));
    let mut second = fixture("second", 31);
    second.worktree_key = Some(b.clone());
    for fact in [fixture("unassigned", 7), priced, second] {
        store.append_record(fact)?;
    }
    UsagePublisher::open_at(store.root())?.publish_batch(JournalReadLimits {
        max_bytes: 1024 * 1024,
        max_entries: 64,
    })?;
    headline::publish(store.root())?;
    drop(store);
    let mut server = TestAppServer::builder()
        .with_codex_home(home.path())
        .without_auto_env()
        .build_initialized()
        .await?;
    for include_review in [false, true] {
        let mut params = LocalUsageSummaryParams {
            repository_id: Some(repository.clone()),
            from_at_ms: Some(base),
            to_at_ms: Some(base + 3_000),
            include_review,
            ..Default::default()
        };
        for (keys, unassigned, tokens, assigned, missing) in [
            (None, None, 158, 2, 1),
            (Some(vec![a.clone()]), None, 120, 1, 0),
            (
                Some(vec![b.clone(), a.clone(), a.clone()]),
                Some(false),
                151,
                2,
                0,
            ),
            (None, Some(false), 151, 2, 0),
            (Some(vec![b.clone()]), Some(true), 38, 1, 1),
            (Some(vec![]), Some(true), 7, 0, 1),
            (Some(vec![]), Some(false), 0, 0, 0),
        ] {
            params.worktree_keys = keys;
            params.include_unassigned = unassigned;
            let result = summary(&mut server, params.clone()).await?;
            if let Some(expected) = &params.expected_snapshot {
                assert_eq!(&result.snapshot.source_watermark, expected);
            }
            params.expected_snapshot = Some(result.snapshot.source_watermark.clone());
            let report = &result.report;
            assert_eq!(report["worktreeAttributionVersion"], 1);
            assert_eq!(
                report["filters"]["includeUnassigned"],
                unassigned.unwrap_or(params.worktree_keys.is_none())
            );
            let selected = params
                .worktree_keys
                .as_ref()
                .map(|keys| keys.iter().collect::<std::collections::BTreeSet<_>>());
            assert_eq!(report["filters"]["worktreeKeys"], json!(selected));
            assert_eq!(report["providerTokens"][0]["measuredTokens"], tokens);
            assert_eq!(result.summary["inputTokens"], tokens);
            if !include_review {
                assert!(report["counts"].is_null() && report["worktreeCoverage"].is_null());
                continue;
            }
            assert_eq!(
                report["worktreeCoverage"],
                json!({
                    "assignedOperationCount":assigned,"unassignedOperationCount":missing,
                    "assignedTokenObservationCount":assigned,"unassignedTokenObservationCount":missing
                })
            );
            assert_eq!(report["worktrees"].as_array().unwrap().len(), assigned);
            assert_eq!(report["counts"]["operations"], assigned + missing);
            if tokens == 120 {
                assert_eq!(
                    report["worktrees"][0],
                    json!({
                        "worktreeKey":a,"repositoryKey":repository,"label":format!("Checkout {}", &a[a.len()-8..]),
                        "operationCount":1,"modelRequestCount":1,"toolCount":0,"totalTokens":120,
                        "unknownTokenObservations":0
                    })
                );
                assert_eq!(report["cost"]["estimatedUsdMicros"], 480);
                assert_eq!(report["contextSize"]["promptTokens"]["measured"], 120);
                assert!(
                    !report["cost"]["rateCardRefs"]
                        .as_array()
                        .unwrap()
                        .is_empty()
                );
                assert_eq!(report["timing"]["wallTimeMs"]["measured"], 1_000);
            }
        }
        if include_review {
            params.record_limit = 1;
            params.operation_limit = 1;
            params.worktree_keys = Some(vec![a.clone(), b.clone()]);
            let page = summary(&mut server, params.clone()).await?;
            assert_eq!(page.observations.unwrap()[0]["worktree_key"], a);
            assert_eq!(page.operations.unwrap()[0]["worktree_key"], a);
            params.records_after = Some(page.next_records_cursor.context("more records")?);
            params.operations_after = Some(page.next_operations_cursor.context("more operations")?);
            let mut unknown = fixture("unknown", 13);
            unknown.worktree_key = Some(b.clone());
            unknown.provider_total_tokens = None;
            UsageJournal::new(
                home.path()
                    .join(codex_usage::USAGE_DIRECTORY_NAME)
                    .join("events.jsonl"),
            )
            .append_record(unknown)?;
            let next = summary(&mut server, params.clone()).await?;
            assert_eq!(
                next.snapshot.source_watermark,
                page.snapshot.source_watermark
            );
            assert_eq!(next.observations.unwrap()[0]["worktree_key"], b);
            assert_eq!(next.operations.unwrap()[0]["worktree_key"], b);
            assert!(next.next_records_cursor.is_none() && next.next_operations_cursor.is_none());
            let fresh = summary(
                &mut server,
                LocalUsageSummaryParams {
                    worktree_keys: Some(vec![b.clone()]),
                    include_review: true,
                    repository_id: Some(repository.clone()),
                    from_at_ms: Some(base),
                    to_at_ms: Some(base + 3_000),
                    ..Default::default()
                },
            )
            .await?;
            assert_eq!(fresh.report["worktrees"][0]["totalTokens"], Value::Null);
            assert_eq!(fresh.report["worktrees"][0]["unknownTokenObservations"], 1);
            assert_eq!(fresh.report["providerTokens"][0]["measuredTokens"], 31);
        }
    }
    Ok(())
}
