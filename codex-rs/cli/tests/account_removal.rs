use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::write_managed_chatgpt_profiles;
use chrono::Utc;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;
use codex_account_registry::RegistryStore;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::DynamicToolFunctionSpec;
use codex_app_server_protocol::DynamicToolSpec;
use codex_app_server_protocol::ServerRequest;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnCompletedNotification;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::UserInput;
use codex_config::types::AuthCredentialsStoreMode;
use codex_core::config::ConfigBuilder;
use codex_features::Feature;
use codex_login::AuthKeyringBackendKind;
use codex_login::ProfileAuthRouter;
use codex_login::ProfileAuthRouterError;
use codex_login::ProfileAuthStorage;
use codex_protocol::ThreadId;
use codex_protocol::auth::AuthMode;
use codex_protocol::shell_environment::CODEX_THREAD_ID_ENV_VAR;
use codex_protocol::shell_environment::CODEX_TOOL_CALL_ID_ENV_VAR;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::BufReader;
use tokio::process::Command;
use tokio::time::timeout;
use wiremock::Mock;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

const DEADLINE: Duration = Duration::from_secs(30);

fn setup(home: &Path, aliases: &[&str]) -> Result<(RegistryStore, ProfileAuthStorage)> {
    std::fs::write(
        home.join("config.toml"),
        "cli_auth_credentials_store = \"file\"\n",
    )?;
    let mut registry = AccountRegistry::default();
    let mut first = None;
    for alias in aliases {
        let account = AccountMetadata::new(alias.parse()?, AuthMode::ApiKey, Utc::now());
        let profile = ProfileAuthStorage::new(
            home,
            account.id.clone(),
            AuthCredentialsStoreMode::File,
            AuthKeyringBackendKind::default(),
        )?;
        profile.save(&serde_json::from_value(
            json!({"OPENAI_API_KEY": format!("{alias}-key")}),
        )?)?;
        first.get_or_insert(profile);
        registry.accounts.push(account);
    }
    registry.default_account_id = Some(registry.accounts[0].id.clone());
    let store = RegistryStore::new(home);
    store.create(&registry)?;
    Ok((store, first.context("at least one account")?))
}

fn remove(home: &Path) -> Result<Command> {
    let mut command = Command::new(codex_utils_cargo_bin::cargo_bin("codex")?);
    command
        .env("CODEX_HOME", home)
        .env_remove(CODEX_THREAD_ID_ENV_VAR)
        .env_remove(CODEX_TOOL_CALL_ID_ENV_VAR)
        .args(["account", "remove", "alpha", "--yes"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    Ok(command)
}

#[tokio::test]
async fn account_remove_waits_for_current_use_and_preserves_other_changes() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (store, profile) = setup(home.path(), &["alpha", "beta"])?;
    let initial = store.read()?;
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(
            home.path()
                .join("accounts")
                .join(profile.account_id().as_str())
                .join(".profile-use-lock-v1"),
        )?;
    std::fs::File::lock_shared(&lock)?;
    let stale = timeout(
        DEADLINE,
        remove(home.path())?
            .args(["--expected-generation", "1", "--json"])
            .output(),
    )
    .await??;
    assert_eq!(stale.status.code(), Some(15));
    assert_eq!(store.read()?, initial);
    assert!(!profile.removal_pending()?);

    let mut child = remove(home.path())?
        .args(["--expected-generation", "0", "--json"])
        .spawn()?;
    let draining = timeout(DEADLINE, async {
        loop {
            let snapshot = store.read()?;
            if !snapshot.accounts[0].enabled {
                return Ok::<_, anyhow::Error>(snapshot);
            }
            assert!(
                child.try_wait()?.is_none(),
                "remove exited before the lease ended"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    assert_eq!(
        draining.default_account_id,
        Some(initial.accounts[1].id.clone())
    );
    assert!(profile.load()?.is_some());
    // A concurrent human retry joins the same request and reports progress on stderr.
    let mut retry = remove(home.path())?.spawn()?;
    let mut progress = String::new();
    let mut stderr = BufReader::new(retry.stderr.take().context("piped stderr")?);
    timeout(DEADLINE, stderr.read_line(&mut progress)).await??;
    insta::assert_snapshot!(progress.trim_end(), @"Waiting for current work on account alpha to finish...");
    let guard = store.try_acquire_lock()?;
    let updated = store.compare_and_swap_with_guard(&guard, draining.generation, |registry| {
        registry.accounts[1].priority = 42;
    })?;
    drop(guard);
    assert!(child.try_wait()?.is_none());
    drop(lock);
    let output = timeout(DEADLINE, child.wait_with_output()).await??;
    let retry = timeout(DEADLINE, retry.wait_with_output()).await??;
    assert!(retry.status.success(), "{retry:?}");
    insta::assert_snapshot!(String::from_utf8(retry.stdout)?.trim_end(), @"Removed account alpha and its stored credentials.");
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout)?,
        json!({
            "schemaVersion": 1, "generation": updated.generation + 1,
            "removedAccount": "alpha", "credentialsRemoved": true, "activeAccount": "beta",
        })
    );
    assert_eq!(store.read()?.accounts, vec![updated.accounts[1].clone()]);
    assert_eq!(profile.load()?, None);
    assert!(!profile.removal_pending()?);
    Ok(())
}

#[tokio::test]
async fn account_remove_from_current_turn_finishes_on_last_release() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (store, profile) = setup(home.path(), &["alpha"])?;
    let config = ConfigBuilder::default()
        .codex_home(home.path().to_path_buf())
        .build()
        .await?;
    let router = ProfileAuthRouter::open_for_management(config.auth_config()).await?;
    let turn = router.lease_for_turn().await?;
    let tool = turn.clone();
    let thread = ThreadId::new().to_string();
    let assignments = home.path().join("thread-account-assignments");
    std::fs::create_dir_all(&assignments)?;
    let reassigned = codex_account_registry::AccountId::generate();
    for assignment in [profile.account_id(), &reassigned] {
        std::fs::write(assignments.join(&thread), assignment.as_str())?;
        let mut command = remove(home.path())?;
        command.env(CODEX_THREAD_ID_ENV_VAR, &thread);
        if assignment == &reassigned {
            command.env(CODEX_TOOL_CALL_ID_ENV_VAR, "nested-command");
        }
        let output = timeout(DEADLINE, command.arg("--json").output()).await??;
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout)?,
            json!({
                "schemaVersion": 1, "generation": 1, "pendingRemoval": "alpha",
                "credentialsRemoved": false,
            })
        );
        assert_eq!(store.read()?.default_account_id, None);
    }
    assert!(matches!(
        router.lease_for_account(profile.account_id()).await,
        Err(ProfileAuthRouterError::DisabledAccount)
    ));
    drop(turn);
    assert!(profile.load()?.is_some());
    drop(router);
    drop(tool);
    assert!(store.read()?.accounts.is_empty());
    assert_eq!(profile.load()?, None);
    assert!(!profile.removal_pending()?);
    Ok(())
}

#[tokio::test]
async fn closing_the_removing_terminal_does_not_cancel_confirmed_removal() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (store, profile) = setup(home.path(), &["alpha", "beta"])?;
    let config = ConfigBuilder::default()
        .codex_home(home.path().to_path_buf())
        .build()
        .await?;
    let router = ProfileAuthRouter::open_for_management(config.auth_config()).await?;
    let first = router.lease_for_account(profile.account_id()).await?;
    let second = router.lease_for_account(profile.account_id()).await?;
    let mut cli = remove(home.path())?.spawn()?;
    let mut stderr = BufReader::new(cli.stderr.take().context("removal progress")?);
    let mut line = String::new();
    timeout(DEADLINE, stderr.read_line(&mut line)).await??;
    assert!(profile.removal_pending()?);
    assert!(!store.read()?.accounts[0].enabled);
    // Simulate closing the requesting terminal. No second CLI or restart
    // should be needed to finish a request acknowledged before disconnect.
    cli.kill().await?;
    drop(first);
    assert!(profile.load()?.is_some());
    assert!(profile.removal_pending()?);
    drop(second);
    assert_eq!(profile.load()?, None);
    assert!(!profile.removal_pending()?);
    let registry = store.read()?;
    assert_eq!(registry.accounts.len(), 1);
    assert_eq!(registry.accounts[0].alias.as_str(), "beta");
    assert_eq!(
        registry.default_account_id.as_ref(),
        Some(&registry.accounts[0].id)
    );
    Ok(())
}

#[tokio::test]
async fn cli_drains_a_real_app_server_turn_and_the_same_chat_continues() -> Result<()> {
    let server = responses::start_mock_server().await;
    let home = tempfile::tempdir()?;
    write_managed_chatgpt_profiles(home.path(), &[("alpha", 3), ("beta", 2)])?;
    // The draining turn keeps its slot until it finishes. This journey requires
    // a second slot for the other chat to start on beta in the meantime.
    MockResponsesConfig::new(&server.uri())
        .with_provider_name("OpenAI")
        .with_root_config("account_routing.wav_diagnostic = false")
        .with_provider_config("requires_openai_auth = true\nsupports_websockets = false")
        .with_root_config(&format!(
            "cli_auth_credentials_store = \"file\"\naccount_routing.max_accounts = 2\nchatgpt_base_url = \"{}/backend-api\"",
            server.uri()
        ))
        .disable_feature(Feature::UseAgentIdentity)
        .disable_feature(Feature::EnableRequestCompression)
        .write(home.path())?;
    Mock::given(method("GET"))
        .and(path("/backend-api/wham/usage"))
        .respond_with(ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
            "plan_type":"pro", "rate_limit":{"allowed":true, "limit_reached":false,
              "primary_window":{"used_percent":10, "limit_window_seconds":18000,
                                "reset_after_seconds":3600,"reset_at":2000000000}}
        })))
        .mount(&server)
        .await;
    let calls = AtomicUsize::new(0);
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(move |_: &wiremock::Request| {
            let event = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                responses::ev_function_call("hold-alpha", "wait_for_client", "{}")
            } else {
                responses::ev_assistant_message("answer", "Done")
            };
            responses::sse_response(responses::sse(vec![event, responses::ev_completed("done")]))
        })
        .mount(&server)
        .await;
    let mut app = TestAppServer::builder()
        .with_program(&codex_utils_cargo_bin::cargo_bin("codex")?)
        .with_plugin_startup_tasks()
        .with_args(&["app-server"])
        .with_codex_home(home.path())
        .without_managed_config()
        .with_env_overrides(&[
            ("OPENAI_API_KEY", None),
            ("CODEX_API_KEY", None),
            ("CODEX_ACCESS_TOKEN", None),
        ])
        .build_initialized()
        .await?;
    let chat = app
        .start_thread(ThreadStartParams {
            dynamic_tools: Some(vec![DynamicToolSpec::Function(DynamicToolFunctionSpec {
                name: "wait_for_client".to_owned(),
                description: "Wait for the client".to_owned(),
                input_schema: json!({"type":"object","properties":{}}),
                output_schema: None,
                defer_loading: false,
            })]),
            ..Default::default()
        })
        .await?
        .thread
        .id;
    let turn = |thread_id: &str| TurnStartParams {
        thread_id: thread_id.to_owned(),
        input: vec![UserInput::Text {
            text: "Continue".into(),
            text_elements: vec![],
        }],
        ..Default::default()
    };
    let held: TurnStartResponse = app
        .request(|request_id| ClientRequest::TurnStart {
            request_id,
            params: turn(&chat),
        })
        .await?;
    let ServerRequest::DynamicToolCall { request_id, .. } =
        timeout(DEADLINE, app.read_stream_until_request_message()).await??
    else {
        anyhow::bail!("expected an active turn waiting for client input")
    };

    let store = RegistryStore::new(home.path());
    let initial = store.read()?;
    let mut cli = remove(home.path())?.spawn()?;
    let mut stderr = BufReader::new(cli.stderr.take().context("removal progress")?);
    let mut line = String::new();
    timeout(DEADLINE, stderr.read_line(&mut line)).await??;
    assert_eq!(
        line.trim(),
        "Waiting for current work on account alpha to finish..."
    );
    // A second chat can already use the backup while the original is busy.
    let other = app
        .start_thread(ThreadStartParams::default())
        .await?
        .thread
        .id;
    let next = app.start_turn_and_wait_for_completion(turn(&other)).await?;
    assert_eq!(
        (&next.thread_id, &next.turn.status, &next.turn.error),
        (&other, &TurnStatus::Completed, &None)
    );
    assert!(cli.try_wait()?.is_none());
    app.send_response(request_id, json!({"success":true,"contentItems":[]}))
        .await?;
    let completed: TurnCompletedNotification =
        timeout(DEADLINE, app.read_notification("turn/completed")).await??;
    assert_eq!(
        (&completed.turn.id, &completed.turn.status),
        (&held.turn.id, &TurnStatus::Completed)
    );
    let removed = timeout(DEADLINE, cli.wait_with_output()).await??;
    assert!(removed.status.success(), "{removed:?}");
    assert_eq!(store.read()?.accounts, vec![initial.accounts[1].clone()]);
    let continued = app.start_turn_and_wait_for_completion(turn(&chat)).await?;
    assert_eq!(
        (
            &continued.thread_id,
            &continued.turn.status,
            &continued.turn.error
        ),
        (&chat, &TurnStatus::Completed, &None)
    );
    let requests = server.received_requests().await.context("model requests")?;
    let owners = requests
        .iter()
        .filter(|r| r.url.path() == "/v1/responses")
        .map(|r| r.headers["authorization"].to_str())
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        owners,
        [
            "Bearer alpha-access",
            "Bearer beta-access",
            "Bearer alpha-access",
            "Bearer beta-access"
        ]
    );
    app.shutdown_gracefully().await?;
    Ok(())
}
