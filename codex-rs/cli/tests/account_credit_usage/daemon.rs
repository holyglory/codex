use super::*;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::WavResult;
use codex_features::Feature;
use codex_utils_cargo_bin::cargo_bin;
use pretty_assertions::assert_eq;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_health_survives_daemon_restart_and_is_visible_in_the_cli() -> Result<()> {
    let server = MockServer::start().await;
    let home = tempfile::tempdir()?;
    write_managed_chatgpt_profiles(home.path(), &[("alpha", 3), ("beta", 2), ("gamma", 1)])?;
    MockResponsesConfig::new(&server.uri())
        .with_provider_name("OpenAI")
        .with_model("gpt-6.3-astra")
        .with_provider_config("requires_openai_auth = true\nsupports_websockets = false")
        .with_root_config(&format!(
            "cli_auth_credentials_store = \"file\"\nchatgpt_base_url = \"{}/backend-api\"",
            server.uri()
        ))
        .disable_feature(Feature::UseAgentIdentity)
        .disable_feature(Feature::EnableRequestCompression)
        .write(home.path())?;

    let observed = chrono::Utc::now().timestamp();
    let weekly_reset = observed - 60 + 604_800;
    for alias in ["alpha", "beta", "gamma"] {
        let exhausted = alias == "gamma";
        Mock::given(method("GET"))
            .and(path("/backend-api/wham/usage"))
            .and(header("authorization", format!("Bearer {alias}-access")))
            .respond_with(ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
                "plan_type": "pro", "rate_limit": {
                    "allowed": !exhausted, "limit_reached": exhausted,
                    "primary_window": {"used_percent": if exhausted {100} else {10},
                        "limit_window_seconds": 604800, "reset_after_seconds": 604740,
                        "reset_at": weekly_reset}
                }
            })))
            .mount(&server)
            .await;
        let error = if alias == "alpha" {
            json!({"code":"invalid_value","param":"input",
                "message":"Audio input is not supported by this model."})
        } else {
            json!({"code":"audio_too_short","message":"Audio must contain samples."})
        };
        Mock::given(method("POST"))
            .and(path("/v1/responses"))
            .and(header("authorization", format!("Bearer {alias}-access")))
            .respond_with(ResponseTemplate::new(/*s*/ 400).set_body_json(json!({"error": error})))
            .expect(if exhausted { 0 } else { 1 })
            .mount(&server)
            .await;
    }
    let profiles = RegistryStore::new(home.path()).read()?.accounts;
    let health = AccountHealthStore::new(home.path());
    // The sample taken by the server starts a new weekly window even though
    // the previous deadline is still in the future (a banked reset).
    let alpha = &profiles[0].id;
    let original_reset = Some(observed + 3600);
    health.record_weekly(
        alpha,
        observed - 180,
        /*used_percent*/ 78.0,
        original_reset,
    )?;
    health.record_weekly(
        alpha,
        observed - 120,
        /*used_percent*/ 80.0,
        original_reset,
    )?;
    for start in 1..=2 {
        let daemon = TestAppServer::builder()
            .with_program(&cargo_bin("codex")?)
            .with_codex_home(home.path())
            .with_plugin_startup_tasks()
            .with_args(&["app-server", "--listen", "ws://127.0.0.1:0"])
            .without_auto_env()
            .without_managed_config()
            .with_env_overrides(&[("OPENAI_API_KEY", None), ("CODEX_API_KEY", None)])
            .build()
            .await?;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let samples = server
                    .received_requests()
                    .await
                    .expect("request log")
                    .iter()
                    .filter(|r| r.url.path() == "/backend-api/wham/usage")
                    .count();
                let now = chrono::Utc::now().timestamp();
                if samples >= start * profiles.len()
                    && profiles.iter().all(|profile| {
                        health.summary(&profile.id, now).is_ok_and(|state| {
                            state.weekly.day_samples > 0
                                && (profile.alias.as_str() == "gamma"
                                    || state.last_diagnostic.is_some())
                        })
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(/*millis*/ 25)).await;
            }
        })
        .await?;
        drop(daemon);
    }
    server.verify().await;
    let now = chrono::Utc::now().timestamp();
    let results = profiles
        .iter()
        .map(|profile| {
            health
                .diagnostic_state(&profile.id, now)
                .map(|state| state.last_diagnostic)
        })
        .collect::<std::io::Result<Vec<_>>>()?;
    assert_eq!(
        results,
        [Some(WavResult::Failed), Some(WavResult::Passed), None]
    );
    let output = account_command(home.path())?
        .args(["info", "alpha", "--json"])
        .assert()
        .success();
    let report: Value = serde_json::from_slice(&output.get_output().stdout)?;
    let alpha = &report["accounts"][0];
    assert_eq!(alpha["health"]["weekly"]["lastHourPercent"], 12.0);
    assert_eq!(alpha["health"]["weekly"]["dayPercent"], 12.0);
    assert_eq!(alpha["health"]["lifetime"]["wavFailed"], 1);
    assert_eq!(alpha["health"]["lifetime"]["wavRequests"], 1);
    assert_eq!(alpha["health"]["lifetime"]["requests"], 1);
    assert_eq!(alpha["penalties"][0]["reason"], "audio_probe_failed");
    assert_eq!(
        alpha["penalties"][0]["expiresAt"].as_i64(),
        alpha["health"]["lastDiagnosticAt"]
            .as_i64()
            .map(|at| at + 43_200)
    );
    let output = account_command(home.path())?.arg("list").assert().success();
    let text = String::from_utf8_lossy(&output.get_output().stdout);
    assert!(
        text.lines()
            .any(|line| line.contains("alpha") && line.contains("WAV ") && line.contains("0/1,0%")),
        "{text}"
    );
    assert!(
        text.lines().any(|line| line.contains("beta")
            && line.contains("1/1,100%")
            && line.ends_with("none")),
        "{text}"
    );
    Ok(())
}
