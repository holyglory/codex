use std::path::Path;

use anyhow::Result;
use app_test_support::write_managed_chatgpt_profiles;
use chrono::DateTime;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;
use codex_account_registry::AccountTurnOutcome;
use codex_account_registry::RegistryStore;
use codex_protocol::auth::AuthMode;
use codex_protocol::auth::KnownPlan;
use codex_protocol::auth::PlanType;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::header;
use wiremock::matchers::method;
use wiremock::matchers::path;

fn account_command(codex_home: &Path) -> Result<assert_cmd::Command> {
    let mut command = assert_cmd::Command::new(codex_utils_cargo_bin::cargo_bin("codex")?);
    command.env("CODEX_HOME", codex_home).arg("account");
    Ok(command)
}

#[test]
fn credit_edits_preserve_saved_profiles_generations_and_cli_output() -> Result<()> {
    let codex_home = tempfile::tempdir()?;
    std::fs::write(
        codex_home.path().join("config.toml"),
        "cli_auth_credentials_store = \"file\"\n",
    )?;
    let mut account = AccountMetadata::new(
        "alpha".parse()?,
        AuthMode::Chatgpt,
        DateTime::parse_from_rfc3339("2026-08-20T00:00:00Z")?.into(),
    );
    account.id = "acct_00000000000000000000000000000001".parse()?;
    let store = RegistryStore::new(codex_home.path());
    let initial = AccountRegistry {
        default_account_id: Some(account.id.clone()),
        accounts: vec![account],
        ..AccountRegistry::default()
    };
    store.create(&initial)?;
    let legacy: Value = serde_json::from_slice(&std::fs::read(store.registry_path())?)?;
    assert_eq!(legacy["accounts"][0].get("creditUsageEnabled"), None);
    let mut view = json!({
        "id": "acct_00000000000000000000000000000001",
        "alias": "alpha",
        "authMode": "chatgpt",
        "email": null,
        "planType": null,
        "enabled": true,
        "authenticated": false,
        "priority": 1000,
        "creditUsageEnabled": false,
        "createdAt": "2026-08-20T00:00:00+00:00",
        "lastUsedAt": null,
        "note": null,
        "current": true,
    });
    let mut human_views = Vec::new();
    for (mode, generation, changed) in [
        ("enabled", 1, true),
        ("enabled", 1, false),
        ("disabled", 2, true),
    ] {
        view["creditUsageEnabled"] = json!(mode == "enabled");
        let output = account_command(codex_home.path())?
            .args(["edit", "alpha", "--credit-usage", mode, "--json"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        assert_eq!(
            serde_json::from_slice::<Value>(&output)?,
            json!({
                "schemaVersion": 1,
                "generation": generation,
                "action": "edit",
                "changed": changed,
                "account": view,
            })
        );
        let mut expected = initial.clone();
        expected.generation = generation;
        expected.accounts[0].credit_usage_enabled = mode == "enabled";
        assert_eq!(store.read()?, expected);
        if changed {
            let output = account_command(codex_home.path())?
                .arg("current")
                .assert()
                .success()
                .get_output()
                .stdout
                .clone();
            human_views.push(String::from_utf8(output)?);
        }
    }
    insta::assert_snapshot!(human_views.join("\n"), @r"
    Account: alpha
    Status: enabled
    Authenticated: no
    Authentication: chatgpt
    Priority: 1000
    Credit use (automatic): enabled

    Account: alpha
    Status: enabled
    Authenticated: no
    Authentication: chatgpt
    Priority: 1000
    Credit use (automatic): disabled
    ");
    account_command(codex_home.path())?
        .args([
            "edit",
            "alpha",
            "--credit-usage",
            "enabled",
            "--expected-generation",
            "0",
        ])
        .assert()
        .failure();
    for mode in ["true", "ENABLED"] {
        account_command(codex_home.path())?
            .args(["edit", "alpha", "--credit-usage", mode])
            .assert()
            .failure();
    }
    account_command(codex_home.path())?
        .args(["edit", "alpha", "--credit-usage", "disabled"])
        .assert()
        .success()
        .stdout("Account alpha was already unchanged.\n");
    let shown = account_command(codex_home.path())?
        .args(["show", "alpha", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(
        serde_json::from_slice::<Value>(&shown)?,
        json!({
            "schemaVersion": 1,
            "generation": 2,
            "account": view,
        })
    );
    let saved: Value = serde_json::from_slice(&std::fs::read(store.registry_path())?)?;
    assert_eq!(saved["accounts"][0].get("creditUsageEnabled"), None);
    assert_eq!(saved["generation"], 2);
    Ok(())
}

#[tokio::test]
async fn account_tables_preserve_unicode_alignment_notes_and_command_order() -> Result<()> {
    let codex_home = tempfile::tempdir()?;
    std::fs::write(
        codex_home.path().join("config.toml"),
        "cli_auth_credentials_store = \"file\"\n",
    )?;
    let mut accounts = Vec::new();
    for (index, alias, priority, note, credit_usage_enabled) in [
        (1, "alpha", 1000, Some("東京 team"), true),
        (2, "beta", 10, None, false),
        (3, "gamma", 1000, Some("short"), false),
    ] {
        let mut account = AccountMetadata::new(
            alias.parse()?,
            AuthMode::Chatgpt,
            DateTime::parse_from_rfc3339("2026-08-20T00:00:00Z")?.into(),
        );
        account.id = format!("acct_{index:032x}").parse()?;
        account.priority = priority;
        account.note = note.map(str::to_string);
        account.credit_usage_enabled = credit_usage_enabled;
        accounts.push(account);
    }
    accounts[0].plan_type = Some(PlanType::Known(KnownPlan::Plus));
    accounts[1].auth_mode = AuthMode::ApiKey;
    let store = RegistryStore::new(codex_home.path());
    let sqlite = codex_state::SqliteConfig::new_for_testing(codex_home.path().try_into()?);
    let alpha = accounts[0].id.clone();
    let beta = accounts[1].id.clone();
    store.create(&AccountRegistry {
        default_account_id: Some(accounts[0].id.clone()),
        accounts,
        ..AccountRegistry::default()
    })?;
    for (account, turn, outcome) in [
        (&alpha, "1", AccountTurnOutcome::Success),
        (&alpha, "2", AccountTurnOutcome::Success),
        (&alpha, "3", AccountTurnOutcome::ServerOverloaded),
        (&beta, "1", AccountTurnOutcome::ServerOverloaded),
    ] {
        store
            .record_turn_outcome(&sqlite, account, "thread", turn, outcome)
            .await?;
    }
    let health = codex_account_registry::AccountHealthStore::new(codex_home.path());
    let now = chrono::Utc::now().timestamp();
    health.record_weekly(
        &alpha,
        now - 82_800,
        /*used_percent*/ 12.0,
        Some(now + 3600),
    )?;
    health.record_weekly(
        &alpha,
        now - 3540,
        /*used_percent*/ 59.0,
        Some(now + 3600),
    )?;
    health.record_weekly(&alpha, now, /*used_percent*/ 60.0, Some(now + 3600))?;
    assert!(health.claim_diagnostic(&alpha, now * 1000, /*active*/ true)?);
    health.finish_diagnostic(
        &alpha,
        now,
        codex_account_registry::WavResult::Passed,
        (now + 1200) * 1000,
    )?;
    health.record_request(
        &alpha,
        now,
        /*overload*/ None,
        Some(codex_account_registry::BufferingResult::Present),
    )?;
    health.record_diagnostic_request(
        &alpha,
        now,
        Some(Some(std::time::Duration::from_secs(125))),
    )?;
    health.record_request(&alpha, now - 90_000, Some(None), /*buffering*/ None)?;
    let assignment = codex_home.path().join("thread-account-assignments");
    std::fs::create_dir(&assignment)?;
    let thread = codex_protocol::ThreadId::new().to_string();
    std::fs::write(assignment.join(&thread), alpha.as_str())?;
    let output = account_command(codex_home.path())?
        .arg("list")
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    insta::assert_snapshot!(String::from_utf8(output)?, @r"
    ALIAS   PRIORITY  NOTE       CREDITS  CREDIT USE  BANKED RESETS  LIMITS                           RESET IN  PLAN          TURN SUCCESS  USAGE HOUR(DAY)  WAV       SAFETY BUFFERING  OVERLOADED  PENALTY
     beta   10                   unknown  disabled    unknown        unknown (credentialUnavailable)  unknown   n/a           0/1,0%        n/a(n/a)         0/0,n/a   0/0,n/a           0/0,n/a     none
    *alpha  1000      東京 team  unknown  enabled     unknown        unknown (credentialUnavailable)  unknown   Plus (saved)  2/3,66.7%     2.09%(48%)       1/1,100%  1/1,100%          1/2,50%     none
     gamma  1000      short      unknown  disabled    unknown        unknown (credentialUnavailable)  unknown   unknown       0/0,n/a       n/a(n/a)         0/0,n/a   0/0,n/a           0/0,n/a     none
    ");
    let output = account_command(codex_home.path())?
        .args(["list", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let json: Value = serde_json::from_slice(&output)?;
    let rates: Vec<_> = json["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| (&entry["alias"], &entry["turnSuccessRate"]))
        .collect();
    assert_eq!(
        rates,
        vec![
            (
                &json!("alpha"),
                &json!({"success": 2, "total": 3, "percentage": 66.7})
            ),
            (
                &json!("gamma"),
                &json!({"success": 0, "total": 0, "percentage": null})
            ),
            (
                &json!("beta"),
                &json!({"success": 0, "total": 1, "percentage": 0.0})
            ),
        ]
    );
    let info = account_command(codex_home.path())?
        .args(["info", "alpha", "--json"])
        .assert()
        .success();
    let info: Value = serde_json::from_slice(&info.get_output().stdout)?;
    let [profile] = info["accounts"]
        .as_array()
        .expect("account list")
        .as_slice()
    else {
        anyhow::bail!("single profile expected");
    };
    assert_eq!(profile["alias"], "alpha");
    assert_eq!(profile["assignedThreads"], json!([thread]));
    assert_eq!(profile["health"]["weekly"]["lastHourPercent"], 1.0);
    assert_eq!(profile["health"]["last24h"]["requests"], 2);
    assert_eq!(profile["health"]["last24h"]["retryAfter"]["p95Ms"], 125_000);
    assert_eq!(profile["health"]["lifetime"]["overloads"], 2);
    let all = account_command(codex_home.path())?
        .args(["info", "--json"])
        .assert()
        .success();
    let all: Value = serde_json::from_slice(&all.get_output().stdout)?;
    assert_eq!(all["accounts"].as_array().expect("all profiles").len(), 3);
    let text = account_command(codex_home.path())?
        .args(["info", "alpha"])
        .assert()
        .success();
    let text = String::from_utf8_lossy(&text.get_output().stdout);
    let at = |seconds| {
        DateTime::from_timestamp(seconds, /*nsecs*/ 0)
            .expect("fixture timestamp")
            .format("%Y-%m-%d %H:%M:%S UTC")
            .to_string()
    };
    let text = text
        .replace(&thread, "<thread>")
        .replace(&at(now), "<checked>")
        .replace(&at(now + 1200), "<next>");
    insta::assert_snapshot!(text, @r"
    WAV diagnostic enabled   Overload penalty 3600s for advice above 100s

    alpha   Plus (saved)   Priority 1000   signed out
      Credits unknown   Credit use enabled   Banked resets unknown
      Quota unavailable (credentialUnavailable)
      Turn success 2/3,66.67%
      Penalty none
      Assigned chats 1
        <thread>
      Running turns 0
      Weekly quota consumed   Last hour 1%   Last 24h 48%   Average 2.09%/h
      Coverage   Last hour 59 min (2 readings)   Last 24h 1380 min (3 readings)
      Last WAV passed at <checked>   Next on use after <next>
      Last 24h
        WAV 1 passed, 0 failed, 0 inconclusive
        Safety buffering 1 confirmed, 0 missing (0 rejected)
        Overloaded 1/2,50%   Above threshold 1   Without advice 0
        WAV requests 1   Overloaded 1
        Retry delays   Min 125s   Mean 125.000s   Median 125s   P95 125s   Max 125s
        Delays in seconds   ≤1 0   >1–5 0   >5–10 0   >10–30 0   >30–60 0   >60–100 0   >100–300 1   >300 0
      Lifetime
        WAV 1 passed, 0 failed, 0 inconclusive
        Safety buffering 1 confirmed, 0 missing (0 rejected)
        Overloaded 2/3,66.67%   Above threshold 1   Without advice 1
        WAV requests 1   Overloaded 1
        Retry delays   Min 125s   Mean 125.000s   Median 125s   P95 125s   Max 125s
        Delays in seconds   ≤1 0   >1–5 0   >5–10 0   >10–30 0   >30–60 0   >60–100 0   >100–300 1   >300 0
    ");
    account_command(codex_home.path())?
        .args(["info", "missing"])
        .assert()
        .failure();
    let output = account_command(codex_home.path())?
        .args(["priority", "list"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    insta::assert_snapshot!(String::from_utf8(output)?, @r"
    ALIAS   PRIORITY  NOTE
    *alpha  1000      東京 team
     gamma  1000      short
     beta   10
    ");
    for alias in ["alpha", "gamma"] {
        account_command(codex_home.path())?
            .args(["edit", alias, "--clear-note"])
            .assert()
            .success();
    }
    let output = account_command(codex_home.path())?
        .args(["priority", "list"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    insta::assert_snapshot!(String::from_utf8(output)?, @r"
    ALIAS   PRIORITY
    *alpha  1000
     gamma  1000
     beta   10
    ");
    Ok(())
}

#[tokio::test]
async fn account_list_shows_each_live_plan_and_marks_unavailable_claims_as_saved() -> Result<()> {
    let server = MockServer::start().await;
    let home = tempfile::tempdir()?;
    write_managed_chatgpt_profiles(home.path(), &[("alpha", 1), ("beta", 2), ("gamma", 3)])?;
    std::fs::write(
        home.path().join("config.toml"),
        format!(
            "cli_auth_credentials_store = \"file\"\nchatgpt_base_url = \"{}/backend-api\"\n",
            server.uri()
        ),
    )?;
    let store = RegistryStore::new(home.path());
    let initial = store.read()?;
    let saved = store.compare_and_swap(initial.generation, |registry| {
        registry.accounts[0].plan_type = Some(PlanType::Known(KnownPlan::Free));
        registry.accounts[2].enabled = false;
    })?;
    for (alias, plan) in [("alpha", "plus"), ("beta", "promax")] {
        Mock::given(method("GET"))
            .and(path("/backend-api/wham/usage"))
            .and(header("authorization", format!("Bearer {alias}-access")))
            .respond_with(ResponseTemplate::new(/*s*/ 200).set_body_json(json!({
                "plan_type": plan,
                "rate_limit": {"allowed": true, "limit_reached": false,
                    "primary_window": {"used_percent": 25, "limit_window_seconds": 18000,
                                       "reset_after_seconds": 0, "reset_at": 0}},
                "rate_limit_reset_credits": {"available_count": 0}
            })))
            .expect(2)
            .mount(&server)
            .await;
    }
    let output = account_command(home.path())?.arg("list").assert().success();
    insta::assert_snapshot!(String::from_utf8_lossy(&output.get_output().stdout), @r"
    ALIAS   PRIORITY  CREDITS  CREDIT USE  BANKED RESETS  LIMITS              RESET IN  PLAN             TURN SUCCESS  USAGE HOUR(DAY)  WAV      SAFETY BUFFERING  OVERLOADED  PENALTY
    *alpha  1         unknown  disabled    none           25%                 unknown   Plus             0/0,n/a       n/a(n/a)         0/0,n/a  0/0,n/a           0/0,n/a     none
     beta   2         unknown  disabled    none           25%                 unknown   Pro 500          0/0,n/a       n/a(n/a)         0/0,n/a  0/0,n/a           0/0,n/a     none
     gamma  3         unknown  disabled    unknown        unknown (disabled)  unknown   Pro 200 (saved)  0/0,n/a       n/a(n/a)         0/0,n/a  0/0,n/a           0/0,n/a     none
    ");
    let json = account_command(home.path())?
        .args(["list", "--json"])
        .assert()
        .success();
    let json: Value = serde_json::from_slice(&json.get_output().stdout)?;
    let alpha = json["accounts"]
        .as_array()
        .expect("account list")
        .iter()
        .find(|account| account["alias"] == "alpha")
        .expect("alpha profile");
    assert_eq!(alpha["planType"], "free");
    assert_eq!(alpha["limits"]["buckets"][0]["plan_type"], "plus");
    assert_eq!(store.read()?, saved);
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("recorded requests")
            .len(),
        4
    );
    Ok(())
}

#[path = "account_credit_usage/daemon.rs"]
mod daemon;
