//! Exercises the public app-server and the Coordinator protocol used on Unix hosts.
#![cfg(unix)]

use anyhow::Context;
use anyhow::Result;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::packaged_codex_home;
use chrono::Utc;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStatus;
use codex_app_server_protocol::UserInput;
use codex_event_subscriptions::MAX_TOTAL_SUBSCRIPTIONS;
use codex_state::SqliteConfig;
use codex_utils_absolute_path::test_support::PathExt;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::timeout;
use wiremock::Mock;
use wiremock::matchers::method;
use wiremock::matchers::path;

const OWNER_INPUT: &str = "Schedule this task's local delivery reminder.";
const OTHER_INPUT: &str = "This is a different task.";

async fn grant_background_wake(app: &mut TestAppServer, thread: &str) -> Result<()> {
    let read = app
        .send_request(
            "eventSubscription/wakePolicy",
            Some(json!({"threadId":thread})),
        )
        .await?;
    let current: Value = app.read_response(read).await?;
    let write = app.send_request("eventSubscription/wakePolicy", Some(json!({
        "threadId": thread,
        "command": {"action":"set","scope":{"type":"thread"},"policy":"allowBackground",
            "expectedRevision":current["revision"],"authorizationRef":"explicit integration test grant"}
    }))).await?;
    let _: Value = app.read_response(write).await?;
    Ok(())
}

fn message(thread: &str, text: &str) -> TurnStartParams {
    TurnStartParams {
        thread_id: thread.to_owned(),
        input: vec![UserInput::Text {
            text: text.to_owned(),
            text_elements: vec![],
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn review_and_delivery_reminders_wake_only_their_owning_chat_after_restart() -> Result<()> {
    let packaged_cli = std::env::var_os("CODEX_REMINDER_TEST_EXECUTABLE");
    let home = packaged_codex_home()?;
    let commands = TempDir::new()?;
    let coordinator = commands.path().join("devcoordinator2");
    let backlog = commands.path().join("pending.json");
    std::fs::write(
        &backlog,
        serde_json::to_vec(&json!({
            "protocol":3,"ok":true,"data":{"cursor":1,"reminders":[],"next_after_id":null}
        }))?,
    )?;
    // The source is external to Codex. Simulate its two v3 operations without touching a real review clock.
    std::fs::write(
        &coordinator,
        r#"#!/bin/sh
test "$1" = --client && test "$2" = codex && test "$3" = call && test "$5" = --params || exit 2
case "$4" in
    review.delivery.pending) exec cat "$CODEX_TEST_REVIEW_BACKLOG" ;;
    event.wait)
        case "$6" in
            *'"cursor":8,'*)
                if test -f "$CODEX_TEST_REVIEW_BACKLOG.stale"; then
                    rm "$CODEX_TEST_REVIEW_BACKLOG.stale"
                    echo '{"protocol":3,"ok":false,"error":{"code":"cursor_stale"}}'
                    exit 1
                fi
                exec cat "$CODEX_TEST_REVIEW_BACKLOG.stream" ;;
            *) exec sleep 120 ;;
        esac ;;
    *) exit 2 ;;
esac
"#,
    )?;
    std::fs::set_permissions(&coordinator, std::fs::Permissions::from_mode(0o700))?;
    let paths = std::env::join_paths(std::iter::once(commands.path().to_path_buf()).chain(
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()),
    ))?;
    let server = responses::start_mock_server().await;
    MockResponsesConfig::new(&server.uri()).write(home.path())?;
    let due_at = Arc::new(AtomicI64::new(0));
    let model_due_at = Arc::clone(&due_at);
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(move |request: &wiremock::Request| {
            let due = Utc::now().timestamp_millis() + 15_000;
            let event =
                if String::from_utf8_lossy(&request.body).contains(OWNER_INPUT)
                    && model_due_at
                        .compare_exchange(0, due, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    responses::ev_function_call("set-delivery", "alarm_set", &json!({
                    "dedupe_key":"delivery.local.first-window","subject":"Local delivery due",
                    "summary":"Deliver the local candidate for this task.","absolute_at_ms":due
                }).to_string())
                } else {
                    responses::ev_assistant_message("answer", "Received.")
                };
            responses::sse_response(responses::sse(vec![event, responses::ev_completed("done")]))
        })
        .mount(&server)
        .await;
    let packaged_app_server = commands.path().join("packaged-app-server");
    if let Some(executable) = &packaged_cli {
        let executable = std::path::Path::new(executable);
        anyhow::ensure!(
            executable.is_absolute() && executable.is_file(),
            "expected the absolute path of a packaged Codex executable"
        );
        std::fs::write(
            &packaged_app_server,
            "#!/bin/sh\nexec \"$CODEX_REMINDER_TEST_EXECUTABLE\" app-server \"$@\"\n",
        )?;
        std::fs::set_permissions(&packaged_app_server, std::fs::Permissions::from_mode(0o700))?;
    }
    let start = || {
        let mut builder = TestAppServer::builder()
            .with_codex_home(home.path())
            .without_managed_config()
            .with_env_overrides(&[
                ("PATH", paths.to_str()),
                ("CODEX_TEST_REVIEW_BACKLOG", backlog.to_str()),
            ]);
        if packaged_cli.is_some() {
            builder = builder
                .with_program(&packaged_app_server)
                .with_plugin_startup_tasks();
        }
        builder.build_initialized()
    };
    let mut app = start().await?;
    let owner = app
        .start_thread(ThreadStartParams::default())
        .await?
        .thread
        .id;
    let other = app
        .start_thread(ThreadStartParams::default())
        .await?
        .thread
        .id;
    for thread in [&owner, &other] {
        let binding = app
            .send_request(
                "localUsage/bindingTransition",
                Some(json!({
                    "version":1,"threadId":thread,"nativeProjectId":"r1234567890abcdef",
                    "workstreamId":"review-test","expectedRevision":0
                })),
            )
            .await?;
        let _: Value = app.read_response(binding).await?;
        grant_background_wake(&mut app, thread).await?;
    }
    // Existing installations can have a saved review route for every past chat.
    // Fill the old shared quota before activating either new owner. These UUIDs
    // sort before both new routes so a truncated route scan also misses them.
    let sqlite = SqliteConfig::new_for_testing(home.path().abs());
    let queue = sqlite.open_read_write_pool(&sqlite.queue_db_path()).await?;
    let historical_routes = i64::try_from(MAX_TOTAL_SUBSCRIPTIONS)?;
    let filter = codex_core::coordinator_review_route_filter(owner.as_str().try_into()?);
    sqlx::query(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<?),
         history(id) AS (SELECT printf('00000000-0000-7000-8000-%012x', n) FROM seq)
         INSERT INTO event_subscriptions
             (id,thread_id,source,event_types_json,label_filters_json,created_at_ms,updated_at_ms)
         SELECT id,id,?,?,json_object('owner_thread_id',id),1,1 FROM history",
    )
    .bind(historical_routes)
    .bind(filter.source)
    .bind(serde_json::to_string(&filter.event_types)?)
    .execute(&queue)
    .await?;
    sqlx::query(
        "INSERT INTO event_subscription_pending_wakes
             (subscription_id,revision,event_pending,updated_at_ms)
         SELECT id,1,1,1 FROM event_subscriptions WHERE created_at_ms=1 ORDER BY id LIMIT 1",
    )
    .execute(&queue)
    .await?;
    queue.close().await;

    // The Coordinator CLI creates this marker before it advertises native delivery.
    let activations = home
        .path()
        .join(codex_core::COORDINATOR_ALARM_ACTIVATION_DIRECTORY);
    std::fs::create_dir_all(&activations)?;
    for thread in [&owner, &other] {
        std::fs::write(activations.join(thread), b"codex.alarm-route.v1\n")?;
    }
    timeout(Duration::from_secs(8), async {
        while activations.join(&owner).exists() || activations.join(&other).exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .context("the app-server did not register the two native review routes")?;
    for (thread, input) in [(&other, OTHER_INPUT), (&owner, OWNER_INPUT)] {
        let response = app
            .start_turn_and_wait_for_completion(message(thread, input))
            .await?;
        assert_eq!(response.turn.status, TurnStatus::Completed);
    }
    app.shutdown_gracefully().await?;
    drop(app);
    let deadline = due_at.load(Ordering::SeqCst);
    let remaining = u64::try_from(deadline - Utc::now().timestamp_millis())
        .context("the delivery deadline elapsed before the fixture server shut down")?;
    tokio::time::sleep(Duration::from_millis(remaining + 25)).await;
    let reminder = json!({"version":1,"reminder_id":"review-offline","repository_id":"r1234567890abcdef",
        "workstream_id":"review-test","owner_thread_id":owner,"alarm_namespace":"codex.review.v1",
        "window_start_ms":deadline-60_000,"window_end_ms":deadline,"due_at_ms":deadline,
        "last_completed_receipt":null,"escalation":false});
    let delivery = |cursor: u64, review: &Value| {
        json!({"event": {
            "cursor":cursor,"occurred_at":Utc::now().to_rfc3339(),
            "event":{"category":"other","data":{"kind":"review.reminder","review":review}}
        }})
    };
    let mut escalation = reminder.clone();
    escalation["reminder_id"] = json!("review-escalation");
    escalation["escalation"] = json!(true);
    escalation["due_at_ms"] = json!(deadline + 1);
    let mut unrelated = escalation.clone();
    unrelated["owner_thread_id"] = json!(other);
    unrelated["reminder_id"] = json!("foreign-namespace");
    unrelated["alarm_namespace"] = json!("another.application");
    std::fs::write(
        backlog.with_extension("json.stream"),
        serde_json::to_vec(&json!({
            "protocol":3,"ok":true,"data":{"cursor":11,"events":[
                delivery(9, &reminder), delivery(10, &unrelated), delivery(11, &escalation)
            ]}
        }))?,
    )?;
    std::fs::write(backlog.with_extension("json.stale"), "")?;
    std::fs::write(
        &backlog,
        serde_json::to_vec(&json!({
            "protocol":3,"ok":true,"data":{"cursor":8,"reminders":[reminder],"next_after_id":null}
        }))?,
    )?;
    let mut app = start().await?;
    // No client starts a turn after restart. Check the actual requests the model received.
    let observed = timeout(Duration::from_secs(45), async {
        loop {
            let mut observed = BTreeMap::new();
            for request in server
                .received_requests()
                .await
                .context("model request capture disabled")?
            {
                if request.url.path() != "/v1/responses" {
                    continue;
                }
                let body: Value = request.body_json()?;
                let texts: Vec<_> = body["input"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|item| item["role"] == "user")
                    .flat_map(|item| item["content"].as_array().into_iter().flatten())
                    .filter_map(|item| item["text"].as_str())
                    .collect();
                let mut ids = std::collections::BTreeSet::new();
                for text in &texts {
                    if let Some(payload) = text
                        .trim()
                        .strip_prefix("<durable_alarm>")
                        .and_then(|text| text.strip_suffix("</durable_alarm>"))
                    {
                        assert!(
                            texts.contains(&OWNER_INPUT),
                            "the wake lost its original conversation"
                        );
                        assert!(
                            !texts.contains(&OTHER_INPUT),
                            "a reminder reached the other chat"
                        );
                        let alarm: Value = serde_json::from_str(payload.trim())?;
                        let id = alarm["alarm_id"].as_str().context("missing alarm ID")?;
                        assert!(
                            ids.insert(id.to_owned()),
                            "a replay inserted the same reminder twice in the conversation"
                        );
                        if alarm["subject"]
                            .as_str()
                            .is_some_and(|s| s.starts_with("Performance review"))
                        {
                            let summary = alarm["summary"]
                                .as_str()
                                .context("missing review instructions")?;
                            assert!(summary.contains("pending_follow_up"));
                            assert!(summary.contains("reportSections"));
                            assert!(summary.contains("verified-outcome wall time first"));
                        }
                        observed.insert(
                            alarm["subject"]
                                .as_str()
                                .context("missing subject")?
                                .to_owned(),
                            alarm["due_at_ms"].as_i64(),
                        );
                    }
                }
            }
            if observed.len() >= 3 {
                return Ok::<_, anyhow::Error>(observed);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context(
        "the model did not receive the delivery, review, and escalation without a user message",
    )??;
    assert_eq!(
        observed,
        BTreeMap::from([
            ("Local delivery due".into(), Some(deadline)),
            ("Performance review due".into(), Some(deadline)),
            ("Performance review escalation".into(), Some(deadline + 1)),
        ])
    );
    app.shutdown_gracefully().await?;
    let queue = sqlite.open_read_write_pool(&sqlite.queue_db_path()).await?;
    let preserved: (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*),COUNT(w.subscription_id)
         FROM event_subscriptions s LEFT JOIN event_subscription_pending_wakes w
             ON s.id=w.subscription_id AND w.event_pending=1
         WHERE s.created_at_ms=1 AND s.cursor_sequence IS NULL",
    )
    .fetch_one(&queue)
    .await?;
    queue.close().await;
    assert_eq!(preserved, (historical_routes, 1));
    Ok(())
}
