use anyhow::Result;
use codex_event_subscriptions::AlarmSpec;
use codex_event_subscriptions::AlarmState;
use codex_event_subscriptions::AlarmWorkEvent;
use codex_event_subscriptions::EventFilter;
use codex_event_subscriptions::MAX_SUBSCRIPTIONS_PER_THREAD;
use codex_event_subscriptions::MAX_TOTAL_SUBSCRIPTIONS;
use codex_event_subscriptions::OperationOutcome;
use codex_event_subscriptions::OperationResult;
use codex_event_subscriptions::StoreError;
use codex_event_subscriptions::WakeLifecycle;
use codex_event_subscriptions::WakePolicy;
use codex_event_subscriptions::WakePolicyChange;
use codex_event_subscriptions::WakeScope;
use codex_protocol::ThreadId;
use codex_utils_absolute_path::test_support::PathExt;
use pretty_assertions::assert_eq;
use sqlx::QueryBuilder;
use sqlx::Row;
use sqlx::Sqlite;

use super::storage::ACTIVE_SUBSCRIPTION_COUNT;
use crate::SqliteConfig;
use crate::StateRuntime;

fn deadline(dedupe_key: &str, at: i64) -> AlarmSpec {
    AlarmSpec {
        dedupe_key: dedupe_key.to_owned(),
        project_id: Some("example".into()),
        workstream_id: None,
        subject: "Review reminder".into(),
        summary: "Review pending work.".into(),
        absolute_at_ms: Some(at),
        relative_ms: None,
        active_work_ms: None,
        operation_result: None,
        expires_at_ms: None,
    }
}

#[tokio::test]
async fn durable_alarm_dedupes_retries_and_only_acknowledges_delivery() -> Result<()> {
    let home = tempfile::tempdir()?;
    let config = SqliteConfig::new_for_testing(home.path().abs());
    let owner = ThreadId::new();
    let unrelated = ThreadId::new();
    let runtime = StateRuntime::init(config.clone(), "test-provider".into()).await?;
    let store = runtime.event_subscriptions();
    let registration = |thread: ThreadId| EventFilter {
        source: "devcoordinator".into(),
        event_types: [
            "review.reminder".into(),
            "source.cursor_stale".into(),
            "source.unavailable".into(),
        ]
        .into(),
        labels: [("owner_thread_id".into(), thread.to_string())].into(),
    };
    // Leave four active slots. Include heartbeat-only rows (NULL source) and
    // an otherwise exact review filter that also requests a heartbeat.
    let full = ThreadId::new();
    sqlx::query(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<?),
         ids AS (SELECT n, printf('00000000-0000-4000-8000-%012d', n) AS id FROM seq)
         INSERT INTO event_subscriptions
             (id,thread_id,source,event_types_json,label_filters_json,heartbeat_interval_ms,
              created_at_ms,updated_at_ms)
         SELECT id, CASE WHEN n<=? THEN ? ELSE id END,
                CASE WHEN n=1 THEN 'devcoordinator' END,
                CASE WHEN n=1 THEN ? ELSE '[]' END,
                CASE WHEN n=1 THEN ? ELSE '{}' END, 60000, 0, 0 FROM ids",
    )
    .bind((MAX_TOTAL_SUBSCRIPTIONS - 4) as i64)
    .bind(MAX_SUBSCRIPTIONS_PER_THREAD as i64)
    .bind(full.to_string())
    .bind(serde_json::to_string(&registration(full).event_types)?)
    .bind(serde_json::to_string(&registration(full).labels)?)
    .execute(store.pool.as_ref())
    .await?;
    assert_eq!(
        store
            .set_alarm(full, deadline("full", 100), /*now*/ 0)
            .await,
        Err(StoreError::ThreadCapacity)
    );
    let mut extra_label = registration(unrelated);
    extra_label
        .labels
        .insert("repository_id".into(), "test".into());
    let mut other_events = registration(unrelated);
    other_events.event_types.remove("source.unavailable");
    for filter in [extra_label, other_events, registration(owner)] {
        store
            .ensure_event_route(unrelated, filter, /*now*/ 0)
            .await?;
    }
    let plan = QueryBuilder::<Sqlite>::new("EXPLAIN QUERY PLAN ")
        .push(ACTIVE_SUBSCRIPTION_COUNT)
        .build()
        .fetch_all(store.pool.as_ref())
        .await?;
    assert!(plan.iter().any(|row| {
        row.get::<String, _>("detail")
            .contains("event_subscriptions_active_idx")
    }));
    store
        .ensure_event_route(owner, registration(owner), /*now*/ 0)
        .await?;
    let spec = AlarmSpec {
        expires_at_ms: Some(110),
        ..deadline("review-1", 100)
    };
    let alarm = store.set_alarm(owner, spec.clone(), /*now*/ 0).await?;
    // At the global limit only an exact owner registration can still attach.
    for _ in 0..2 {
        store
            .ensure_event_route(unrelated, registration(unrelated), /*now*/ 0)
            .await?;
    }
    assert_eq!(store.coordinator_subscriptions(unrelated).await?.len(), 4);
    assert_eq!(
        store
            .ensure_event_route(owner, registration(unrelated), /*now*/ 0)
            .await,
        Err(StoreError::TotalCapacity)
    );
    assert_eq!(
        store
            .set_alarm(owner, deadline("overflow", 100), /*now*/ 0)
            .await,
        Err(StoreError::TotalCapacity)
    );
    assert_eq!(
        store
            .set_alarm(owner, deadline("review-1", 110), /*now*/ 20)
            .await?,
        alarm,
    );
    assert!(
        store
            .acknowledge_alarm(owner, alarm.id, /*now*/ 100)
            .await
            .is_err()
    );
    store.collect_alarm_deadlines(/*now*/ 100).await?;
    runtime.close().await;

    let reopened = StateRuntime::init(config, "test-provider".into()).await?;
    let store = reopened.event_subscriptions();
    let due = store.due_alarms().await?;
    assert_eq!(
        due,
        vec![codex_event_subscriptions::Alarm {
            state: AlarmState::Due,
            ..alarm.clone()
        }]
    );
    assert_eq!(store.alarm_status(unrelated, alarm.id).await?, None);
    store
        .mark_alarm_delivered(owner, alarm.id, /*now*/ 101)
        .await?;
    store
        .mark_alarm_delivered(owner, alarm.id, /*now*/ 102)
        .await?;
    assert!(store.due_alarms().await?.is_empty());
    let acknowledged = store
        .acknowledge_alarm(owner, alarm.id, /*now*/ 103)
        .await?;
    assert_eq!(
        acknowledged,
        codex_event_subscriptions::Alarm {
            state: AlarmState::Acknowledged,
            delivered_at_ms: Some(101),
            acknowledged_at_ms: Some(103),
            ..alarm
        }
    );
    assert_eq!(
        store
            .acknowledge_alarm(owner, alarm.id, /*now*/ 104)
            .await?,
        acknowledged
    );
    assert_eq!(
        store.set_alarm(owner, spec, /*now*/ 120).await?,
        acknowledged,
    );
    reopened.close().await;
    Ok(())
}

#[tokio::test]
async fn stopped_background_permission_stays_suspended_until_user_work_restarts() -> Result<()> {
    let home = tempfile::tempdir()?;
    let config = SqliteConfig::new_for_testing(home.path().abs());
    let thread = ThreadId::new();
    let runtime = StateRuntime::init(config.clone(), "test-provider".into()).await?;
    let store = runtime.event_subscriptions();
    let alarm = store
        .set_alarm(thread, deadline("delivery-1", 100), /*now*/ 0)
        .await?;
    assert!(
        !store
            .read_wake_policy(thread)
            .await?
            .allows_background(alarm.id)
    );
    let granted = store
        .set_wake_policy(WakePolicyChange {
            thread_id: thread,
            scope: WakeScope::Thread,
            policy: WakePolicy::AllowBackground,
            expected_revision: 0,
            authorization_ref: "user grant".into(),
        })
        .await?;
    assert!(granted.allows_background(alarm.id));
    store
        .record_wake_lifecycle(thread, WakeLifecycle::UserStopped)
        .await?;
    runtime.close().await;

    let reopened = StateRuntime::init(config, "test-provider".into()).await?;
    let store = reopened.event_subscriptions();
    assert!(
        !store
            .read_wake_policy(thread)
            .await?
            .allows_background(alarm.id)
    );
    store
        .record_wake_lifecycle(thread, WakeLifecycle::UserStarted)
        .await?;
    assert!(
        store
            .read_wake_policy(thread)
            .await?
            .allows_background(alarm.id)
    );
    reopened.close().await;
    Ok(())
}

#[tokio::test]
async fn active_alarm_excludes_waits_and_unobserved_restart_time() -> Result<()> {
    let home = tempfile::tempdir()?;
    let config = SqliteConfig::new_for_testing(home.path().abs());
    let thread = ThreadId::new();
    let runtime = StateRuntime::init(config.clone(), "test-provider".into()).await?;
    let store = runtime.event_subscriptions();
    let alarm = store
        .set_alarm(
            thread,
            AlarmSpec {
                absolute_at_ms: None,
                active_work_ms: Some(100),
                ..deadline("work", 0)
            },
            /*now*/ 0,
        )
        .await?;
    store
        .observe_alarm_work(
            "op-1",
            AlarmWorkEvent::Start {
                thread_id: thread,
                eligible: true,
            },
            /*now*/ 0,
        )
        .await?;
    store
        .observe_alarm_work("op-1", AlarmWorkEvent::Wait, /*now*/ 40)
        .await?;
    store.collect_alarm_deadlines(/*now*/ 5_000).await?;
    assert!(store.due_alarms().await?.is_empty());
    store
        .observe_alarm_work("op-1", AlarmWorkEvent::Resume, /*now*/ 5_000)
        .await?;
    runtime.close().await;

    let reopened = StateRuntime::init(config, "test-provider".into()).await?;
    let store = reopened.event_subscriptions();
    store.collect_alarm_deadlines(/*now*/ 50_000).await?;
    assert!(store.due_alarms().await?.is_empty());
    store
        .observe_alarm_work(
            "op-2",
            AlarmWorkEvent::Start {
                thread_id: thread,
                eligible: true,
            },
            /*now*/ 50_000,
        )
        .await?;
    assert_eq!(store.next_alarm_deadline().await?, Some(50_060));
    store.collect_alarm_deadlines(/*now*/ 50_060).await?;
    assert_eq!(
        store.due_alarms().await?.first().map(|due| due.id),
        Some(alarm.id)
    );
    reopened.close().await;
    Ok(())
}

#[tokio::test]
async fn exact_terminal_tool_result_matches_after_it_was_observed() -> Result<()> {
    let home = tempfile::tempdir()?;
    let runtime = StateRuntime::init(
        SqliteConfig::new_for_testing(home.path().abs()),
        "test-provider".into(),
    )
    .await?;
    let thread = ThreadId::new();
    let store = runtime.event_subscriptions();
    let result = OperationResult {
        operation_id: "call_1".into(),
        tool_name: "mcp__test__observe".into(),
        outcome_class: OperationOutcome::Completed,
        result_code: None,
    };
    store
        .observe_alarm_result(thread, &result, /*now*/ 10)
        .await?;
    let spec = AlarmSpec {
        absolute_at_ms: None,
        operation_result: Some(result.clone()),
        ..deadline("after-tool", 0)
    };
    let other = store
        .set_alarm(
            thread,
            AlarmSpec {
                dedupe_key: "different-tool".into(),
                operation_result: Some(OperationResult {
                    tool_name: "other".into(),
                    ..result
                }),
                ..spec.clone()
            },
            /*now*/ 20,
        )
        .await?;
    let matching = store.set_alarm(thread, spec, /*now*/ 20).await?;
    store.collect_alarm_deadlines(/*now*/ 20).await?;
    assert_eq!(
        store.due_alarms().await?,
        vec![codex_event_subscriptions::Alarm {
            state: AlarmState::Due,
            ..matching
        }]
    );
    assert_eq!(store.alarm_status(thread, other.id).await?, Some(other));
    runtime.close().await;
    Ok(())
}
