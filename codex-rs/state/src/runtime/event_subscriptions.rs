use std::sync::Arc;

use codex_event_subscriptions::EventFilter;
use codex_event_subscriptions::EventSubscriptionService;
use codex_event_subscriptions::MAX_SUBSCRIPTIONS_PER_THREAD;
use codex_event_subscriptions::MAX_TOTAL_SUBSCRIPTIONS;
use codex_event_subscriptions::SourceCursor;
use codex_event_subscriptions::StoreError;
use codex_event_subscriptions::Subscription;
use codex_protocol::ThreadId;
use sqlx::Row;
use sqlx::SqlitePool;
use tokio::sync::Notify;
use tokio::sync::watch;
use uuid::Uuid;

mod alarm_routes;
mod alarm_work;
mod alarms;
mod storage;
mod wake_policy;
use storage::*;

#[cfg(test)]
#[path = "event_subscriptions_tests.rs"]
mod tests;

#[derive(Clone, Copy, Eq, PartialEq)]
enum AlarmDeliveryHealth {
    Unsupported,
    Unchecked,
    Requested,
    Checking,
    Available,
    Unavailable,
}

#[derive(Clone)]
pub struct SqliteEventSubscriptionStore {
    pool: Arc<SqlitePool>,
    runtime_id: String,
    service: EventSubscriptionService,
    source_changed: Arc<Notify>,
    alarm_delivery_health: watch::Sender<AlarmDeliveryHealth>,
}

impl SqliteEventSubscriptionStore {
    pub(crate) fn new(pool: Arc<SqlitePool>) -> Self {
        Self {
            pool,
            runtime_id: Uuid::now_v7().to_string(),
            service: EventSubscriptionService::default(),
            source_changed: Arc::new(Notify::new()),
            alarm_delivery_health: watch::Sender::new(AlarmDeliveryHealth::Unsupported),
        }
    }

    pub fn service(&self) -> EventSubscriptionService {
        self.service.clone()
    }

    pub(crate) async fn delete_thread(&self, thread: ThreadId) -> anyhow::Result<()> {
        let thread_id = thread.to_string();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(
            "DELETE FROM event_subscriptions WHERE thread_id=?
             AND id NOT IN (SELECT subscription_id FROM project_automations)",
        )
        .bind(&thread_id)
        .execute(&mut *tx)
        .await?;
        for statement in [
            "DELETE FROM alarms WHERE thread_id=?",
            "DELETE FROM alarm_work_operations WHERE thread_id=?",
            "DELETE FROM alarm_work WHERE thread_id=?",
            "DELETE FROM alarm_operation_results WHERE thread_id=?",
            "DELETE FROM thread_wake_policy_state WHERE thread_id=?",
        ] {
            sqlx::query(statement)
                .bind(&thread_id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        self.source_changed.notify_one();
        self.service.notify_thread_ready(thread);
        Ok(())
    }
}
