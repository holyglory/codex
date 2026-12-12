use codex_event_subscriptions::ScopedWakePolicy;
use codex_event_subscriptions::StoreError;
use codex_event_subscriptions::ThreadWakePolicy;
use codex_event_subscriptions::WakeLifecycle;
use codex_event_subscriptions::WakePolicyChange;
use codex_event_subscriptions::WakeScope;
use codex_protocol::ThreadId;
use sqlx::Row;
use sqlx::SqliteConnection;

use super::SqliteEventSubscriptionStore;
use super::storage::encode;
use super::storage::next_revision;
use super::storage::store_error;

impl SqliteEventSubscriptionStore {
    pub async fn read_wake_policy(
        &self,
        thread_id: ThreadId,
    ) -> Result<ThreadWakePolicy, StoreError> {
        let mut tx = self.pool.begin().await.map_err(store_error)?;
        let policy = read_policy(&mut tx, thread_id).await?;
        tx.commit().await.map_err(store_error)?;
        Ok(policy)
    }

    pub async fn set_wake_policy(
        &self,
        change: WakePolicyChange,
    ) -> Result<ThreadWakePolicy, StoreError> {
        let key = change.scope.key()?;
        if change.authorization_ref.is_empty()
            || change.authorization_ref.len() > 256
            || change.authorization_ref.chars().any(char::is_control)
        {
            return Err(StoreError::InvalidData);
        }
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(store_error)?;
        let current = read_policy(&mut tx, change.thread_id).await?;
        if current.revision != change.expected_revision {
            return Err(StoreError::RevisionConflict {
                expected: change.expected_revision,
                actual: current.revision,
            });
        }
        match &change.scope {
            WakeScope::Thread => {}
            WakeScope::Subscription { subscription_id } => {
                let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM event_subscriptions WHERE id = ? AND thread_id = ?)")
                    .bind(subscription_id.to_string()).bind(change.thread_id.to_string()).fetch_one(&mut *tx).await.map_err(store_error)?;
                if !valid {
                    return Err(StoreError::InvalidData);
                }
            }
            WakeScope::ProjectDelivery { .. } | WakeScope::ProjectReview { .. } => {
                return Err(StoreError::InvalidData);
            }
        }
        if current.policies.len() >= 256
            && !current
                .policies
                .iter()
                .any(|entry| entry.scope == change.scope)
        {
            return Err(StoreError::ThreadCapacity);
        }
        let revision = next_revision(&mut tx).await?;
        sqlx::query("INSERT INTO thread_wake_policy_state(thread_id, revision) VALUES (?, ?) ON CONFLICT(thread_id) DO UPDATE SET revision = excluded.revision")
            .bind(change.thread_id.to_string()).bind(revision).execute(&mut *tx).await.map_err(store_error)?;
        sqlx::query("INSERT INTO thread_wake_policies(thread_id, scope_json, policy_json, revision, authorization_ref) VALUES (?, ?, ?, ?, ?) ON CONFLICT(thread_id, scope_json) DO UPDATE SET policy_json = excluded.policy_json, revision = excluded.revision, authorization_ref = excluded.authorization_ref")
            .bind(change.thread_id.to_string()).bind(key).bind(encode(&change.policy)?).bind(revision).bind(change.authorization_ref)
            .execute(&mut *tx).await.map_err(store_error)?;
        let result = read_policy(&mut tx, change.thread_id).await?;
        tx.commit().await.map_err(store_error)?;
        self.service.notify_deadline_change();
        Ok(result)
    }

    pub async fn record_wake_lifecycle(
        &self,
        thread_id: ThreadId,
        event: WakeLifecycle,
    ) -> Result<(), StoreError> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(store_error)?;
        if event == WakeLifecycle::UserStarted {
            let suspended: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM thread_wake_policy_state
                 WHERE thread_id=? AND stopped_revision>resumed_revision)",
            )
            .bind(thread_id.to_string())
            .fetch_one(&mut *tx)
            .await
            .map_err(store_error)?;
            if !suspended {
                return Ok(());
            }
        }
        let revision = next_revision(&mut tx).await?;
        sqlx::query("INSERT INTO thread_wake_policy_state(thread_id, revision) VALUES (?, ?) ON CONFLICT(thread_id) DO UPDATE SET revision = excluded.revision")
            .bind(thread_id.to_string()).bind(revision).execute(&mut *tx).await.map_err(store_error)?;
        let query = match event {
            WakeLifecycle::UserStarted => {
                "UPDATE thread_wake_policy_state SET resumed_revision = ? WHERE thread_id = ?"
            }
            WakeLifecycle::UserStopped => {
                "UPDATE thread_wake_policy_state SET stopped_revision = ? WHERE thread_id = ?"
            }
        };
        sqlx::query(query)
            .bind(revision)
            .bind(thread_id.to_string())
            .execute(&mut *tx)
            .await
            .map_err(store_error)?;
        if event == WakeLifecycle::UserStopped {
            // Stop cancels pending immediate triggers, preserving timed/event alarms.
            sqlx::query("UPDATE event_subscription_pending_wakes SET manual_pending = 0 WHERE subscription_id IN (SELECT id FROM event_subscriptions WHERE thread_id = ?)")
                .bind(thread_id.to_string()).execute(&mut *tx).await.map_err(store_error)?;
            sqlx::query("DELETE FROM event_subscription_pending_wakes WHERE event_pending = 0 AND heartbeat_pending = 0 AND manual_pending = 0 AND subscription_id IN (SELECT id FROM event_subscriptions WHERE thread_id = ?)")
                .bind(thread_id.to_string()).execute(&mut *tx).await.map_err(store_error)?;
        }
        tx.commit().await.map_err(store_error)?;
        self.service.notify_deadline_change();
        Ok(())
    }
}

async fn read_policy(
    connection: &mut SqliteConnection,
    thread_id: ThreadId,
) -> Result<ThreadWakePolicy, StoreError> {
    let state = sqlx::query("SELECT revision, stopped_revision, resumed_revision FROM thread_wake_policy_state WHERE thread_id = ?")
        .bind(thread_id.to_string()).fetch_optional(&mut *connection).await.map_err(store_error)?;
    let Some(state) = state else {
        return Ok(ThreadWakePolicy::default());
    };
    let rows = sqlx::query("SELECT scope_json, policy_json, revision, authorization_ref FROM thread_wake_policies WHERE thread_id = ? ORDER BY scope_json")
        .bind(thread_id.to_string()).fetch_all(connection).await.map_err(store_error)?;
    let mut policies = Vec::with_capacity(rows.len());
    for row in rows {
        policies.push(ScopedWakePolicy {
            scope: serde_json::from_str(row.try_get("scope_json").map_err(store_error)?)
                .map_err(|_| StoreError::InvalidData)?,
            policy: serde_json::from_str(row.try_get("policy_json").map_err(store_error)?)
                .map_err(|_| StoreError::InvalidData)?,
            revision: row.try_get("revision").map_err(store_error)?,
            authorization_ref: row.try_get("authorization_ref").map_err(store_error)?,
        });
    }
    Ok(ThreadWakePolicy {
        revision: state.try_get("revision").map_err(store_error)?,
        stopped_revision: state.try_get("stopped_revision").map_err(store_error)?,
        resumed_revision: state.try_get("resumed_revision").map_err(store_error)?,
        policies,
    })
}
