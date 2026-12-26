use codex_event_subscriptions::MAX_SUBSCRIPTIONS_PER_THREAD;
use codex_event_subscriptions::MAX_TOTAL_SUBSCRIPTIONS;
use codex_event_subscriptions::StoreError;
use codex_protocol::ThreadId;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sqlx::SqliteConnection;
use uuid::Uuid;

// Keep this predicate identical to queue migration 0009. Only the canonical
// owner-bound route is exempt. Other Coordinator events and heartbeats count.
pub(super) const ACTIVE_SUBSCRIPTION_COUNT: &str = r#"
SELECT COUNT(*) FROM event_subscriptions
WHERE source IS NOT 'devcoordinator'
   OR event_types_json IS NOT '["review.reminder","source.cursor_stale","source.unavailable"]'
   OR label_filters_json IS NOT ('{"owner_thread_id":"' || thread_id || '"}')
   OR heartbeat_interval_ms IS NOT NULL
   OR next_heartbeat_at_ms IS NOT NULL
"#;

/// Check the tentative insert inside its immediate transaction. Using the
/// stored row gives both insertion paths exactly the same classification.
pub(super) async fn check_subscription_capacity(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    thread: ThreadId,
) -> Result<(), StoreError> {
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM event_subscriptions WHERE thread_id=?")
            .bind(thread.to_string())
            .fetch_one(&mut **tx)
            .await
            .map_err(store_error)?;
    if count > MAX_SUBSCRIPTIONS_PER_THREAD as i64 {
        return Err(StoreError::ThreadCapacity);
    }
    let active: i64 = sqlx::query_scalar(ACTIVE_SUBSCRIPTION_COUNT)
        .fetch_one(&mut **tx)
        .await
        .map_err(store_error)?;
    if active > MAX_TOTAL_SUBSCRIPTIONS as i64 {
        return Err(StoreError::TotalCapacity);
    }
    Ok(())
}

pub(super) fn store_error(error: sqlx::Error) -> StoreError {
    tracing::debug!(%error, "alarm store query failed");
    StoreError::Unavailable("SQLite query failed".into())
}

pub(super) fn encode<T: Serialize>(value: &T) -> Result<String, StoreError> {
    serde_json::to_string(value).map_err(|_| StoreError::InvalidData)
}

pub(super) fn decode<T: DeserializeOwned>(value: &str) -> Result<T, StoreError> {
    serde_json::from_str(value).map_err(|_| StoreError::InvalidData)
}

pub(super) fn parse_thread_id(value: &str) -> Result<ThreadId, StoreError> {
    ThreadId::from_string(value).map_err(|_| StoreError::InvalidData)
}

pub(super) fn parse_uuid(value: &str) -> Result<Uuid, StoreError> {
    Uuid::parse_str(value).map_err(|_| StoreError::InvalidData)
}

pub(super) async fn next_revision(connection: &mut SqliteConnection) -> Result<i64, StoreError> {
    sqlx::query_scalar(
        "UPDATE event_subscription_revisions SET revision=revision+1
         WHERE singleton=1 RETURNING revision",
    )
    .fetch_one(connection)
    .await
    .map_err(store_error)
}
