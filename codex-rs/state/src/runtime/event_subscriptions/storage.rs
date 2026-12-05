use codex_event_subscriptions::StoreError;
use codex_protocol::ThreadId;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sqlx::SqliteConnection;
use uuid::Uuid;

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
