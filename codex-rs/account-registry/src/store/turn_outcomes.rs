use codex_private_storage::open_private_read_write;
use codex_state::SqliteConfig;
use codex_state::SqlitePoolWriteExt;
use std::collections::HashMap;

use super::RegistryStore;
use super::RegistryStoreError;
use super::io_error;
use super::private_storage_error;
use crate::AccountId;

const OUTCOMES_DB: &str = "turn-outcomes.sqlite";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccountTurnOutcome {
    Success,
    ServerOverloaded,
    AudioProbeRejected,
    ReasoningEffortDisabledRejected,
    AstraBufferingMarkerMissing,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AccountTurnCounts {
    pub success: u64,
    /// Historical failure bucket, including Astra compatibility rejections.
    pub server_overloaded: u64,
}

impl RegistryStore {
    /// Record one outcome per local profile and logical turn. A later successful
    /// completion takes precedence in the totals. Each observed failure reason
    /// retains its first timestamp independently of the final result.
    pub async fn record_turn_outcome(
        &self,
        sqlite: &SqliteConfig,
        account_id: &AccountId,
        thread_id: &str,
        turn_id: &str,
        outcome: AccountTurnOutcome,
    ) -> Result<(), RegistryStoreError> {
        let failure = match outcome {
            AccountTurnOutcome::Success => None,
            AccountTurnOutcome::ServerOverloaded => Some("server_overloaded"),
            AccountTurnOutcome::AudioProbeRejected => Some("audio_probe_rejected"),
            AccountTurnOutcome::ReasoningEffortDisabledRejected => {
                Some("reasoning_effort_disabled_rejected")
            }
            AccountTurnOutcome::AstraBufferingMarkerMissing => {
                Some("astra_buffering_marker_missing")
            }
        }
        .map(|reason| (reason, chrono::Utc::now().timestamp_millis()));
        let path = self.accounts_dir.join(OUTCOMES_DB);
        open_private_read_write(&path).map_err(private_storage_error)?;
        let pool = sqlite
            .open_read_write_pool(&path)
            .await
            .map_err(outcome_storage_error)?;
        let mut transaction = pool
            .begin_immediate()
            .await
            .map_err(outcome_storage_error)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS turn_outcomes (
                account_id TEXT NOT NULL, thread_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                success INTEGER NOT NULL CHECK (success IN (0, 1)),
                PRIMARY KEY(account_id, thread_id, turn_id)
            ) WITHOUT ROWID",
        )
        .execute(&mut *transaction)
        .await
        .map_err(outcome_storage_error)?;
        sqlx::query(
            "INSERT INTO turn_outcomes(account_id, thread_id, turn_id, success)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(account_id, thread_id, turn_id) DO UPDATE SET success = excluded.success
             WHERE excluded.success > turn_outcomes.success",
        )
        .bind(account_id.as_str())
        .bind(thread_id)
        .bind(turn_id)
        .bind(failure.is_none())
        .execute(&mut *transaction)
        .await
        .map_err(outcome_storage_error)?;
        if let Some((reason, observed_at_ms)) = failure {
            // The first version allowed only two reasons. Widen its CHECK in this
            // same write transaction, retaining the key and timestamps for old clients.
            let migrate = matches!(
                outcome,
                AccountTurnOutcome::ReasoningEffortDisabledRejected
                    | AccountTurnOutcome::AstraBufferingMarkerMissing
            ) && sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema
                    WHERE type = 'table' AND name = 'turn_failure_reasons'
                    AND instr(sql, 'audio_probe_rejected') > 0
                    AND instr(sql, 'astra_buffering_marker_missing') = 0)",
            )
            .fetch_one(&mut *transaction)
            .await
            .map_err(outcome_storage_error)?;
            if migrate {
                sqlx::query("ALTER TABLE turn_failure_reasons RENAME TO turn_failure_reasons_v1")
                    .execute(&mut *transaction)
                    .await
                    .map_err(outcome_storage_error)?;
            }
            // Older success=0 rows do not identify a cause. Only explicit observations
            // may populate this table, in the same transaction as the outcome.
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS turn_failure_reasons (
                    account_id TEXT NOT NULL, thread_id TEXT NOT NULL, turn_id TEXT NOT NULL,
                    reason TEXT NOT NULL CHECK (reason IN (
                        'server_overloaded', 'audio_probe_rejected', 'reasoning_effort_disabled_rejected',
                        'astra_buffering_marker_missing'
                    )),
                    observed_at_ms INTEGER NOT NULL,
                    PRIMARY KEY(account_id, thread_id, turn_id, reason)
                ) WITHOUT ROWID",
            )
            .execute(&mut *transaction)
            .await
            .map_err(outcome_storage_error)?;
            if migrate {
                sqlx::query(
                    "INSERT INTO turn_failure_reasons
                     SELECT account_id, thread_id, turn_id, reason, observed_at_ms
                     FROM turn_failure_reasons_v1",
                )
                .execute(&mut *transaction)
                .await
                .map_err(outcome_storage_error)?;
                sqlx::query("DROP TABLE turn_failure_reasons_v1")
                    .execute(&mut *transaction)
                    .await
                    .map_err(outcome_storage_error)?;
            }
            sqlx::query(
                "CREATE INDEX IF NOT EXISTS turn_failure_reasons_by_time
                 ON turn_failure_reasons(observed_at_ms)",
            )
            .execute(&mut *transaction)
            .await
            .map_err(outcome_storage_error)?;
            sqlx::query(
                "INSERT INTO turn_failure_reasons(account_id, thread_id, turn_id, reason, observed_at_ms)
                 VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT(account_id, thread_id, turn_id, reason) DO NOTHING",
            )
            .bind(account_id.as_str())
            .bind(thread_id)
            .bind(turn_id)
            .bind(reason)
            .bind(observed_at_ms)
            .execute(&mut *transaction)
            .await
            .map_err(outcome_storage_error)?;
        }
        transaction.commit().await.map_err(outcome_storage_error)
    }

    /// Only a positive observation is durable. A thread stays confirmed across
    /// account changes without retaining any response, account or header content.
    pub async fn confirm_astra_buffering(
        &self,
        sqlite: &SqliteConfig,
        thread_id: &str,
    ) -> Result<(), RegistryStoreError> {
        let path = self.accounts_dir.join(OUTCOMES_DB);
        open_private_read_write(&path).map_err(private_storage_error)?;
        let pool = sqlite
            .open_read_write_pool(&path)
            .await
            .map_err(outcome_storage_error)?;
        let mut transaction = pool
            .begin_immediate()
            .await
            .map_err(outcome_storage_error)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS astra_buffering_threads (thread_id TEXT PRIMARY KEY) WITHOUT ROWID",
        )
        .execute(&mut *transaction).await.map_err(outcome_storage_error)?;
        sqlx::query("INSERT INTO astra_buffering_threads VALUES (?) ON CONFLICT DO NOTHING")
            .bind(thread_id)
            .execute(&mut *transaction)
            .await
            .map_err(outcome_storage_error)?;
        transaction.commit().await.map_err(outcome_storage_error)
    }

    pub async fn has_confirmed_astra_buffering(
        &self,
        sqlite: &SqliteConfig,
        thread_id: &str,
    ) -> Result<bool, RegistryStoreError> {
        let path = self.accounts_dir.join(OUTCOMES_DB);
        if !path.try_exists().map_err(outcome_storage_error)? {
            return Ok(false);
        }
        let pool = sqlite
            .open_read_only_pool(&path, /*busy_timeout*/ None)
            .await
            .map_err(outcome_storage_error)?;
        let initialized: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'astra_buffering_threads')",
        ).fetch_one(&pool).await.map_err(outcome_storage_error)?;
        if !initialized {
            return Ok(false);
        }
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM astra_buffering_threads WHERE thread_id = ?)",
        )
        .bind(thread_id)
        .fetch_one(&pool)
        .await
        .map_err(outcome_storage_error)
    }

    pub async fn turn_outcome_counts(
        &self,
        sqlite: &SqliteConfig,
    ) -> Result<HashMap<AccountId, AccountTurnCounts>, RegistryStoreError> {
        let path = self.accounts_dir.join(OUTCOMES_DB);
        if !path.try_exists().map_err(outcome_storage_error)? {
            return Ok(HashMap::new());
        }
        let pool = sqlite
            .open_read_only_pool(&path, /*busy_timeout*/ None)
            .await
            .map_err(outcome_storage_error)?;
        // A concurrent first writer may still be initializing the empty database.
        let initialized: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'turn_outcomes')",
        ).fetch_one(&pool).await.map_err(outcome_storage_error)?;
        if !initialized {
            return Ok(HashMap::new());
        }
        let rows = sqlx::query_as::<_, (String, u64, u64)>(
            "SELECT account_id, SUM(success), COUNT(*) - SUM(success)
             FROM turn_outcomes GROUP BY account_id",
        )
        .fetch_all(&pool)
        .await
        .map_err(outcome_storage_error)?;
        rows.into_iter()
            .map(|(id, success, server_overloaded)| {
                Ok((
                    id.parse().map_err(outcome_storage_error)?,
                    AccountTurnCounts {
                        success,
                        server_overloaded,
                    },
                ))
            })
            .collect()
    }
}

fn outcome_storage_error(
    error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> RegistryStoreError {
    io_error("access account turn outcomes", std::io::Error::other(error))
}
