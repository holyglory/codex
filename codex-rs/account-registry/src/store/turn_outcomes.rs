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
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AccountTurnCounts {
    pub success: u64,
    pub server_overloaded: u64,
}

impl RegistryStore {
    /// Record one outcome per local profile and logical turn. A later successful
    /// completion takes precedence over overload reports for the same turn.
    pub async fn record_turn_outcome(
        &self,
        sqlite: &SqliteConfig,
        account_id: &AccountId,
        thread_id: &str,
        turn_id: &str,
        outcome: AccountTurnOutcome,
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
        .bind(outcome == AccountTurnOutcome::Success)
        .execute(&mut *transaction)
        .await
        .map_err(outcome_storage_error)?;
        transaction.commit().await.map_err(outcome_storage_error)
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
