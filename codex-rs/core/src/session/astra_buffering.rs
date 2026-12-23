//! The chat remembers positive observations only. Transport attempts have
//! separate marker state even when a request store or socket is reused.
use super::account_turn_outcomes::AccountTurnSampling;
use super::session::Session;
use super::turn_context::TurnContext;
use codex_account_registry::RegistryStore;
use codex_extension_api::ExtensionData;
use codex_login::AuthManagerLease;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result;
use std::sync::Arc;

pub(crate) enum AstraBufferingHistory {
    Unconfirmed,
    PendingPersistence,
    Confirmed,
}

impl Session {
    pub(super) async fn prepare_astra_buffering(
        &self,
        turn: &TurnContext,
        model: &str,
        request: &ExtensionData,
    ) -> Result<()> {
        if model != "gpt-6.3-astra"
            || turn.extension_data.get::<AccountTurnSampling>().is_none()
            || turn
                .extension_data
                .get::<AuthManagerLease>()
                .as_deref()
                .and_then(super::account_routing::managed_chatgpt_profile_id)
                .is_none()
        {
            return Ok(());
        }
        let thread = &self.services.thread_extension_data;
        let history = if let Some(history) = thread.get::<AstraBufferingHistory>() {
            history
        } else {
            let confirmed = !turn.config.ephemeral
                && RegistryStore::new(&turn.config.codex_home)
                    .has_confirmed_astra_buffering(&turn.config.sqlite, &self.thread_id.to_string())
                    .await
                    .map_err(|_| {
                        CodexErr::Fatal(
                            "Could not read the chat's Astra buffering history.".to_owned(),
                        )
                    })?;
            thread.get_or_init(|| {
                if confirmed {
                    AstraBufferingHistory::Confirmed
                } else {
                    AstraBufferingHistory::Unconfirmed
                }
            })
        };
        request.insert_arc(history);
        Ok(())
    }

    pub(super) async fn remember_astra_buffering(
        &self,
        turn: &TurnContext,
        request: &ExtensionData,
    ) {
        if !request
            .get::<codex_api::AstraBuffering>()
            .is_some_and(|check| check.confirmed())
            || matches!(
                request.get::<AstraBufferingHistory>().as_deref(),
                None | Some(AstraBufferingHistory::Confirmed)
            )
        {
            return;
        }
        let history = if !turn.config.ephemeral
            && RegistryStore::new(&turn.config.codex_home)
                .confirm_astra_buffering(&turn.config.sqlite, &self.thread_id.to_string())
                .await
                .is_err()
        {
            // Enforce it in this session and retry the write on the next confirmation.
            tracing::warn!("Could not persist the chat's Astra buffering history");
            AstraBufferingHistory::PendingPersistence
        } else {
            AstraBufferingHistory::Confirmed
        };
        let history = Arc::new(history);
        self.services
            .thread_extension_data
            .insert_arc(Arc::clone(&history));
        request.insert_arc(history);
    }
}
