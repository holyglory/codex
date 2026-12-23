//! Records resolved regular-turn outcomes for the profile that performed the work.

use std::sync::Mutex;
use std::sync::PoisonError;

use codex_account_registry::AccountId;
use codex_account_registry::AccountTurnOutcome;
use codex_account_registry::RegistryStore;
use codex_login::AuthManagerLease;
use codex_login::ModelCapacityOutcome;
use codex_login::SharedProfileAuthRouter;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::protocol::CodexErrorInfo;
use codex_protocol::protocol::ErrorEvent;

use super::session::Session;
use super::turn_context::TurnContext;
use crate::responses_retry::AstraRejection;

/// Shared by the authentication contexts for one regular turn.
#[derive(Default)]
pub(crate) struct AccountTurnSampling(Mutex<Option<(AccountId, AccountTurnOutcome)>>);

impl AccountTurnSampling {
    pub(super) fn failed(turn: &TurnContext, account_id: Option<&AccountId>, error: &CodexErr) {
        let overloaded = matches!(error.details(), CodexErrorDetails::ServerOverloaded);
        Self::observe(
            turn,
            account_id.filter(|_| overloaded),
            AccountTurnOutcome::ServerOverloaded,
        );
    }

    pub(super) fn failed_required_compaction(turn: &TurnContext, error: &CodexErr) {
        let lease = turn.extension_data.get::<AuthManagerLease>();
        Self::failed(
            turn,
            lease.as_deref().and_then(AuthManagerLease::account_id),
            error,
        );
    }

    pub(super) fn observe(
        turn: &TurnContext,
        account_id: Option<&AccountId>,
        outcome: AccountTurnOutcome,
    ) {
        if let Some(sampling) = turn.extension_data.get::<Self>() {
            *sampling.0.lock().unwrap_or_else(PoisonError::into_inner) =
                account_id.cloned().map(|account_id| (account_id, outcome));
        }
    }
}

impl Session {
    /// Book even the last rejected account, when no further switch is possible.
    pub(super) async fn record_astra_rejection(
        &self,
        turn: &TurnContext,
        sending_account: Option<&AccountId>,
        rejection: AstraRejection,
    ) -> bool {
        let Some(lease) = turn.extension_data.get::<AuthManagerLease>() else {
            return false;
        };
        let Some(account_id) = super::account_routing::managed_chatgpt_profile_id(&lease)
            .filter(|id| Some(*id) == sending_account)
        else {
            return false;
        };
        let (penalty, outcome, event, kind) = match rejection {
            AstraRejection::AudioProbe => (
                ModelCapacityOutcome::AudioProbeRejected,
                AccountTurnOutcome::AudioProbeRejected,
                "codex.audio_probe_rejection",
                "invalid_value",
            ),
            AstraRejection::MissingBufferingMarker => (
                ModelCapacityOutcome::AstraBufferingMarkerMissing,
                AccountTurnOutcome::AstraBufferingMarkerMissing,
                "codex.astra_buffering_rejection",
                "astra_buffering_marker_missing",
            ),
            AstraRejection::DisabledReasoning => {
                let Some(sampling) = turn.extension_data.get::<AccountTurnSampling>() else {
                    return false;
                };
                // A completed answer can precede a rejected post-turn compaction.
                // Keep the answer, but don't overwrite this account's failure on close.
                let _ = sampling
                    .0
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take_if(|(id, _)| id == account_id);
                (
                    ModelCapacityOutcome::ReasoningEffortDisabledRejected,
                    AccountTurnOutcome::ReasoningEffortDisabledRejected,
                    "codex.astra_reasoning_rejection",
                    "reasoning_effort_disabled_rejected",
                )
            }
        };
        let observation = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()
            .and_then(|router| {
                router
                    .record_model_capacity_outcome(
                        self.thread_id,
                        account_id,
                        penalty,
                        chrono::Utc::now().timestamp(),
                    )
                    .ok()
            });
        tracing::info!(
            event.name = event,
            error.kind = kind,
            local_account_id = account_id.as_str(),
            thread_id = %self.thread_id,
            turn_id = turn.sub_id.as_str(),
            penalty_applied = observation.is_some_and(|value| value.penalty_applied),
            "The provider rejected an Astra request"
        );
        self.record_account_turn_outcome(turn, Some(account_id), outcome)
            .await;
        lease.automatically_selected()
    }

    pub(crate) async fn record_completed_account_turn(
        &self,
        turn: &TurnContext,
        error: Option<&ErrorEvent>,
    ) {
        let Some(sampling) = turn.extension_data.get::<AccountTurnSampling>() else {
            return;
        };
        let resolved = sampling
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some((account_id, outcome)) = resolved
            && (error.is_none()
                || (matches!(outcome, AccountTurnOutcome::ServerOverloaded)
                    && error.is_some_and(|error| {
                        error.codex_error_info == Some(CodexErrorInfo::ServerOverloaded)
                    })))
        {
            self.record_account_turn_outcome(turn, Some(&account_id), outcome)
                .await;
        }
    }

    pub(super) async fn record_account_turn_outcome(
        &self,
        turn: &TurnContext,
        account_id: Option<&AccountId>,
        outcome: AccountTurnOutcome,
    ) {
        let Some(account_id) = account_id else {
            return;
        };
        if turn.extension_data.get::<AccountTurnSampling>().is_none() {
            return;
        }
        let store = RegistryStore::new(&turn.config.codex_home);
        let thread_id = self.thread_id.to_string();
        if Box::pin(store.record_turn_outcome(
            &turn.config.sqlite,
            account_id,
            &thread_id,
            &turn.sub_id,
            outcome,
        ))
        .await
        .is_err()
        {
            tracing::warn!("Failed to record a managed account turn outcome");
        }
    }
}
