//! Keeps required compaction and its continuing turn on the same authentication owner.

use super::session::Session;
use super::step_context::StepContext;
use super::turn_context::TurnContext;
use crate::client::LongCapacityRejections;
use crate::compact_model_fallback::should_retry_with_current_model;
use crate::responses_metadata::CompactionTurnMetadata;
use crate::responses_retry::AstraRejection;
use crate::responses_retry::ResponseProgress;
use codex_account_registry::AccountId;
use codex_account_registry::AccountTurnOutcome;
use codex_analytics::CompactionImplementation;
use codex_analytics::CompactionPhase;
use codex_analytics::CompactionTrigger;
use codex_login::AuthManagerLease;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::Result;
use std::sync::Arc;

impl Session {
    pub(crate) async fn try_compaction_auth_failover(
        &self,
        step: &StepContext,
        sending_account: Option<&AccountId>,
        metadata: CompactionTurnMetadata,
        progress: &ResponseProgress,
        error: &CodexErr,
        request_store: &codex_extension_api::ExtensionData,
    ) -> Result<Option<Arc<TurnContext>>> {
        let turn = &step.turn;
        // Local compaction sends initial turn settings, remote sends the captured step.
        let model = match metadata.implementation() {
            CompactionImplementation::Responses => &turn.model_info().slug,
            CompactionImplementation::ResponsesCompactionV2 => &step.settings.model_info.slug,
        };
        let auto = matches!(metadata.trigger(), CompactionTrigger::Auto)
            && matches!(
                metadata.phase(),
                CompactionPhase::PreTurn | CompactionPhase::MidTurn | CompactionPhase::PostTurn
            );
        let reasoning_rejected = auto && codex_api::is_astra_reasoning_rejection(error, model);
        let can_switch = auto
            && if reasoning_rejected {
                !progress.output_started()
            } else {
                !progress.blocks_account_switch(error)
            };
        let model_rejected =
            can_switch && self.record_model_access_rejection(turn, sending_account, model, error);
        let streak = request_store.get_or_init(LongCapacityRejections::default);
        let rejected = match error.details() {
            CodexErrorDetails::UsageLimitReached(limit) => {
                streak.reset();
                self.record_usage_limit_rejection(
                    turn, limit, /*unaccepted_sampling_account*/ None,
                )
                .await
            }
            CodexErrorDetails::ServerOverloaded => streak.reached_threshold(),
            _ if reasoning_rejected => {
                streak.reset();
                self.record_astra_rejection(
                    turn,
                    sending_account,
                    AstraRejection::DisabledReasoning,
                )
                .await
            }
            _ => {
                streak.reset();
                model_rejected
            }
        };
        if !rejected || !can_switch {
            return Ok(None);
        }
        let previous = self
            .turn_context_for_sub_id(&turn.sub_id)
            .await
            .ok_or(CodexErr::TurnAborted)?;
        // A retired previous model should not force an otherwise healthy chat off
        // its account. The remote compactor tries the current model first.
        if model_rejected
            && matches!(
                metadata.implementation(),
                CompactionImplementation::ResponsesCompactionV2
            )
            && should_retry_with_current_model(error, turn, &previous)
        {
            return Ok(None);
        }
        let Some(next) = Box::pin(self.failover_turn_auth(turn, model)).await else {
            return Ok(None);
        };
        let next = Arc::new(next);
        // A previous-model compactor has different settings from the running task.
        // Publish its new auth without replacing the task's model or live settings.
        let authority = if Arc::ptr_eq(&previous, turn) {
            Arc::clone(&next)
        } else {
            let lease = next
                .extension_data
                .get::<AuthManagerLease>()
                .ok_or(CodexErr::TurnAborted)?;
            Arc::new(previous.with_auth_lease(self, lease.as_ref().clone()))
        };
        self.publish_failover_turn_auth(&previous, &authority)
            .await?;
        if matches!(error.details(), CodexErrorDetails::ServerOverloaded)
            && matches!(
                metadata.phase(),
                CompactionPhase::PreTurn | CompactionPhase::MidTurn
            )
        {
            let lease = turn.extension_data.get::<AuthManagerLease>();
            self.record_account_turn_outcome(
                turn,
                lease.as_deref().and_then(AuthManagerLease::account_id),
                AccountTurnOutcome::ServerOverloaded,
            )
            .await;
        }
        streak.reset();
        Ok(Some(next))
    }

    pub(crate) async fn reconcile_turn_auth(&self, turn: &Arc<TurnContext>) -> Arc<TurnContext> {
        if let Some(current) = self.turn_context_for_sub_id(&turn.sub_id).await
            && current.local_profile_id() != turn.local_profile_id()
        {
            return current;
        }
        Arc::clone(turn)
    }

    pub(crate) async fn reconcile_compaction_turn_auth(
        &self,
        turn: &Arc<TurnContext>,
    ) -> Arc<TurnContext> {
        let current = self.reconcile_turn_auth(turn).await;
        if !Arc::ptr_eq(&current, turn)
            && let Some(lease) = current.extension_data.get::<AuthManagerLease>()
        {
            return Arc::new(turn.with_auth_lease(self, lease.as_ref().clone()));
        }
        Arc::clone(turn)
    }

    pub(crate) async fn reconcile_compaction_step_auth(
        &self,
        step: &Arc<StepContext>,
    ) -> Arc<StepContext> {
        let turn = self.reconcile_compaction_turn_auth(&step.turn).await;
        if Arc::ptr_eq(&turn, &step.turn) {
            return Arc::clone(step);
        }
        Arc::new(StepContext {
            turn,
            ..step.as_ref().clone()
        })
    }
}
