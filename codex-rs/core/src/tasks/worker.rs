//! Runs one installed task. After each regular response, the worker either
//! claims finalization or samples the input that arrived before admission closed.

use super::RegularTask;
use super::SessionTask;
use super::SessionTaskResult;
use super::admission;
use crate::session::SamplingInterrupt;
use crate::session::TurnInput;
use crate::session::session::Session;
use crate::session::turn_context::TurnContext;
use crate::state::TaskKind;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::WarningEvent;
use futures::future::BoxFuture;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing::trace_span;
use tracing::warn;

impl Session {
    pub(super) async fn may_continue_sampling(&self, ctx: &TurnContext) -> bool {
        ctx.terminal_error.lock().await.is_none() && !self.work_budget().is_exhausted()
    }

    pub(super) async fn run_task<T: SessionTask>(
        self: &Arc<Self>,
        mut ctx: Arc<TurnContext>,
        task: T,
        task_input: Vec<TurnInput>,
        task_cancellation_token: CancellationToken,
        task_done: &Arc<tokio::sync::Notify>,
    ) {
        let task_kind = task.kind();
        let mut _tool_result_capture = None;
        let mut task_result = async {
            let mut on_admitted = |ctx: &TurnContext| {
                if task_kind == TaskKind::Regular
                    && self.services.executed_tool_calls.captures_result_bodies()
                    && self.services.analytics_events_client.is_enabled()
                {
                    _tool_result_capture = self.services.executed_tool_calls.begin_turn(ctx);
                }
                ctx.turn_metadata_state.admit_git_enrichment();
                task.on_admitted(ctx);
            };
            // Both the host capacity wait and the account health check must
            // remain interruptible. Announce this logical turn exactly once.
            let host = self.host_turn_admission();
            let awaiting_admission = host.is_some() || ctx.awaiting_account_admission();
            if !awaiting_admission {
                on_admitted(&ctx);
            }
            if task_kind != TaskKind::Review {
                self.emit_turn_started(&ctx, task_kind).await;
            }
            let input = match host {
                Some(provider) => {
                    admission::admit(self, &ctx, provider, &task_cancellation_token).await?
                }
                None => task_input,
            };
            let input = if ctx.awaiting_account_admission() {
                let (admitted, input) =
                    admission::admit_account(self, &ctx, input, &task_cancellation_token).await?;
                ctx = admitted;
                input
            } else {
                input
            };
            if awaiting_admission {
                on_admitted(&ctx);
            }
            let run: BoxFuture<'static, SessionTaskResult> = Box::pin(task.run(
                Arc::clone(self),
                Arc::clone(&ctx),
                input,
                task_cancellation_token.child_token(),
            ));
            run.instrument(trace_span!("session_task.run")).await
        }
        .await;
        loop {
            // Already queued input needs no terminal flush. If the queue looks
            // empty, on_task_finished checks for a late steer under the slot lock.
            let requirements = match task_result {
                Ok(Some(output))
                    if !task_cancellation_token.is_cancelled()
                        && self.may_continue_sampling(&ctx).await
                        && !SamplingInterrupt::is_requested_for(self, &ctx).await
                        && self.input_queue.has_pending_input(&self.active_turn).await =>
                {
                    output.mcp_startup_requirements
                }
                result => {
                    // Private reviewers save their transcript together with the terminal event.
                    // Errors and cancellation retain their existing save path.
                    if (!self.is_private_guardian_reviewer().await
                        || task_cancellation_token.is_cancelled()
                        || result.is_err())
                        && let Err(err) = self.flush_rollout().await
                    {
                        warn!("failed to flush rollout before completing turn: {err}");
                        let message = format!(
                            "Failed to save the conversation transcript; \
                             Codex will continue retrying. Error: {err}"
                        );
                        self.send_event(&ctx, EventMsg::Warning(WarningEvent { message }))
                            .await;
                    }
                    if task_cancellation_token.is_cancelled() {
                        break;
                    }
                    let Some(requirements) = self
                        .on_task_finished(Arc::clone(&ctx), task_done, result)
                        .await
                    else {
                        break;
                    };
                    requirements
                }
            };
            task_result = RegularTask::sample(
                Arc::clone(self),
                Arc::clone(&ctx),
                Vec::new(),
                requirements,
                /*prewarmed_client_session*/ None,
                task_cancellation_token.child_token(),
            )
            .await;
        }
    }
}
