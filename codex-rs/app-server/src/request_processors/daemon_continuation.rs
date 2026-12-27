//! Attempts one new continuation turn immediately after daemon thread restoration.
//! Completed or superseded work is discarded; recovery never waits for a later idle event.
//! Permissions and the saved local executor selection must match the resumed runtime.

use super::ThreadRequestProcessor;
use codex_app_server_protocol::ThreadEnvironment;
use codex_app_server_transport::daemon_recovery::InterruptedTurn;
use codex_core::CodexThread;
use codex_core::TurnInput;
use codex_core::TurnInputRequest;
use codex_core::TurnInputSubmission;
use codex_core::TurnStartOptions;
use codex_core::context::ContextualUserFragment;
use codex_core::context::InternalContextSource;
use codex_core::context::InternalModelContextFragment;
use codex_protocol::ThreadId;
use codex_protocol::protocol::EnvironmentConfigState;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::TurnAbortReason;
use codex_protocol::protocol::TurnAbortedEvent;
use codex_protocol::protocol::TurnContextItem;
use codex_rollout::ReverseJsonlScanner;
use codex_rollout::RolloutItem;
use codex_rollout::ScanOutcome;
use std::io;
use std::time::Instant;

/// Counts decoded bytes requested by the eligibility scan, separate from model replay.
struct TailReader<R> {
    inner: R,
    bytes_read: u64,
}

impl<R: io::Read> io::Read for TailReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(buf)?;
        self.bytes_read += count as u64;
        Ok(count)
    }
}

impl<R: io::Seek> io::Seek for TailReader<R> {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.inner.seek(pos)
    }
}

/// Check the durable tail, including events written after the shutdown snapshot.
/// A model-context checkpoint can be newer than the turn start. Walk past it while
/// retaining only one record and the most recent matching context.
fn interrupted_turn_context(
    reader: impl io::Read + io::Seek,
    turn_id: &str,
) -> io::Result<Option<TurnContextItem>> {
    let mut scanner = ReverseJsonlScanner::new(reader)?;
    let mut context = None;
    while let Some(record) = scanner.scan_next_rollout_line()? {
        let ScanOutcome::Parsed(line) = record else {
            // An unreadable record could be a Stop, completion, or newer turn.
            return Err(io::Error::other("ambiguous interrupted turn history"));
        };
        match line.item {
            RolloutItem::EventMsg {
                event: EventMsg::TurnStarted(start),
                ..
            } => {
                return Ok(context.filter(|_| start.turn_id == turn_id));
            }
            RolloutItem::EventMsg {
                event: EventMsg::TurnComplete(end),
                ..
            } if end.turn_id == turn_id => return Ok(None),
            RolloutItem::EventMsg {
                event: EventMsg::TurnAborted(abort),
                ..
            } if abort.turn_id.as_deref().is_none_or(|id| id == turn_id) => return Ok(None),
            RolloutItem::TurnContext(item)
                if context.is_none() && item.turn_id.as_deref() == Some(turn_id) =>
            {
                context = Some(item);
            }
            RolloutItem::SessionMeta(_) => break,
            _ => {}
        }
    }
    Ok(None)
}

impl ThreadRequestProcessor {
    pub(super) async fn continue_daemon_turn(
        &self,
        thread_id: ThreadId,
        thread: &CodexThread,
        saved: InterruptedTurn,
    ) {
        let Some(path) = thread.rollout_path() else {
            return;
        };
        let started = Instant::now();
        let turn_id = saved.turn_id.clone();
        let (stop, keep_running) = tokio::sync::oneshot::channel::<()>();
        let scan = tokio::task::spawn_blocking(move || {
            let mut reader = TailReader {
                inner: codex_rollout::open_rollout_seekable_reader(&path, || stop.is_closed())?,
                bytes_read: 0,
            };
            let result = interrupted_turn_context(&mut reader, &turn_id);
            tracing::info!(
                %thread_id,
                scan_ms = started.elapsed().as_millis(),
                scan_bytes = reader.bytes_read,
                history_eligible = matches!(&result, Ok(Some(_))),
                "checked daemon recovery turn history"
            );
            result
        })
        .await
        .map_err(io::Error::other)
        .flatten();
        drop(keep_running);
        let previous_context = match scan {
            Ok(Some(context)) => context,
            Ok(None) => return,
            Err(err) => {
                tracing::warn!(%thread_id, kind = ?err.kind(), "failed to read interrupted turn history");
                return;
            }
        };
        let config = thread.config_snapshot().await;
        let [environment] = config.environment_selections() else {
            return;
        };
        if environment.environment_id != codex_exec_server::LOCAL_ENVIRONMENT_ID
            || environment.config != EnvironmentConfigState::FromThread
            || saved.local_environment.as_ref() != Some(&ThreadEnvironment::from(environment))
        {
            return;
        }
        // Recovery must not override a stricter saved or newly configured policy.
        if previous_context.permission_profile != config.permission_profile {
            return;
        }
        let continuation = ContextualUserFragment::into(InternalModelContextFragment::new(
            InternalContextSource::from_static("daemon_recovery"),
            "The server restarted and interrupted the previous turn. Continue the unfinished work from the saved conversation. Check the current state before repeating actions that may already have completed.",
        ));
        let request = TurnInputRequest::new(TurnInput::ResponseItem(continuation)).on_start(
            TurnStartOptions {
                turn_trigger: Some("daemon_recovery".to_string()),
                final_output_json_schema: saved.output_schema,
                service_tier: saved.service_tier,
                cyber_access_program: saved.cyber_access_program,
                root_turn_id: previous_context.root_turn_id.clone(),
                ..Default::default()
            },
        );
        // Close the old turn in persisted history before exposing a new running turn.
        if thread
            .append_rollout_items(&[RolloutItem::EventMsg(EventMsg::TurnAborted(
                TurnAbortedEvent {
                    root_turn_id: None,
                    turn_id: Some(saved.turn_id.clone()),
                    client_turn_id: saved.client_turn_id,
                    reason: TurnAbortReason::Interrupted,
                    error: None,
                    started_at: None,
                    completed_at: None,
                    duration_ms: None,
                },
            ))])
            .await
            .is_err()
        {
            tracing::warn!(%thread_id, "failed to close interrupted turn history");
            return;
        }
        if !self.pending_daemon_turns.take(thread_id, &saved.turn_id) {
            if thread.flush_rollout().await.is_err() {
                tracing::warn!(%thread_id, "failed to flush stopped daemon turn");
            }
            tracing::info!(%thread_id, "stopped pending daemon continuation");
            return;
        }
        match thread.continue_turn_if_idle(request, saved.turn_id).await {
            Ok(TurnInputSubmission::Started { turn_id, .. }) => {
                tracing::info!(
                    %thread_id,
                    %turn_id,
                    continuation_ms = started.elapsed().as_millis(),
                    "daemon recovery started continuation"
                );
                crate::extensions::send_thread_warning(
                    &self.outgoing,
                    &self.thread_state_manager,
                    thread_id,
                    "Resuming interrupted work".to_string(),
                )
                .await;
            }
            Ok(TurnInputSubmission::NotSubmitted { reason }) => {
                tracing::debug!(%thread_id, ?reason, "recovery continuation was not started");
            }
            Ok(TurnInputSubmission::Steered { .. } | TurnInputSubmission::Accepted) => {
                // continue_turn_if_idle uses start_if_idle, which cannot steer or
                // enter the agent-message path that returns Accepted.
                unreachable!("continuation must start or decline")
            }
            Err(_) => tracing::warn!(%thread_id, "recovery continuation failed"),
        }
    }
}

#[cfg(test)]
#[path = "daemon_continuation_tests.rs"]
mod tests;
