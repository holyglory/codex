//! Reuses observed model, tool, and approval activity to advance generic alarm triggers.
use std::collections::HashMap;

use codex_event_subscriptions::AlarmWorkEvent;
use codex_event_subscriptions::OperationOutcome;
use codex_event_subscriptions::OperationResult;
use codex_protocol::ThreadId;
use codex_state::SqliteEventSubscriptionStore;
use tokio::sync::mpsc;

pub(super) struct AlarmObservations {
    tx: mpsc::UnboundedSender<Observation>,
}

enum Observation {
    Work {
        operation_id: String,
        event: AlarmWorkEvent,
        at_ms: i64,
    },
    ApprovalTerminal {
        operation_id: String,
        outcome_class: OperationOutcome,
    },
    FinishedTool {
        operation_id: String,
        call_id: String,
        tool_name: String,
        outcome_class: OperationOutcome,
        at_ms: i64,
    },
}

impl AlarmObservations {
    pub(super) fn spawn(store: SqliteEventSubscriptionStore, thread_id: ThreadId) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut approvals = HashMap::new();
            while let Some(observation) = rx.recv().await {
                let outcome = match observation {
                    Observation::Work {
                        operation_id,
                        event,
                        at_ms,
                    } => store.observe_alarm_work(&operation_id, event, at_ms).await,
                    Observation::ApprovalTerminal {
                        operation_id,
                        outcome_class,
                    } => {
                        approvals.insert(operation_id, outcome_class);
                        Ok(())
                    }
                    Observation::FinishedTool {
                        operation_id,
                        call_id,
                        tool_name,
                        outcome_class,
                        at_ms,
                    } => {
                        let approval_outcome = approvals.remove(&operation_id);
                        let outcome_class = if outcome_class == OperationOutcome::Completed {
                            outcome_class
                        } else {
                            approval_outcome.unwrap_or(outcome_class)
                        };
                        let result_code = match outcome_class {
                            OperationOutcome::Completed => None,
                            OperationOutcome::Failed | OperationOutcome::Denied => {
                                Some("tool".to_owned())
                            }
                            OperationOutcome::TimedOut => Some("timeout".to_owned()),
                            OperationOutcome::Cancelled => Some("cancelled".to_owned()),
                        };
                        let mut outcome = Ok(());
                        for id in [operation_id, call_id] {
                            let result = OperationResult {
                                operation_id: id,
                                tool_name: tool_name.clone(),
                                outcome_class: outcome_class.clone(),
                                result_code: result_code.clone(),
                            };
                            if result.validate().is_ok()
                                && let Err(error) =
                                    store.observe_alarm_result(thread_id, &result, at_ms).await
                            {
                                outcome = Err(error);
                            }
                        }
                        outcome
                    }
                };
                if let Err(error) = outcome {
                    tracing::debug!(%error, "could not retain generic alarm activity");
                }
            }
        });
        Self { tx }
    }

    pub(super) fn work(&self, operation_id: &str, event: AlarmWorkEvent, at_ms: i64) {
        let _ = self.tx.send(Observation::Work {
            operation_id: operation_id.to_owned(),
            event,
            at_ms,
        });
    }

    pub(super) fn approval_terminal(&self, operation_id: &str, outcome_class: OperationOutcome) {
        let _ = self.tx.send(Observation::ApprovalTerminal {
            operation_id: operation_id.to_owned(),
            outcome_class,
        });
    }

    pub(super) fn tool_result(
        &self,
        operation_id: &str,
        call_id: &str,
        tool_name: &str,
        outcome_class: OperationOutcome,
        at_ms: i64,
    ) {
        let _ = self.tx.send(Observation::FinishedTool {
            operation_id: operation_id.to_owned(),
            call_id: call_id.to_owned(),
            tool_name: tool_name.to_owned(),
            outcome_class,
            at_ms,
        });
    }
}
