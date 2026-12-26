//! Content-free observations of work that the runtime actually started.

mod activity;
mod activity_taxonomy;
mod alarms;
mod approval;
mod entities;
mod lifecycle;
mod model;
mod model_transport;
mod sink;
pub(crate) mod work_binding;

use crate::client::ModelClient;
use crate::config::Config;
use crate::context::UsageWorkBoundaryPrompt;
use crate::session::session::Session;
use crate::session::turn_context::TurnContext;
use crate::tools::context::ToolEnvironments;
use crate::tools::context::ToolInvocation;
use codex_event_subscriptions::AlarmWorkEvent;
use codex_event_subscriptions::OperationOutcome;
use codex_extension_api::ExtensionData;
use codex_extension_api::ExtensionRegistry;
use codex_protocol::ThreadId;
use codex_protocol::models::ResponseItem;
use codex_usage::UsageOutcome;
use codex_usage::UsageRecord;
use codex_utils_absolute_path::AbsolutePathBuf;
use sink::CaptureSink;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Instant;

pub(crate) use activity::ActivityAction;
pub(crate) use activity::apply_activity;
pub(crate) use activity_taxonomy::Activity;
pub(crate) use activity_taxonomy::Phase;
pub(crate) use activity_taxonomy::Relation;
pub(crate) use approval::ApprovalObservation;
pub(crate) use entities::annotate_record;
pub(crate) use model_transport::retry_wait;
pub(crate) use sink::Persistence;
pub(crate) use work_binding::UsageWorkBoundaryState;
pub(crate) use work_binding::UsageWorkBoundaryStatus;

struct ThreadLineage {
    thread_id: String,
    parent_thread_id: Option<String>,
}

struct ThreadCapture {
    context: Arc<CaptureContext>,
    operation: Mutex<Option<Operation>>,
}

struct TurnCapture {
    context: Arc<CaptureContext>,
    operation: Arc<Mutex<Option<Operation>>>,
    failed: Arc<AtomicBool>,
}

pub(crate) struct CapturedModelClient(pub(crate) ModelClient);

pub(crate) struct UsageCaptureRuntime(Arc<CaptureSink>);

/// Returns the one-shot model guidance for a turn whose boundary has no binding.
///
/// The sink tracker records that the request was emitted, so retries and context rebuilds for the
/// same boundary do not append another fragment. Bound, cleared, unknown, and inherited states
/// therefore remain quiet after their first resolution.
pub(crate) async fn missing_work_boundary_prompt(
    session: &Session,
    turn_context: &TurnContext,
) -> Option<UsageWorkBoundaryPrompt> {
    // Child, fork, and prediction turns inherit the root boundary decision. Prompting
    // each derived thread would add a cache-changing reminder without creating a new job.
    if turn_context.parent_thread_id.is_some() || turn_context.config.ephemeral {
        return None;
    }
    let turn = turn_context.extension_data.get::<TurnCapture>()?;
    let boundary_id = turn_context.root_turn_id();
    let status = turn
        .context
        .sink
        .boundary_status(turn.context.thread_id.clone(), boundary_id, None)
        .await
        .ok()?;
    let request = status.request?;
    // The tracker is process-local. A resumed unbound thread can already carry
    // the reminder for its initial binding generation in the stored history.
    if status.transition.is_none()
        && session.clone_history().await.raw_items().any(|item| {
            matches!(
                item,
                ResponseItem::Message {
                    role,
                    internal_chat_message_metadata_passthrough: Some(metadata),
                    ..
                } if role == "user" && metadata.content_item_kinds.as_ref().is_some_and(|kinds| {
                    kinds.iter().any(|kind| kind.0 == UsageWorkBoundaryPrompt::KIND)
                })
            )
        })
    {
        return None;
    }
    Some(UsageWorkBoundaryPrompt::new(request.boundary_id))
}

/// The opaque repository ID and checkout key captured together at dispatch.
pub(crate) type UsageCheckout = (Option<String>, Option<String>);

struct CaptureContext {
    sink: Arc<CaptureSink>,
    thread_id: String,
    parent_thread_id: Option<String>,
    turn_id: Option<String>,
    account_id: Option<String>,
    cwd: Option<AbsolutePathBuf>,
    turn_checkout: UsageCheckout,
    activity: Arc<activity::ActivityState>,
    tool_operations: Arc<Mutex<HashMap<String, ToolOperation>>>,
    alarms: Option<Arc<alarms::AlarmObservations>>,
}

#[derive(Clone)]
struct ToolOperation {
    id: String,
    repository_id: Option<String>,
    worktree_key: Option<String>,
}

impl CaptureContext {
    fn tool_operation(&self, call_id: &str) -> Option<ToolOperation> {
        self.tool_operations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(call_id)
            .cloned()
    }

    fn fact(&self, id: String, event: &str) -> UsageRecord {
        let mut record = UsageRecord::new_millis(
            id,
            now_ms(),
            /*input_tokens*/ 0,
            /*output_tokens*/ 0,
        )
        .with_thread(self.thread_id.clone());
        record.process_id = Some(entities::process_id());
        record.agent_id = Some(self.thread_id.clone());
        record.taxonomy_version = Some(codex_usage::USAGE_TAXONOMY_VERSION);
        record.parent_thread_id = self.parent_thread_id.clone();
        record.turn_id = self.turn_id.clone();
        record.account_id = self.account_id.clone();
        (record.repository_id, record.worktree_key) = self.turn_checkout.clone();
        record.event = Some(event.to_string());
        record.classification = Some("runtime_observed".to_string());
        record.coverage = Some("recorded".to_string());
        record
    }
}

impl UsageCaptureRuntime {
    pub(crate) fn new(codex_home: &Path) -> Self {
        let sink = CaptureSink::new(codex_home);
        entities::register(&sink);
        Self(sink)
    }

    pub(crate) fn instrument_extensions(
        &self,
        extensions: Arc<ExtensionRegistry<Config>>,
    ) -> Arc<ExtensionRegistry<Config>> {
        let mut builder = extensions.to_builder();
        let contributor = Arc::new(lifecycle::CaptureLifecycle(Arc::clone(&self.0)));
        builder.thread_lifecycle_contributor(contributor.clone());
        builder.turn_lifecycle_contributor(contributor);
        Arc::new(builder.build())
    }

    pub(crate) async fn usage_work_boundary(
        &self,
        thread_id: String,
        boundary_id: String,
        state: Option<UsageWorkBoundaryState>,
    ) -> Result<UsageWorkBoundaryStatus, String> {
        self.0.boundary_status(thread_id, boundary_id, state).await
    }

    pub(crate) async fn inherit_work(
        &self,
        parent_thread_id: String,
        child_thread_id: String,
    ) -> Result<Option<work_binding::UsageWorkReceipt>, String> {
        self.0.inherit_work(parent_thread_id, child_thread_id).await
    }
}

pub(crate) fn seed_thread(
    store: &ExtensionData,
    thread_id: ThreadId,
    parent_thread_id: Option<ThreadId>,
) {
    store.insert(ThreadLineage {
        thread_id: thread_id.to_string(),
        parent_thread_id: parent_thread_id.map(|id| id.to_string()),
    });
}

impl TurnContext {
    /// Keep a terminal's launch identity across turns and checkout replacement.
    pub(crate) fn usage_tool_checkout(&self, call_id: &str) -> UsageCheckout {
        self.extension_data
            .get::<TurnCapture>()
            .and_then(|capture| capture.context.tool_operation(call_id))
            .map(|operation| (operation.repository_id, operation.worktree_key))
            .unwrap_or_default()
    }

    pub(crate) fn install_usage_capture(&self, session: &Session) {
        let Some(thread) = session
            .services
            .thread_extension_data
            .get::<ThreadCapture>()
        else {
            return;
        };
        let cwd = self.initial_environments.local_environment_cwd();
        let context = Arc::new(CaptureContext {
            sink: Arc::clone(&thread.context.sink),
            thread_id: thread.context.thread_id.clone(),
            parent_thread_id: thread.context.parent_thread_id.clone(),
            turn_id: Some(bounded_label(&self.sub_id)),
            account_id: self.local_profile_id(),
            turn_checkout: cwd
                .as_ref()
                .map(|cwd| crate::usage_identity::checkout_identity(cwd.as_path()))
                .unwrap_or_default(),
            cwd,
            activity: Arc::clone(&thread.context.activity),
            tool_operations: Arc::default(),
            alarms: session
                .state_db()
                .filter(|state| {
                    session.live_thread().is_some()
                        && state.event_subscriptions().service().is_running()
                        && self
                            .config
                            .features
                            .enabled(codex_features::Feature::LocalAccountAndUsageTools)
                })
                .map(|state| {
                    session.services.thread_extension_data.get_or_init(|| {
                        alarms::AlarmObservations::spawn(
                            state.event_subscriptions().clone(),
                            session.thread_id,
                        )
                    })
                }),
        });
        entities::repository_seen(&context);
        if let Ok(mut client) = self.model_client(session) {
            client
                .request_contributors
                .push(Arc::new(model::CaptureRequests(
                    Arc::clone(&context),
                    self.extension_data
                        .get_or_init(model::ResponseOperations::default),
                )));
            self.extension_data.insert(CapturedModelClient(client));
        }
        self.extension_data.insert(TurnCapture {
            context,
            operation: Arc::default(),
            failed: Arc::default(),
        });
    }

    pub(crate) fn retarget_usage_capture(&self, session: &Session) {
        self.extension_data.remove::<CapturedModelClient>();
        let Some(previous) = self.extension_data.get::<TurnCapture>() else {
            return;
        };
        let context = Arc::new(CaptureContext {
            sink: Arc::clone(&previous.context.sink),
            thread_id: previous.context.thread_id.clone(),
            parent_thread_id: previous.context.parent_thread_id.clone(),
            turn_id: previous.context.turn_id.clone(),
            account_id: self.local_profile_id(),
            cwd: previous.context.cwd.clone(),
            turn_checkout: previous.context.turn_checkout.clone(),
            activity: Arc::clone(&previous.context.activity),
            tool_operations: Arc::clone(&previous.context.tool_operations),
            alarms: previous.context.alarms.clone(),
        });
        if let Ok(mut client) = self.model_client(session) {
            client
                .request_contributors
                .push(Arc::new(model::CaptureRequests(
                    Arc::clone(&context),
                    self.extension_data
                        .get_or_init(model::ResponseOperations::default),
                )));
            self.extension_data.insert(CapturedModelClient(client));
        }
        self.extension_data.insert(TurnCapture {
            context,
            operation: Arc::clone(&previous.operation),
            failed: Arc::clone(&previous.failed),
        });
    }
}

pub(crate) struct Operation {
    context: Arc<CaptureContext>,
    record: UsageRecord,
    terminal_event: &'static str,
    start: Instant,
    response_id: Mutex<Option<String>>,
    finished: AtomicBool,
    drop_outcome: UsageOutcome,
    call_id: Option<String>,
    awaiting_tool_target: bool,
    counts_as_alarm_work: bool,
}

impl Operation {
    fn start(
        context: Arc<CaptureContext>,
        started_event: &'static str,
        terminal_event: &'static str,
    ) -> Self {
        let cwd = context.cwd.clone();
        Self::start_at(context, started_event, terminal_event, cwd)
    }

    fn start_at(
        context: Arc<CaptureContext>,
        started_event: &'static str,
        terminal_event: &'static str,
        cwd: Option<AbsolutePathBuf>,
    ) -> Self {
        let id = uuid::Uuid::new_v4().to_string();
        let mut record = context
            .fact(format!("{id}:started"), started_event)
            .with_operation(id);
        // Take one identity at dispatch. Completion, approvals and provider
        // observations keep it even if the checkout is replaced mid-request.
        (record.repository_id, record.worktree_key) = cwd
            .map(|cwd| crate::usage_identity::checkout_identity(cwd.as_path()))
            .unwrap_or_default();
        record.coverage = Some("capture_started".to_string());
        record.started_at = Some(record.observed_at);
        record.started_at_ms = record.observed_at_ms;
        Self {
            context,
            record,
            terminal_event,
            start: Instant::now(),
            response_id: Mutex::new(/*t*/ None),
            finished: AtomicBool::new(false),
            drop_outcome: UsageOutcome::Cancelled,
            call_id: None,
            awaiting_tool_target: false,
            counts_as_alarm_work: started_event == "model_request_started",
        }
    }

    fn publish_started(&self) {
        if self.counts_as_alarm_work
            && let Some(sink) = &self.context.alarms
            && let (Some(operation), Ok(thread_id), Some(at_ms)) = (
                self.record.operation_id.as_deref(),
                ThreadId::from_string(&self.context.thread_id),
                self.record.started_at_ms,
            )
        {
            sink.work(
                operation,
                AlarmWorkEvent::Start {
                    thread_id,
                    eligible: true,
                },
                at_ms,
            );
        }
        entities::repository_attribution(&self.context, &self.record);
        self.context.sink.submit(self.record.clone());
    }

    pub(crate) fn tool(invocation: &ToolInvocation) -> Option<Self> {
        let turn = invocation
            .step_context
            .turn
            .extension_data
            .get::<TurnCapture>()?;
        let mut operation = Self::start_at(
            Arc::clone(&turn.context),
            "tool_started",
            "tool_finished",
            /*cwd*/ None,
        );
        operation.record.model = Some(bounded_label(
            &invocation.step_context.settings.model_info.slug,
        ));
        let name = if invocation.tool_name.is_default_namespace() {
            invocation.tool_name.name.clone()
        } else {
            format!(
                "{}::{}",
                invocation
                    .tool_name
                    .namespace
                    .as_deref()
                    .unwrap_or_default(),
                invocation.tool_name.name
            )
        };
        operation.record.tool = Some(bounded_label(&name));
        operation.counts_as_alarm_work = !matches!(
            invocation.tool_name.name.as_str(),
            "sleep"
                | "wait"
                | "wait_for_environment"
                | "wait_agent"
                | "request_user_input"
                | "request_user_input_async"
                | "send_message_to_user_async"
                | "execute"
        );
        operation.awaiting_tool_target = true;
        if invocation.call_id.len() <= 160 {
            operation.call_id = Some(invocation.call_id.to_string());
        }
        turn.context.activity.annotate(&mut operation.record);
        Some(operation)
    }

    pub(crate) fn bind_tool_target(&mut self, invocation: &ToolInvocation) {
        (self.record.repository_id, self.record.worktree_key) =
            tool_checkout(invocation).unwrap_or_default();
        if let Some(call_id) = &self.call_id {
            let mut operations = self
                .context
                .tool_operations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if operations.len() < 256
                && let Some(id) = self.record.operation_id.as_ref()
            {
                operations.insert(
                    call_id.clone(),
                    ToolOperation {
                        id: id.clone(),
                        repository_id: self.record.repository_id.clone(),
                        worktree_key: self.record.worktree_key.clone(),
                    },
                );
            } else {
                self.call_id = None;
            }
        }
        self.awaiting_tool_target = false;
        self.publish_started();
    }

    pub(crate) fn finish(&self, outcome: UsageOutcome) {
        self.finish_with_alarm_outcome(outcome, /*alarm_outcome*/ None);
    }

    pub(crate) fn finish_tool_dispatch(&self, status: &codex_rollout_trace::ExecutionStatus) {
        use codex_rollout_trace::ExecutionStatus;
        let alarm_outcome = match status {
            ExecutionStatus::Running | ExecutionStatus::Completed => OperationOutcome::Completed,
            ExecutionStatus::Failed => OperationOutcome::Failed,
            ExecutionStatus::Cancelled | ExecutionStatus::Aborted => OperationOutcome::Cancelled,
        };
        // Tool dispatch can have a terminal result even when the underlying tool failed.
        self.finish_with_alarm_outcome(UsageOutcome::Completed, Some(alarm_outcome));
    }

    fn finish_with_alarm_outcome(
        &self,
        outcome: UsageOutcome,
        alarm_outcome: Option<OperationOutcome>,
    ) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        if self.awaiting_tool_target {
            // Failed or cancelled before selecting a target. Preserve the dispatch
            // timestamps and both events without borrowing the turn's checkout.
            self.publish_started();
        } else if let Some(call_id) = &self.call_id {
            self.context
                .tool_operations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(call_id);
        }
        let mut record = self.record.clone();
        if let Some(id) = &record.operation_id {
            record.id = format!("{id}:finished");
        }
        let observed_at_ms = now_ms();
        if let Some(sink) = &self.context.alarms
            && let Some(operation_id) = record.operation_id.as_deref()
        {
            if self.counts_as_alarm_work {
                sink.work(operation_id, AlarmWorkEvent::Finish, observed_at_ms);
            }
            if let (Some(call_id), Some(tool_name)) = (&self.call_id, &record.tool) {
                let alarm_outcome = alarm_outcome.unwrap_or(match outcome {
                    UsageOutcome::Completed => OperationOutcome::Completed,
                    UsageOutcome::Failed | UsageOutcome::Incomplete => OperationOutcome::Failed,
                    UsageOutcome::Blocked => OperationOutcome::Denied,
                    UsageOutcome::Cancelled => OperationOutcome::Cancelled,
                });
                sink.tool_result(
                    operation_id,
                    call_id,
                    tool_name,
                    alarm_outcome,
                    observed_at_ms,
                );
            }
        }
        record.observed_at = observed_at_ms.div_euclid(1_000);
        record.observed_at_ms = Some(observed_at_ms);
        record.ended_at = Some(record.observed_at);
        record.ended_at_ms = Some(observed_at_ms);
        record.event = Some(self.terminal_event.to_string());
        record.response_id = self
            .response_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        record.outcome = Some(outcome);
        record.duration_ms =
            Some(u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX));
        record.coverage = Some("recorded".to_string());
        self.context.sink.submit(record);
    }
}

impl Drop for Operation {
    fn drop(&mut self) {
        self.finish(self.drop_outcome);
    }
}

fn tool_checkout(invocation: &ToolInvocation) -> Option<UsageCheckout> {
    let cwd = if invocation.tool_name.is_default_namespace()
        && invocation.tool_name.name == "exec_command"
    {
        crate::tools::handlers::unified_exec::local_command_cwd(invocation).ok()??
    } else {
        let target = match &invocation.environments {
            ToolEnvironments::Terminal(terminal) => return Some(terminal.usage_checkout.clone()),
            ToolEnvironments::All => None,
            ToolEnvironments::Arguments(_) | ToolEnvironments::Mcp { .. } => {
                Some(invocation.environments.single_id()?)
            }
        };
        let environment = invocation
            .step_context
            .environments
            .resolve_env(target)
            .ok()?;
        if environment.environment().is_remote() {
            return None;
        }
        environment.cwd().clone()
    };
    Some(crate::usage_identity::checkout_identity(
        cwd.to_abs_path().ok()?.as_path(),
    ))
}

fn now_ms() -> i64 {
    i64::try_from(codex_analytics::now_unix_millis()).unwrap_or(i64::MAX)
}

fn bounded_label(value: &str) -> String {
    if value.len() <= 160 && !value.chars().any(char::is_control) {
        value.to_string()
    } else {
        "unavailable".to_string()
    }
}
