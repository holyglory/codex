//! Work attribution and native review routing for Coordinator calls.

use crate::session::session::Session;
use crate::session::turn_context::TurnContext;
use crate::tools::handlers::unified_exec::preparation::PreparedExecCommand;
use crate::unified_exec::UnifiedExecContext;
use codex_config::McpServerTransportConfig;
use codex_event_subscriptions::EventFilter;
use codex_mcp::McpServerSource;
use codex_mcp::PreparedMcpCall;
use codex_protocol::ThreadId;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

const WORK_CONTEXT_ENV: &str = "DEVCOORDINATOR_WORK_CONTEXT";
const ALARM_CONTEXT_ENV: &str = "CODEX_ALARM_CONTEXT";
const ALARM_ACTIVATION_ENV: &str = "CODEX_ALARM_ACTIVATION";
pub(crate) const WORK_CONTEXT_ENV_VARS: [&str; 3] =
    [WORK_CONTEXT_ENV, ALARM_CONTEXT_ENV, ALARM_ACTIVATION_ENV];
pub const COORDINATOR_ALARM_ACTIVATION_DIRECTORY: &str = "alarm-activations";

const REGISTRATION_TIMEOUT: Duration = Duration::from_millis(250);
const REVIEW_LEASE_MILLIS: i64 = 172_800_000;
const MAX_WORK_CONTEXT_BYTES: usize = 2048;

#[derive(Serialize)]
struct WorkContext {
    version: u8,
    native_project_id: String,
    thread_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    workstream_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    alarm: Option<ReviewCapability>,
}

#[derive(Serialize)]
struct ReviewCapability {
    alarm_namespace: &'static str,
    capability_revision: u8,
    lease_expires_at: i64,
}

/// A durable route for Coordinator events addressed to one native thread.
pub fn coordinator_review_route_filter(thread_id: ThreadId) -> EventFilter {
    EventFilter {
        source: "devcoordinator".into(),
        event_types: BTreeSet::from([
            "review.reminder".into(),
            "source.unavailable".into(),
            "source.cursor_stale".into(),
        ]),
        labels: BTreeMap::from([("owner_thread_id".into(), thread_id.to_string())]),
    }
}

pub(crate) fn strip_work_context_env(env: &mut HashMap<String, String>) {
    env.retain(|name, _| {
        !WORK_CONTEXT_ENV_VARS
            .iter()
            .any(|key| key.eq_ignore_ascii_case(name))
    });
}

pub(crate) async fn inject_shell_work_context(
    context: &UnifiedExecContext,
    prepared: &PreparedExecCommand,
    env: &mut HashMap<String, String>,
) {
    let session = context.session.as_ref();
    let turn = context.step_context.turn.as_ref();
    let Some(work) = declared_work_context(session, turn).await else {
        return;
    };
    let Ok(encoded) = serde_json::to_string(&work) else {
        return;
    };
    if encoded.len() > MAX_WORK_CONTEXT_BYTES {
        return;
    }
    env.insert(WORK_CONTEXT_ENV.into(), encoded);
    if prepared.turn_environment.environment().is_remote() {
        return;
    }

    let directory = turn
        .config
        .codex_home
        .join(COORDINATOR_ALARM_ACTIVATION_DIRECTORY);
    let marker = directory.join(session.thread_id().to_string());
    let writable_marker = prepared.cwd.to_abs_path().ok().and_then(|cwd| {
        let policy = prepared
            .turn_environment
            .permission_profile_with_workspace_roots()
            .file_system_sandbox_policy();
        policy
            .can_write_local_path_with_cwd(marker.as_path(), cwd.as_path())
            .then(|| marker.to_path_buf())
    });
    if let Ok(Some((capability, activation))) = tokio::time::timeout(
        REGISTRATION_TIMEOUT,
        prepare_review_route(session, turn, writable_marker),
    )
    .await
        && let Ok(encoded) = serde_json::to_string(&capability)
    {
        env.insert(ALARM_CONTEXT_ENV.into(), encoded);
        if let Some(activation) = activation {
            env.insert(ALARM_ACTIVATION_ENV.into(), activation);
        }
    }
}

pub(crate) async fn mcp_work_context(
    session: &Session,
    turn: &TurnContext,
    prepared_call: &PreparedMcpCall,
) -> Option<Value> {
    let server = prepared_call
        .config()
        .mcp_server_catalog
        .server(prepared_call.server_key())?;
    if !matches!(server.source(), McpServerSource::Config)
        || !server.config().is_local_environment()
        || !matches!(server.name(), "devcoordinator" | "devcoordinator2")
    {
        return None;
    }
    let McpServerTransportConfig::Stdio { command, .. } = &server.config().transport else {
        return None;
    };
    if !matches!(
        Path::new(command).file_name()?.to_str()?,
        "devcoordinator" | "devcoordinator2" | "devcoordinator.exe" | "devcoordinator2.exe"
    ) {
        return None;
    }
    let mut work = declared_work_context(session, turn).await?;
    work.alarm = tokio::time::timeout(
        REGISTRATION_TIMEOUT,
        prepare_review_route(session, turn, /*writable_marker*/ None),
    )
    .await
    .ok()
    .flatten()
    .map(|(capability, _)| capability);
    let encoded = serde_json::to_vec(&work).ok()?;
    (encoded.len() <= MAX_WORK_CONTEXT_BYTES)
        .then(|| serde_json::from_slice(&encoded).ok())
        .flatten()
}

async fn declared_work_context(session: &Session, turn: &TurnContext) -> Option<WorkContext> {
    let thread_id = session.thread_id().to_string();
    let home = turn.config.codex_home.clone();
    let binding_thread_id = thread_id.clone();
    let binding = tokio::time::timeout(
        REGISTRATION_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            codex_usage::read_current_work_binding(home.as_path(), &binding_thread_id)
        }),
    )
    .await
    .ok()?
    .ok()?
    .ok()??
    .update;

    Some(WorkContext {
        version: 1,
        native_project_id: binding.native_project_id?,
        thread_id,
        turn_id: Some(turn.sub_id.clone()),
        workstream_id: binding.workstream_id,
        outcome_id: binding.outcome_id,
        alarm: None,
    })
}

async fn prepare_review_route(
    session: &Session,
    turn: &TurnContext,
    writable_marker: Option<PathBuf>,
) -> Option<(ReviewCapability, Option<String>)> {
    if turn.config.ephemeral {
        return None;
    }
    let state = session.state_db()?;
    let store = state.event_subscriptions();
    if !store.await_alarm_delivery().await {
        return None;
    }
    let thread_id = session.thread_id();
    let filter = coordinator_review_route_filter(thread_id);
    let now = chrono::Utc::now().timestamp_millis();
    let mut activation = None;
    if !store.event_route_exists(thread_id, &filter).await.ok()? {
        if let Some(path) = writable_marker
            && let (Some(directory), Some(path)) = (path.parent(), path.to_str())
            && tokio::fs::create_dir_all(directory).await.is_ok()
        {
            // The Coordinator CLI waits for the bridge to install the route and remove
            // the marker before it advertises the capability.
            activation = Some(path.to_owned());
        } else {
            // A restricted shell may be unable to write the marker. Install the same
            // per-thread route here without changing the tool's filesystem permissions.
            store
                .ensure_event_route(thread_id, filter, now)
                .await
                .ok()?;
        }
    }
    store.alarm_delivery_available().then_some((
        ReviewCapability {
            alarm_namespace: "codex.review.v1",
            capability_revision: 1,
            lease_expires_at: now.saturating_add(REVIEW_LEASE_MILLIS),
        },
        activation,
    ))
}
