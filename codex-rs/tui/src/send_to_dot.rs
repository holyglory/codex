use codex_app_server_client::AppServerRequestHandle;
use codex_app_server_client::TypedRequestError;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::ListMcpServerStatusParams;
use codex_app_server_protocol::ListMcpServerStatusResponse;
use codex_app_server_protocol::McpServerConnectionStatus;
use codex_app_server_protocol::McpServerStatusDetail;
use codex_app_server_protocol::McpServerToolCallParams;
use codex_app_server_protocol::McpServerToolCallResponse;
use codex_app_server_protocol::RequestId;
use codex_protocol::ThreadId;
use serde::Serialize;
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

pub(crate) const SEND_TO_DOT_USAGE: &str =
    "Usage: /send-to-dot [--source-host <desktop-host-id>] <dot-thread-id> [instruction]";
const DESKTOP: &str = "codex_app";
const SEND: &str = "send_message_to_thread";
const UNAVAILABLE: &str = "The Desktop messaging bridge is unavailable for this chat. Reconnect Codex Desktop to the source computer and open this chat there, then retry.";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SendToDotArgs {
    target_thread_id: String,
    source_host_id: Option<String>,
    instruction: String,
}

pub(crate) fn parse_send_to_dot_args(args: &str) -> Result<SendToDotArgs, &'static str> {
    fn token(input: &str) -> (&str, &str) {
        let trimmed = input.trim();
        trimmed
            .split_once(char::is_whitespace)
            .unwrap_or((trimmed, ""))
    }

    let (first, rest) = token(args);
    let (source_host_id, target, instruction) = if first == "--source-host" {
        let (host, rest) = token(rest);
        if host.is_empty()
            || host.starts_with("--")
            || host.len() > 256
            || host.chars().any(char::is_control)
        {
            return Err(SEND_TO_DOT_USAGE);
        }
        let (target, instruction) = token(rest);
        (Some(host.to_owned()), target, instruction)
    } else {
        (None, first, rest)
    };
    if target.is_empty() || target.starts_with("--") || target.chars().any(char::is_control) {
        return Err(SEND_TO_DOT_USAGE);
    }
    let instruction = instruction.trim();
    Ok(SendToDotArgs {
        target_thread_id: target.to_owned(),
        source_host_id,
        instruction: if instruction.is_empty() {
            "Continue this task.".to_owned()
        } else {
            instruction.to_owned()
        },
    })
}

/// Desktop's host ID identifies where the recipient should read the source.
/// The messaging tool's own hostId argument would address the destination.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SourceThread<'a> {
    thread_id: ThreadId,
    #[serde(skip_serializing_if = "Option::is_none")]
    host_id: Option<&'a str>,
}

pub(crate) async fn send_to_dot(
    handle: &AppServerRequestHandle,
    source_thread_id: ThreadId,
    args: SendToDotArgs,
) -> Result<(), String> {
    if ThreadId::from_string(&args.target_thread_id).ok() == Some(source_thread_id) {
        return Err("Choose the destination Dot conversation ID. The supplied ID belongs to this source chat.".to_owned());
    }
    let source = json!(SourceThread {
        thread_id: source_thread_id,
        host_id: args.source_host_id.as_deref(),
    });
    let unavailable = || format!("{UNAVAILABLE}\nLocal thread reference: {source}");
    let status: ListMcpServerStatusResponse = tokio::time::timeout(
        Duration::from_secs(/*secs*/ 30),
        handle.request_typed(ClientRequest::McpServerStatusList {
            request_id: RequestId::String(Uuid::new_v4().to_string()),
            params: ListMcpServerStatusParams {
                connector_id: None,
                environment_id: None,
                thread_id: Some(source_thread_id.to_string()),
                server_name: Some(DESKTOP.to_owned()),
                detail: Some(McpServerStatusDetail::ToolsAndAuthOnly),
                cursor: None,
                limit: None,
            },
        }),
    )
    .await
    .map_err(|_| unavailable())?
    .map_err(|err| match err {
        TypedRequestError::Server { source, .. } => format!(
            "The app server could not check this thread's Desktop connection (RPC {}).",
            source.code
        ),
        TypedRequestError::Transport { .. } => unavailable(),
        TypedRequestError::Deserialize { .. } => {
            "The Desktop connection returned an unreadable tool catalog.".to_owned()
        }
    })?;
    if !status.data.iter().any(|server| {
        server.name == DESKTOP
            && matches!(
                server.runtime_status,
                None | Some(
                    McpServerConnectionStatus::NotStarted
                        | McpServerConnectionStatus::Starting
                        | McpServerConnectionStatus::Connected
                )
            )
            && server.tools.contains_key(SEND)
    }) {
        return Err(unavailable());
    }

    let lookup = if args.source_host_id.is_some() {
        "Use Desktop's read_thread on the specified Codex host."
    } else {
        "Use Desktop's read_thread. If you need the owning host, locate this exact thread ID in Desktop's Codex thread history."
    };
    let prompt = format!(
        "Local Codex thread\n{source}\n{lookup} With codex_local_threads on the owning computer, pass this threadId to read_thread. If the operator has enabled cross-account access there, you may use includeOtherAccounts for this selected thread. If the host is offline, report that.\n\n{}",
        args.instruction
    );
    // Send once. A transport failure after dispatch leaves delivery uncertain.
    let unconfirmed =
        "Desktop did not confirm delivery. Check the Dot conversation before retrying.";
    let response: McpServerToolCallResponse = tokio::time::timeout(
        Duration::from_secs(/*secs*/ 60),
        handle.request_typed(ClientRequest::McpServerToolCall {
            request_id: RequestId::String(Uuid::new_v4().to_string()),
            params: McpServerToolCallParams {
                environment_id: None,
                thread_id: source_thread_id.to_string(),
                server: DESKTOP.to_owned(),
                tool: SEND.to_owned(),
                arguments: Some(json!({"threadId": args.target_thread_id, "prompt": prompt})),
                meta: None,
            },
        }),
    )
    .await
    .map_err(|_| unconfirmed.to_owned())?
    .map_err(|_| unconfirmed.to_owned())?;
    if response.is_error == Some(true) {
        return Err("Desktop could not deliver the reference. Check the destination Dot thread ID and its connection.".to_owned());
    }
    Ok(())
}

#[cfg(test)]
#[path = "send_to_dot_tests.rs"]
mod tests;
