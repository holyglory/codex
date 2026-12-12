//! Read-only MCP access to the thread history of the local Codex app server.

use crate::dynamic_tools::HistoryTool;
use crate::dynamic_tools::{self};
use codex_app_server_client::AppServerEvent;
use codex_app_server_client::AppServerRequestHandle;
use codex_app_server_client::RemoteAppServerClient;
use codex_app_server_client::RemoteAppServerConnectArgs;
use codex_app_server_client::RemoteAppServerEndpoint;
use codex_app_server_client::app_server_control_socket_path;
use codex_app_server_client::verified_local_daemon_socket;
use codex_app_server_protocol::Account;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::DynamicToolNamespaceTool;
use codex_app_server_protocol::DynamicToolSpec;
use codex_app_server_protocol::GetAccountParams;
use codex_app_server_protocol::GetAccountResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ServerNotification;
use codex_app_server_protocol::ThreadReadParams;
use codex_app_server_protocol::ThreadReadResponse;
use codex_protocol::ThreadId;
use codex_thread_store::LocalHistoryAccount;
use codex_utils_absolute_path::AbsolutePathBuf;
use rmcp::ErrorData as McpError;
use rmcp::ServerHandler;
use rmcp::ServiceExt;
use rmcp::model::CallToolRequestParams;
use rmcp::model::CallToolResponse;
use rmcp::model::CallToolResult;
use rmcp::model::ContentBlock;
use rmcp::model::ListToolsResult;
use rmcp::model::PaginatedRequestParams;
use rmcp::model::ServerCapabilities;
use rmcp::model::ServerConfig;
use rmcp::model::Tool;
use rmcp::model::ToolAnnotations;
use rmcp::service::RequestContext;
use rmcp::service::RoleServer;
use serde_json::Value;
use serde_json::json;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const CLIENT: &str = "codex-local-thread-tools";
const OFFLINE: &str = "The local Codex app server is unavailable on this computer. Reconnect Codex Desktop to the host or start its local app server, then retry.";
const OUTSIDE_SCOPE: &str = "Thread not found or unavailable to the current account.";

/// Serve the operator's selected local Codex home over standard input and output.
/// Each call reconnects to the owner's verified socket, including after a daemon restart.
pub async fn run(codex_home: AbsolutePathBuf, allow_other_accounts: bool) -> std::io::Result<()> {
    let server = ThreadReader {
        codex_home,
        allow_other_accounts,
    };
    server
        .serve(rmcp::transport::stdio())
        .await
        .map_err(std::io::Error::other)?
        .waiting()
        .await
        .map_err(std::io::Error::other)?;
    Ok(())
}

#[derive(Clone)]
struct ThreadReader {
    codex_home: AbsolutePathBuf,
    allow_other_accounts: bool,
}

impl ServerHandler for ThreadReader {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            rmcp::model::Implementation::new(CLIENT, env!("CARGO_PKG_VERSION")),
        )
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let mut tools = Vec::new();
        for spec in dynamic_tools::tool_specs() {
            let DynamicToolSpec::Namespace(namespace) = spec else {
                continue;
            };
            for function in namespace.tools {
                let DynamicToolNamespaceTool::Function(mut function) = function;
                let Ok(tool) = HistoryTool::from_str(&function.name) else {
                    continue;
                };
                let properties = &mut function.input_schema["properties"];
                properties["includeOtherAccounts"] = json!({
                    "type": "boolean",
                    "description": "Set only when the user asks to access another local account. Requires the --allow-other-accounts launch option."
                });
                if matches!(
                    tool,
                    HistoryTool::ListThreads | HistoryTool::ListArchivedThreads
                ) {
                    properties["cursor"] = json!({"type":"string"});
                    properties["searchTerm"] =
                        json!({"type":"string", "description":"Filter by thread title."});
                }
                let schema = serde_json::from_value(function.input_schema)
                    .map_err(|err| McpError::internal_error(err.to_string(), None))?;
                tools.push(
                    Tool::new(function.name, function.description, Arc::new(schema))
                        .with_annotations(ToolAnnotations::new().read_only(true)),
                );
            }
        }
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let tool = HistoryTool::from_str(&request.name)
            .map_err(|_| McpError::invalid_params("Unknown local thread tool", None))?;
        let mut arguments = request.arguments.unwrap_or_default();
        let cross_account = match arguments.remove("includeOtherAccounts") {
            None | Some(Value::Bool(false)) => false,
            Some(Value::Bool(true)) if self.allow_other_accounts => true,
            Some(Value::Bool(true)) => return Ok(CallToolResult::error(vec![ContentBlock::text(
                "Cross-account access requires --allow-other-accounts when starting the bridge.",
            )])
            .into()),
            Some(_) => {
                return Err(McpError::invalid_params(
                    "includeOtherAccounts must be a boolean",
                    None,
                ));
            }
        };
        if matches!(
            tool,
            HistoryTool::ListThreads | HistoryTool::ListArchivedThreads
        ) {
            arguments.insert(
                "includeOtherAccounts".to_owned(),
                Value::Bool(cross_account),
            );
        }
        let arguments = Value::Object(arguments);
        let ids = target_ids(tool, &arguments)?;
        let source_id = context.meta.0.0.get("threadId").and_then(Value::as_str);
        let call = self.inspect(tool, arguments, &ids, source_id, cross_account);
        let result = tokio::select! {
            _ = context.ct.cancelled() => Err("Local thread request cancelled.".to_owned()),
            result = tokio::time::timeout(Duration::from_secs(/*secs*/ 160), call) => result.unwrap_or_else(|_| Err("The local thread request timed out.".to_owned())),
        };
        Ok(match result {
            Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]),
            Err(error) => CallToolResult::error(vec![ContentBlock::text(
                dynamic_tools::bounded_error(&error),
            )]),
        }
        .into())
    }
}

fn target_ids(tool: HistoryTool, arguments: &Value) -> Result<Vec<ThreadId>, McpError> {
    let address = |v: &Value| {
        v["threadId"]
            .as_str()
            .and_then(|id| ThreadId::from_string(id).ok())
            .ok_or_else(|| McpError::invalid_params("A valid Codex threadId is required", None))
    };
    match tool {
        HistoryTool::ListThreads | HistoryTool::ListArchivedThreads => Ok(Vec::new()),
        HistoryTool::ReadThread => Ok(vec![address(arguments)?]),
        HistoryTool::WaitThreads => {
            let targets = arguments["targets"]
                .as_array()
                .filter(|v| (1..=dynamic_tools::MAX_WAIT_TARGETS).contains(&v.len()))
                .ok_or_else(|| {
                    McpError::invalid_params("wait_threads requires one to eight targets", None)
                })?;
            targets.iter().map(address).collect()
        }
    }
}

impl ThreadReader {
    async fn inspect(
        &self,
        tool: HistoryTool,
        args: Value,
        ids: &[ThreadId],
        source_id: Option<&str>,
        cross_account: bool,
    ) -> Result<String, String> {
        let advertised = app_server_control_socket_path(&self.codex_home).map_err(|_| OFFLINE)?;
        let socket_path = verified_local_daemon_socket(advertised.as_path())
            .map_err(|_| OFFLINE)?
            .ok_or(OFFLINE)?;
        #[cfg(windows)]
        let (socket_path, _directory) = {
            let (path, directory) = codex_uds::validate_private_socket_path(socket_path.as_path())
                .map_err(|_| OFFLINE)?;
            (
                AbsolutePathBuf::from_absolute_path_checked(path).map_err(|_| OFFLINE)?,
                directory,
            )
        };
        let connect = RemoteAppServerConnectArgs {
            required_human_approval: false,
            endpoint: RemoteAppServerEndpoint::UnixSocket { socket_path },
            client_name: CLIENT.to_owned(),
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            experimental_api: true,
            mcp_server_openai_form_elicitation: false,
            opt_out_notification_methods: Vec::new(),
            channel_capacity: 32,
        };
        #[cfg(windows)]
        let connected = RemoteAppServerClient::connect_local_daemon(connect);
        #[cfg(not(windows))]
        let connected = RemoteAppServerClient::connect(connect);
        let mut client = connected.await.map_err(|_| OFFLINE)?;
        let handle = AppServerRequestHandle::Remote(client.request_handle());
        let (updates, receiver) = broadcast::channel(/*capacity*/ 32);
        let result = {
            let operation = async {
                let scope = if cross_account {
                    None
                } else {
                    account_scope(&handle).await?
                };
                if let Some(identity) = &scope {
                    for &id in ids {
                        let info: ThreadReadResponse = handle
                            .request_typed(ClientRequest::ThreadRead {
                                request_id: RequestId::String(Uuid::new_v4().to_string()),
                                params: ThreadReadParams {
                                    thread_id: id.to_string(),
                                    include_turns: false,
                                },
                            })
                            .await
                            .map_err(|_| OUTSIDE_SCOPE)?;
                        let mut original_paths = None;
                        if !identity
                            .includes(
                                self.codex_home.as_path(),
                                id,
                                info.thread.path.as_deref(),
                                &[id],
                                &mut original_paths,
                            )
                            .await
                        {
                            return Err(OUTSIDE_SCOPE.to_owned());
                        }
                    }
                }
                let output =
                    dynamic_tools::inspect(handle.clone(), source_id, tool, args, receiver).await?;
                // A long wait must not return one login's history after an account switch.
                if !cross_account && account_scope(&handle).await? != scope {
                    return Err("The signed-in account changed during this request. Retry with the current account.".to_owned());
                }
                Ok(output)
            };
            tokio::pin!(operation);
            loop {
                tokio::select! {
                    biased;
                    result = &mut operation => break result,
                    event = client.next_event() => match event {
                        None | Some(AppServerEvent::Disconnected { .. }) => break Err(OFFLINE.to_owned()),
                        Some(AppServerEvent::ServerNotification(notification)) => {
                            if let ServerNotification::ThreadStatusChanged(status) = *notification { let _ = updates.send(status); }
                        }
                        Some(_) => {}
                    }
                }
            }
        };
        let _ = client.shutdown().await;
        result
    }
}

async fn account_scope(
    handle: &AppServerRequestHandle,
) -> Result<Option<LocalHistoryAccount>, String> {
    let account: GetAccountResponse = handle
        .request_typed(ClientRequest::GetAccount {
            request_id: RequestId::String(Uuid::new_v4().to_string()),
            params: GetAccountParams {
                refresh_token: false,
            },
        })
        .await
        .map_err(|_| {
            "Could not verify the current account on the local Codex app server.".to_owned()
        })?;
    // Match the server's own currentAccountOnly semantics, including API-key history.
    if matches!(account.account, Some(Account::ApiKey {})) {
        return Ok(None);
    }
    Ok(Some(LocalHistoryAccount {
        user_id: account.user_id,
        account_id: account.workspace_routing.map(|r| r.chatgpt_account_id),
    }))
}
