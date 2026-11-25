//! Exercises the CLI-to-Dot handoff across two ChatGPT account profiles.

use anyhow::Result;
use app_test_support::ChatGptAuthFixture;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::create_fake_paginated_rollout;
use app_test_support::rollout_path;
use app_test_support::write_chatgpt_auth;
use axum::Router;
use axum::body::Bytes;
use axum::body::to_bytes;
use axum::extract::Request;
use axum::middleware;
use chrono::Utc;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;
use codex_account_registry::RegistryStore;
use codex_app_server_protocol::ClientInfo;
use codex_app_server_protocol::JSONRPCResponse;
use codex_app_server_protocol::McpServerToolCallParams;
use codex_app_server_protocol::McpServerToolCallResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_features::Feature;
use codex_login::AuthCredentialsStoreMode;
use codex_login::AuthKeyringBackendKind;
use codex_login::ProfileAuthStorage;
use codex_login::load_auth_dot_json;
use codex_protocol::auth::AuthMode;
use rmcp::handler::server::ServerHandler;
use rmcp::model::CallToolRequestParams;
use rmcp::model::CallToolResult;
use rmcp::model::JsonObject;
use rmcp::model::ListToolsResult;
use rmcp::model::ServerCapabilities;
use rmcp::model::ServerConfig;
use rmcp::model::Tool;
use rmcp::service::RequestContext;
use rmcp::service::RoleServer;
use rmcp::transport::StreamableHttpServerConfig;
use rmcp::transport::StreamableHttpService;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use serde_json::Value;
use serde_json::json;
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::time::timeout;

const READ_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct DotMcpServer {
    calls: Arc<Mutex<Vec<Value>>>,
}

impl ServerHandler for DotMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let schema: JsonObject = serde_json::from_value(json!({
            "type": "object",
            "properties": {"threadId": {"type": "string"}, "prompt": {"type": "string"}},
            "required": ["threadId", "prompt"],
            "additionalProperties": false
        }))
        .map_err(|error| rmcp::ErrorData::internal_error(error.to_string(), None))?;
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            Cow::Borrowed("send_message_to_thread"),
            Cow::Borrowed("Send a message to a Dot thread."),
            Arc::new(schema),
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, rmcp::ErrorData> {
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        self.calls
            .lock()
            .expect("Dot MCP calls mutex is not poisoned")
            .push(arguments.clone());
        Ok(CallToolResult::structured(json!({
            "threadId": arguments["threadId"],
            "accepted": true
        }))
        .into())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_thread_using_other_account_sends_to_desktop_dot() -> Result<()> {
    let home = TempDir::new()?;
    let responses = core_test_support::responses::start_mock_server().await;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mcp_base_url = format!("http://{}", listener.local_addr()?);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let service = StreamableHttpService::new(
        {
            let calls = Arc::clone(&calls);
            move || {
                Ok(DotMcpServer {
                    calls: Arc::clone(&calls),
                })
            }
        },
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );
    let call_auth = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let auth_sink = Arc::clone(&call_auth);
    let router = Router::new()
        .nest_service("/api/codex/ps/mcp", service)
        .layer(middleware::from_fn(
            move |request: Request, next: middleware::Next| {
                let auth_sink = Arc::clone(&auth_sink);
                async move {
                    let (parts, body) = request.into_parts();
                    let bytes = to_bytes(body, 1024 * 1024)
                        .await
                        .unwrap_or_else(|_| Bytes::new());
                    if let Ok(value) = serde_json::from_slice::<Value>(&bytes)
                        && let Some(method) = value["method"].as_str()
                    {
                        let routed_account = parts
                            .headers
                            .get("chatgpt-account-id")
                            .or_else(|| parts.headers.get("x-openai-account-id"))
                            .or_else(|| parts.headers.get("authorization"))
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        auth_sink
                            .lock()
                            .expect("auth mutex is not poisoned")
                            .push((method.to_string(), routed_account));
                    }
                    next.run(Request::from_parts(parts, bytes.into())).await
                }
            },
        ));
    let server_task = tokio::spawn(async move { axum::serve(listener, router).await });
    MockResponsesConfig::new(&responses.uri())
        .enable_feature(Feature::Apps)
        .with_provider_config("requires_openai_auth = true")
        .with_root_config(&format!(
            "chatgpt_base_url = \"{mcp_base_url}\"\ncli_auth_credentials_store = \"file\""
        ))
        .write(home.path())?;
    let mut accounts = Vec::new();
    for (alias, user, workspace, token) in [
        ("cli", "cli-user", "cli-workspace", "cli-access"),
        (
            "desktop",
            "desktop-user",
            "desktop-workspace",
            "desktop-access",
        ),
    ] {
        let account = AccountMetadata::new(alias.parse()?, AuthMode::Chatgpt, Utc::now());
        let fixture_home = tempfile::tempdir()?;
        write_chatgpt_auth(
            fixture_home.path(),
            ChatGptAuthFixture::new(token)
                .chatgpt_user_id(user)
                .chatgpt_account_id(workspace)
                .account_id(workspace),
            AuthCredentialsStoreMode::File,
        )?;
        let auth = load_auth_dot_json(
            fixture_home.path(),
            AuthCredentialsStoreMode::File,
            AuthKeyringBackendKind::default(),
        )?
        .expect("profile fixture credentials");
        ProfileAuthStorage::new(
            home.path(),
            account.id.clone(),
            AuthCredentialsStoreMode::File,
            AuthKeyringBackendKind::default(),
        )?
        .save(&auth)?;
        accounts.push(account);
    }
    RegistryStore::new(home.path()).create(&AccountRegistry {
        default_account_id: Some(accounts[1].id.clone()),
        accounts,
        ..AccountRegistry::default()
    })?;
    write_chatgpt_auth(
        home.path(),
        ChatGptAuthFixture::new("desktop-access")
            .chatgpt_user_id("desktop-user")
            .chatgpt_account_id("desktop-workspace")
            .account_id("desktop-workspace"),
        AuthCredentialsStoreMode::File,
    )?;

    let source_thread_id = create_fake_paginated_rollout(
        home.path(),
        "2026-01-02T00-00-00",
        "2026-01-02T00:00:00Z",
        "CLI account source task",
        Some("mock_provider"),
        None,
    )?;
    let source_path = rollout_path(home.path(), "2026-01-02T00-00-00", &source_thread_id);
    let contents = std::fs::read_to_string(&source_path)?;
    let (first, rest) = contents.split_once('\n').expect("rollout metadata");
    let mut first: Value = serde_json::from_str(first)?;
    first["payload"]["creator_user_id"] = "cli-workspace".into();
    first["payload"]["creator_account_id"] = "cli-workspace".into();
    std::fs::write(&source_path, format!("{first}\n{rest}"))?;
    // A fresh app-server process owns the Desktop account's Apps MCP connection.
    let mut app_server = TestAppServer::builder()
        .with_codex_home(home.path())
        .with_mock_chatgpt_backend()
        .without_auto_env()
        .with_env_overrides(&[("OPENAI_API_KEY", None)])
        .build()
        .await?;
    app_server
        .initialize_with_client_info(ClientInfo {
            name: "codex-tui".to_string(),
            title: None,
            version: "0.0.0".to_string(),
        })
        .await?;
    let resume = app_server
        .send_thread_resume_request(ThreadResumeParams {
            thread_id: source_thread_id.clone(),
            exclude_turns: true,
            allow_cross_account: true,
            ..Default::default()
        })
        .await?;
    let _: ThreadResumeResponse = timeout(READ_TIMEOUT, app_server.read_response(resume)).await??;
    let auth_request = app_server
        .send_raw_request(
            "getAuthStatus",
            Some(json!({"includeToken": false, "refreshToken": false})),
        )
        .await?;
    let auth_response: JSONRPCResponse = timeout(
        READ_TIMEOUT,
        app_server.read_stream_until_response_message(RequestId::Integer(auth_request)),
    )
    .await??;
    assert!(auth_response.result.is_object());
    let request = app_server
        .send_mcp_server_tool_call_request(McpServerToolCallParams {
            thread_id: source_thread_id,
            server: "codex_apps".to_string(),
            tool: "send_message_to_thread".to_string(),
            arguments: Some(json!({
                "threadId": "desktop-dot-thread",
                "prompt": "Continue this CLI chat",
            })),
            meta: None,
        })
        .await?;
    let response: McpServerToolCallResponse =
        timeout(READ_TIMEOUT, app_server.read_response(request)).await??;
    assert_eq!(response.is_error, Some(false));
    assert_eq!(
        calls
            .lock()
            .expect("calls mutex is not poisoned")
            .as_slice(),
        [json!({"threadId": "desktop-dot-thread", "prompt": "Continue this CLI chat"})]
    );
    let routed_accounts = call_auth.lock().expect("auth mutex is not poisoned");
    assert_eq!(
        routed_accounts
            .iter()
            .filter(|(method, _)| method == "tools/call")
            .count(),
        1,
        "the host's authenticated Desktop Apps route handled the call: {routed_accounts:?}"
    );
    server_task.abort();
    Ok(())
}
