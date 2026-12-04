//! Exercises the Desktop `codex_app` bridge for a local CLI thread.

use anyhow::Result;
use app_test_support::ChatGptAuthFixture;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::write_chatgpt_auth;
use axum::Router;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::http::header::AUTHORIZATION;
use axum::middleware;
use codex_app_server_protocol::Account;
use codex_app_server_protocol::ClientInfo;
use codex_app_server_protocol::GetAccountParams;
use codex_app_server_protocol::GetAccountResponse;
use codex_app_server_protocol::McpServerToolCallParams;
use codex_app_server_protocol::McpServerToolCallResponse;
use codex_app_server_protocol::ThreadHistoryMode;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadTurnsListParams;
use codex_app_server_protocol::ThreadTurnsListResponse;
use codex_app_server_protocol::TurnItemsView;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::UserInput;
use codex_features::Feature;
use codex_login::AuthCredentialsStoreMode;
use core_test_support::responses;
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
const BRIDGE_AUTHORIZATION: &str = "Bearer desktop-bridge-token";
const SOURCE_HOST_ID: &str = "desktop-local-host";

#[derive(Clone)]
struct DesktopBridge {
    calls: Arc<Mutex<Vec<Value>>>,
}

impl ServerHandler for DesktopBridge {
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
            "properties": {
                "threadId": {"type": "string"},
                "prompt": {"type": "string"}
            },
            "required": ["threadId", "prompt"],
            "additionalProperties": false
        }))
        .map_err(|error| rmcp::ErrorData::internal_error(error.to_string(), None))?;
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            Cow::Borrowed("send_message_to_thread"),
            Cow::Borrowed("Send a message to a Desktop Dot thread."),
            Arc::new(schema),
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, rmcp::ErrorData> {
        assert_eq!(request.name.as_ref(), "send_message_to_thread");
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        self.calls
            .lock()
            .expect("record Desktop bridge call")
            .push(arguments);
        Ok(CallToolResult::structured(json!({"accepted": true})).into())
    }
}

#[tokio::test]
async fn cli_thread_using_other_account_uses_desktop_codex_app_bridge() -> Result<()> {
    let home = TempDir::new()?;
    let model = responses::start_mock_server().await;
    let model_call = responses::mount_sse_once(
        &model,
        responses::sse(vec![
            responses::ev_response_created("source-response"),
            responses::ev_assistant_message("source-answer", "Finished the CLI calculation."),
            responses::ev_completed("source-response"),
        ]),
    )
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let bridge_url = format!("http://{}/mcp", listener.local_addr()?);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let bridge = DesktopBridge {
        calls: Arc::clone(&calls),
    };
    let service = StreamableHttpService::new(
        move || Ok(bridge.clone()),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );
    let router = Router::new()
        .nest_service("/mcp", service)
        .layer(middleware::from_fn(
            |request: Request, next: middleware::Next| async move {
                if request
                    .headers()
                    .get(AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    != Some(BRIDGE_AUTHORIZATION)
                {
                    return Err(StatusCode::UNAUTHORIZED);
                }
                Ok(next.run(request).await)
            },
        ));
    let bridge_server = tokio::spawn(async move { axum::serve(listener, router).await });
    MockResponsesConfig::new(&model.uri())
        .enable_feature(Feature::CliResumeAccountCheck)
        .with_provider_config("requires_openai_auth = true")
        .with_root_config("cli_auth_credentials_store = \"file\"")
        .with_extra_config(&format!("[mcp_servers.codex_app]\nurl = {bridge_url:?}\nhttp_headers = {{ Authorization = {BRIDGE_AUTHORIZATION:?} }}"))
        .write(home.path())?;
    write_chatgpt_auth(
        home.path(),
        ChatGptAuthFixture::new("cli-model-token")
            .chatgpt_user_id("cli-user")
            .chatgpt_account_id("cli-workspace")
            .account_id("cli-workspace")
            .email("cli@example.test"),
        AuthCredentialsStoreMode::File,
    )?;
    let mut server = TestAppServer::builder()
        .with_codex_home(home.path())
        .with_mock_chatgpt_backend()
        .with_env_overrides(&[("OPENAI_API_KEY", None)])
        .build()
        .await?;
    server
        .initialize_with_client_info(ClientInfo {
            name: "codex-tui".into(),
            title: None,
            version: "test".into(),
        })
        .await?;
    let source = server
        .start_thread(ThreadStartParams {
            history_mode: Some(ThreadHistoryMode::Paginated),
            ..Default::default()
        })
        .await?
        .thread
        .id;
    let turn = server
        .send_turn_start_request(TurnStartParams {
            thread_id: source.clone(),
            input: vec![UserInput::Text {
                text: "Run the CLI calculation".into(),
                text_elements: vec![],
            }],
            ..Default::default()
        })
        .await?;
    let _: TurnStartResponse = timeout(READ_TIMEOUT, server.read_response(turn)).await??;
    timeout(
        READ_TIMEOUT,
        server.read_stream_until_notification_message("turn/completed"),
    )
    .await??;
    assert!(
        model_call
            .single_request()
            .header("authorization")
            .as_deref()
            == Some("Bearer cli-model-token")
    );

    let source_ref = json!({"threadId": source, "hostId": SOURCE_HOST_ID});
    let id = server.send_mcp_server_tool_call_request(McpServerToolCallParams {
                environment_id: None,
        thread_id: source.clone(), server: "codex_app".into(), tool: "send_message_to_thread".into(),
        arguments: Some(json!({"threadId": "desktop-dot-thread", "prompt": format!("Local Codex thread\n{source_ref}\nRead it on the owning computer.\n\nReview the result.")})),
        meta: None,
    }).await?;
    let response: McpServerToolCallResponse =
        timeout(READ_TIMEOUT, server.read_response(id)).await??;
    assert_eq!(response.is_error, Some(false));
    let [received]: [Value; 1] = std::mem::take(&mut *calls.lock().unwrap())
        .try_into()
        .expect("one Desktop delivery");
    assert_eq!(received["threadId"], "desktop-dot-thread");
    assert!(received.get("hostId").is_none());
    let prompt = received["prompt"]
        .as_str()
        .expect("recipient-visible message");
    let address: Value = serde_json::from_str(prompt.lines().nth(1).expect("source address"))?;
    assert_eq!(address, source_ref);
    assert!(prompt.ends_with("\n\nReview the result."));

    let read = server
        .send_thread_turns_list_request(ThreadTurnsListParams {
            thread_id: address["threadId"].as_str().unwrap().to_owned(),
            cursor: None,
            limit: Some(2),
            sort_direction: None,
            items_view: Some(TurnItemsView::Summary),
        })
        .await?;
    let page: ThreadTurnsListResponse = timeout(READ_TIMEOUT, server.read_response(read)).await??;
    assert_eq!(
        page.data.len(),
        1,
        "handoff should leave the source history intact"
    );
    assert!(page.data[0].item_payloads().any(|item| matches!(item, ThreadItemPayload::AgentMessage {text, ..} if text == "Finished the CLI calculation.")));
    let account = server
        .send_get_account_request(GetAccountParams {
            refresh_token: false,
        })
        .await?;
    let account: GetAccountResponse = server.read_response(account).await?;
    assert!(
        matches!(account.account, Some(Account::Chatgpt { email: Some(email), .. }) if email == "cli@example.test")
    );
    assert_eq!(account.user_id.as_deref(), Some("cli-user"));
    bridge_server.abort();
    Ok(())
}
