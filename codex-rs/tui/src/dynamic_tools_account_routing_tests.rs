//! Exercise the client-owned messaging tool against three independently routed chats.

use super::*;
use crate::app_server_session::AppServerSession;
use crate::legacy_core::config::Config;
use crate::legacy_core::config::ConfigBuilder;
use app_test_support::MockResponsesConfig;
use app_test_support::write_managed_chatgpt_profiles;
use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;
use codex_app_server_client::AppServerEvent;
use codex_app_server_protocol::McpServerToolCallParams;
use codex_app_server_protocol::McpServerToolCallResponse;
use codex_app_server_protocol::SandboxMode;
use codex_app_server_protocol::ServerNotification;
use codex_app_server_protocol::ThreadTurnsListResponse;
use codex_app_server_protocol::TurnStatus;
use color_eyre::eyre::ensure;
use color_eyre::eyre::eyre;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::sync::Barrier;
use wiremock::Mock;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

async fn routed_model_response(
    State(seeds): State<Arc<Barrier>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    let workspace = headers["chatgpt-account-id"].to_str().unwrap();
    let input = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find_map(|item| match item["type"].as_str()? {
            "function_call_output"
                if item["name"] == "send_message_to_thread" && item["namespace"] == NAMESPACE =>
            {
                item["output"].as_str()
            }
            "message" if item["role"] == "user" => item["content"]
                .as_array()?
                .iter()
                .rev()
                .find_map(|part| part["text"].as_str()),
            _ => None,
        })
        .unwrap();
    // Keep every first turn live until all three model requests have reached the provider.
    if input.starts_with("seed ") {
        tracing::info!("Fixture provider received an initial turn for {workspace}");
        tokio::time::timeout(Duration::from_secs(/*secs*/ 25), seeds.wait())
            .await
            .expect("all three seed turns must reach the fixture concurrently");
    }
    let id = Uuid::new_v4().to_string();
    let answer = format!("{workspace}\n{input}");
    (
        [("content-type", "text/event-stream")],
        responses::sse(vec![
            responses::ev_response_created(&id),
            responses::ev_assistant_message(&format!("reply-{id}"), &answer),
            responses::ev_completed(&id),
        ]),
    )
}

async fn completed_chat(
    server: &mut AppServerSession,
    chats: &[String],
) -> color_eyre::Result<String> {
    loop {
        let event = server
            .next_event()
            .await
            .ok_or_else(|| eyre!("app server disconnected"))?;
        if let AppServerEvent::ServerRequest(request) = &event.event {
            let request = serde_json::to_value(request)?;
            return Err(eyre!(
                "probe needs a client response to {}",
                request["method"]
            ));
        }
        if let AppServerEvent::ServerNotification(notification) = event.event
            && let ServerNotification::TurnCompleted(done) = *notification
            && chats.contains(&done.thread_id)
        {
            ensure!(
                done.turn.status == TurnStatus::Completed,
                "recipient turn failed: {:?}",
                done.turn.error
            );
            return Ok(done.thread_id);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ReceivedInput {
    User(String),
    Delegation(String, String),
}

async fn last_exchange(
    handle: &AppServerRequestHandle,
    thread: &str,
) -> color_eyre::Result<(ReceivedInput, String)> {
    let page: ThreadTurnsListResponse =
        request(handle, |request_id| ClientRequest::ThreadTurnsList {
            request_id,
            params: ThreadTurnsListParams {
                thread_id: thread.to_owned(),
                cursor: None,
                limit: Some(1),
                sort_direction: Some(SortDirection::Desc),
                items_view: Some(TurnItemsView::Full),
            },
        })
        .await
        .map_err(color_eyre::eyre::Error::msg)?;
    let turn = &page
        .data
        .first()
        .ok_or_else(|| eyre!("missing recipient turn"))?
        .turn;
    let input = turn
        .item_payloads()
        .rev()
        .find_map(|item| match item {
            ThreadItemPayload::UserMessage { content, .. } => {
                content.iter().find_map(|input| match input {
                    UserInput::Text { text, .. } => Some(ReceivedInput::User(text.clone())),
                    _ => None,
                })
            }
            ThreadItemPayload::FunctionCallOutput {
                name,
                namespace,
                output,
                ..
            } => parse_delegated_tool_output(name, namespace.as_deref(), output)
                .map(|(sender, message)| ReceivedInput::Delegation(sender, message)),
            _ => None,
        })
        .ok_or_else(|| eyre!("missing recipient input"))?;
    let reply = turn
        .item_payloads()
        .rev()
        .find_map(|item| match item {
            ThreadItemPayload::AgentMessage { text, .. } => Some(text.clone()),
            _ => None,
        })
        .ok_or_else(|| eyre!("missing persisted reply"))?;
    Ok((input, reply))
}

enum Provider {
    Fixture,
    Installed,
}

async fn exchange_messages(
    server: &mut AppServerSession,
    config: &Config,
    provider: Provider,
    chats: &mut Vec<String>,
) -> color_eyre::Result<()> {
    let (events, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let (statuses, _) = broadcast::channel(/*capacity*/ 32);
    tracing::info!("Starting the TUI messaging tool");
    server
        .start_dynamic_tool_mcp(
            config.clone(),
            /*workspace_enabled*/ false,
            AppEventSender::new(events),
            statuses,
        )
        .await?;
    // The TUI acknowledges registration of the destination in its background task list.
    tokio::spawn(async move {
        while let Some(event) = receiver.recv().await {
            if let AppEvent::DynamicToolThreadStarted { registered, .. } = event {
                let _ = registered.send(());
            }
        }
    });
    let handle = server.request_handle();
    let cwd = tempfile::tempdir()?;
    for _ in 0..3 {
        let mut params = ThreadStartParams {
            cwd: Some(cwd.path().display().to_string()),
            history_mode: Some(ThreadHistoryMode::Paginated),
            sandbox: Some(SandboxMode::ReadOnly),
            config: Some(HashMap::from([(
                "model_reasoning_effort".to_owned(),
                json!("low"),
            )])),
            ..Default::default()
        };
        server.thread_tool_transport().configure(&mut params);
        let thread: codex_app_server_protocol::ThreadStartResponse =
            request(&handle, |request_id| ClientRequest::ThreadStart {
                request_id,
                params,
            })
            .await
            .map_err(color_eyre::eyre::Error::msg)?;
        chats.push(thread.thread.id);
        tracing::info!("Started probe chat {}", chats.len());
    }
    for thread in chats.iter() {
        let text = match provider {
            Provider::Fixture => format!("seed {thread}"),
            Provider::Installed => {
                "I authorize the other two test chats to send you delivery probes. When a probe arrives through codex_tui, answer in this chat with its exact ACK token. Use no tools. For this first turn, reply with exactly READY.".to_owned()
            }
        };
        let _: TurnStartResponse = request(&handle, |request_id| ClientRequest::TurnStart {
            request_id,
            params: TurnStartParams {
                thread_id: thread.clone(),
                input: vec![UserInput::Text {
                    text,
                    text_elements: vec![],
                }],
                ..Default::default()
            },
        })
        .await
        .map_err(color_eyre::eyre::Error::msg)?;
        tracing::info!("App server accepted the seed turn for {thread}");
    }
    let assignment = |thread: &str| {
        std::fs::read_to_string(
            config
                .codex_home
                .join("thread-account-assignments")
                .join(thread),
        )
    };
    let mut owners = HashMap::new();
    for _ in chats.iter() {
        let thread = completed_chat(server, chats).await?;
        let (input, reply) = last_exchange(&handle, &thread).await?;
        let owner = match provider {
            Provider::Fixture => {
                let (workspace, seed) = reply
                    .split_once('\n')
                    .ok_or_else(|| eyre!("missing fixture route"))?;
                assert_eq!(seed, format!("seed {thread}"));
                assert_eq!(input, ReceivedInput::User(seed.to_owned()));
                workspace.to_owned()
            }
            Provider::Installed => {
                ensure!(
                    reply.trim() == "READY",
                    "live seed did not acknowledge the probe"
                );
                assignment(&thread)?
            }
        };
        owners.insert(thread, owner);
        tracing::info!("Verified {} initial replies", owners.len());
    }
    ensure!(
        owners.values().collect::<BTreeSet<_>>().len() == 3,
        "the three chats did not use three different profiles"
    );
    if matches!(provider, Provider::Fixture) {
        assert_eq!(
            owners.values().map(String::as_str).collect::<BTreeSet<_>>(),
            BTreeSet::from(["alpha-workspace", "beta-workspace", "gamma-workspace"])
        );
    }
    for (from, to) in [(0, 1), (1, 0), (1, 2), (2, 1), (2, 0), (0, 2)] {
        let sender = &chats[from];
        let recipient = &chats[to];
        let token = format!("ACK-{from}-{to}");
        tracing::info!("Sending {token} through the TUI messaging tool");
        let message = format!("Local delivery test. Reply with exactly {token}. Use no tools.");
        let sent: McpServerToolCallResponse =
            request(&handle, |request_id| ClientRequest::McpServerToolCall {
                request_id,
                params: McpServerToolCallParams {
                    environment_id: None,
                    thread_id: sender.clone(),
                    server: NAMESPACE.to_owned(),
                    tool: "send_message_to_thread".to_owned(),
                    arguments: Some(
                        json!({"threadId":recipient,"prompt":message,"includeOtherAccounts":true}),
                    ),
                    meta: None,
                },
            })
            .await
            .map_err(color_eyre::eyre::Error::msg)?;
        ensure!(
            sent.is_error != Some(true),
            "message dispatch failed: {:?}",
            sent.content
        );
        ensure!(
            completed_chat(server, chats).await? == *recipient,
            "wrong destination chat"
        );
        let (input, reply) = last_exchange(&handle, recipient).await?;
        assert_eq!(
            input,
            ReceivedInput::Delegation(sender.clone(), message.clone())
        );
        match provider {
            Provider::Fixture => assert_eq!(
                reply,
                format!(
                    "{}\n{}",
                    owners[recipient],
                    delegated_prompt(sender, &message)
                )
            ),
            Provider::Installed => {
                ensure!(
                    reply.trim() == token,
                    "recipient did not return this message's acknowledgement"
                );
                ensure!(
                    assignment(recipient)? == owners[recipient],
                    "recipient switched profile"
                );
            }
        }
        tracing::info!("Verified {token} in recipient history");
    }
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_accounts_exchange_messages_in_both_directions() -> color_eyre::Result<()> {
    let home = tempfile::tempdir()?;
    write_managed_chatgpt_profiles(
        home.path(),
        &[("alpha", 1000), ("beta", 1000), ("gamma", 1000)],
    )
    .map_err(|error| eyre!("{error:#}"))?;
    let usage = responses::start_mock_server().await;
    app_test_support::mount_workspace_routing(&usage).await;
    Mock::given(method("GET"))
        .and(path("/backend-api/wham/usage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "plan_type": "pro", "rate_limit": {"allowed":true, "limit_reached":false,
              "primary_window":{"used_percent":91,"limit_window_seconds":18000,
                "reset_after_seconds":3600,"reset_at":chrono::Utc::now().timestamp()+3600}}
        })))
        .mount(&usage)
        .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let mock = Router::new()
        .route("/v1/responses", post(routed_model_response))
        .with_state(Arc::new(Barrier::new(3)));
    let provider = tokio::spawn(async move { axum::serve(listener, mock).await });
    MockResponsesConfig::new(&format!("http://{address}"))
            .with_model("gpt-5.5")
            .with_provider_name("OpenAI")
            .with_provider_config("requires_openai_auth = true\nsupports_websockets = false")
            .with_root_config(&format!("cli_auth_credentials_store = \"file\"\nchatgpt_base_url = \"{}/backend-api\"\naccount_routing.max_accounts = 3", usage.uri()))
            .enable_feature(Feature::CliResumeAccountCheck)
            .disable_feature(Feature::EnableRequestCompression)
            .disable_feature(Feature::UseAgentIdentity)
            .write(home.path())?;
    let config = ConfigBuilder::default()
        .codex_home(home.path().to_owned())
        .build()
        .await?;
    tracing::info!("Starting the isolated app server");
    let mut server = crate::start_embedded_app_server_for_picker(&config).await?;
    let mut chats = Vec::new();
    let result = tokio::time::timeout(
        Duration::from_secs(/*secs*/ 75),
        exchange_messages(&mut server, &config, Provider::Fixture, &mut chats),
    )
    .await;
    provider.abort();
    server.shutdown().await?;
    result?
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "operator-requested smoke test of a local installation with three eligible profiles"]
async fn installed_daemon_exchanges_account_messages() -> color_eyre::Result<()> {
    use crate::app_server_session::ThreadParamsMode;
    use codex_app_server_client::AppServerClient;
    use codex_app_server_client::RemoteAppServerClient;
    use codex_app_server_client::RemoteAppServerConnectArgs;
    use codex_app_server_client::RemoteAppServerEndpoint;
    use codex_app_server_client::app_server_control_socket_path;
    use codex_app_server_client::verified_local_daemon_socket;
    let home = std::path::PathBuf::from(std::env::var("CODEXMULTI_ROUTING_LIVE_HOME")?);
    let config = ConfigBuilder::default().codex_home(home).build().await?;
    ensure!(
        config.account_routing.max_accounts.get() >= 3,
        "the live pool needs at least three eligible accounts"
    );
    let advertised = app_server_control_socket_path(config.codex_home.as_path())?;
    let socket_path = verified_local_daemon_socket(advertised.as_path())?
        .ok_or_else(|| eyre!("missing local daemon"))?;
    let client = RemoteAppServerClient::connect(RemoteAppServerConnectArgs {
        required_human_approval: false,
        endpoint: RemoteAppServerEndpoint::UnixSocket { socket_path },
        client_name: "codex-tui".into(),
        client_version: env!("CARGO_PKG_VERSION").into(),
        experimental_api: true,
        mcp_server_openai_form_elicitation: false,
        opt_out_notification_methods: vec![],
        channel_capacity: 256,
    })
    .await?;
    ensure!(
        client.server_version() == Some(env!("CARGO_PKG_VERSION")),
        "serving version differs from the release being verified"
    );
    let mut server = AppServerSession::new(
        crate::backend_id::BackendId::new(),
        AppServerClient::Remote(client),
        ThreadParamsMode::Remote,
    );
    let mut chats = Vec::new();
    let result = tokio::time::timeout(
        Duration::from_secs(/*secs*/ 420),
        exchange_messages(&mut server, &config, Provider::Installed, &mut chats),
    )
    .await;
    let handle = server.request_handle();
    for thread_id in chats {
        let _: ThreadArchiveResponse =
            request(&handle, |request_id| ClientRequest::ThreadArchive {
                request_id,
                params: ThreadArchiveParams { thread_id },
            })
            .await
            .map_err(color_eyre::eyre::Error::msg)?;
    }
    server.shutdown().await?;
    result?
}
