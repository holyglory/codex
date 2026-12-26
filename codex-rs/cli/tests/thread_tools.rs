//! Drive the shipped stdio MCP binary against the owning computer's app-server socket.

#[path = "thread_tools/account_scope.rs"]
mod account_scope;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use app_test_support::ChatGptAuthFixture;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::create_mock_responses_server_repeating_assistant;
use app_test_support::write_chatgpt_auth;
use codex_app_server_client::RemoteAppServerClient;
use codex_app_server_client::RemoteAppServerConnectArgs;
use codex_app_server_client::RemoteAppServerEndpoint;
use codex_app_server_client::verified_local_daemon_socket;
use codex_app_server_protocol::ThreadHistoryMode;
use codex_app_server_protocol::ThreadSetNameParams;
use codex_app_server_protocol::ThreadSetNameResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::TurnStartResponse;
use codex_app_server_protocol::UserInput;
use codex_login::AuthCredentialsStoreMode;
use codex_utils_cargo_bin::cargo_bin;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::io::Lines;
use tokio::process::Child;
use tokio::process::ChildStdin;
use tokio::process::ChildStdout;
use tokio::process::Command;
use tokio::time::timeout;

const DEADLINE: Duration = Duration::from_secs(/*secs*/ 30);

struct McpProcess {
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
    next_id: u64,
}

impl McpProcess {
    async fn start(home: &Path, allow_other_accounts: bool) -> Result<Self> {
        let mut command = Command::new(cargo_bin("codex")?);
        command
            .env("CODEX_HOME", home)
            .args(["app-server", "thread-tools"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        if allow_other_accounts {
            command.arg("--allow-other-accounts");
        }
        let mut child = command.spawn()?;
        let stdin = child.stdin.take().context("stdio MCP input")?;
        let stdout = BufReader::new(child.stdout.take().context("stdio MCP output")?).lines();
        let mut server = Self {
            child,
            stdin,
            stdout,
            next_id: 0,
        };
        let initialized = server.request("initialize", json!({"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"thread-tools-test","version":"1"}})).await?;
        ensure!(
            initialized["result"]["capabilities"]["tools"].is_object(),
            "MCP initialization failed: {initialized}"
        );
        server
            .write(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .await?;
        Ok(server)
    }

    async fn write(&mut self, frame: Value) -> Result<()> {
        self.stdin
            .write_all(format!("{frame}\n").as_bytes())
            .await?;
        self.stdin.flush().await?;
        Ok(())
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<Value> {
        self.next_id += 1;
        let id = self.next_id;
        self.write(json!({"jsonrpc":"2.0", "id":id,"method":method,"params":params}))
            .await?;
        timeout(DEADLINE, async {
            while let Some(line) = self.stdout.next_line().await? {
                let frame: Value = serde_json::from_str(&line)?;
                if frame["id"] == id {
                    return Ok(frame);
                }
            }
            anyhow::bail!("stdio MCP closed during {method}")
        })
        .await
        .context("stdio MCP response timeout")?
    }

    async fn call(&mut self, name: &str, args: Value) -> Result<Value> {
        self.request("tools/call", json!({"name":name, "arguments":args}))
            .await
    }

    async fn data(&mut self, name: &str, args: Value) -> Result<Value> {
        let frame = self.call(name, args).await?;
        ensure!(
            frame["error"].is_null() && frame["result"]["isError"] != true,
            "{name} rejected the fixture request: {frame}"
        );
        Ok(serde_json::from_str(
            frame["result"]["content"][0]["text"]
                .as_str()
                .context("history tool result")?,
        )?)
    }

    async fn stop(mut self) -> Result<()> {
        drop(self.stdin);
        ensure!(
            timeout(DEADLINE, self.child.wait()).await??.success(),
            "reader exit after EOF"
        );
        Ok(())
    }
}

fn login(home: &Path, profile: &str) -> Result<()> {
    write_chatgpt_auth(
        home,
        ChatGptAuthFixture::new(format!("{profile}-test-token"))
            .chatgpt_user_id(format!("{profile}-user"))
            .chatgpt_account_id(format!("{profile}-ws"))
            .account_id(format!("{profile}-ws")),
        AuthCredentialsStoreMode::File,
    )
}

async fn configure_history(home: &Path, answer: &str) -> Result<wiremock::MockServer> {
    let model = create_mock_responses_server_repeating_assistant(answer).await;
    app_test_support::mount_workspace_routing(&model).await;
    wiremock::Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/backend-api/wham/config/bundle"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&model)
        .await;
    MockResponsesConfig::new(&model.uri())
        .with_root_config(&format!("cli_auth_credentials_store = \"file\"\nfeatures.plugins = false\nchatgpt_base_url = \"{}/backend-api\"", model.uri()))
        .with_provider_config("requires_openai_auth = true")
        .write(home)?;
    Ok(model)
}

async fn history_writer(home: &Path) -> Result<TestAppServer> {
    TestAppServer::builder()
        .with_program(&cargo_bin("codex")?)
        .with_plugin_startup_tasks()
        .with_args(&["app-server"])
        .with_codex_home(home)
        .without_managed_config()
        .with_env_overrides(&[("OPENAI_API_KEY", None), ("CODEX_API_KEY", None)])
        .build_initialized()
        .await
}

async fn persist_thread(source: &mut TestAppServer, title: &str) -> Result<String> {
    let id = source
        .start_thread(ThreadStartParams {
            history_mode: Some(ThreadHistoryMode::Paginated),
            ..Default::default()
        })
        .await?
        .thread
        .id;
    let start = source
        .send_turn_start_request(TurnStartParams {
            thread_id: id.clone(),
            input: vec![UserInput::Text {
                text: title.to_owned(),
                text_elements: vec![],
            }],
            ..Default::default()
        })
        .await?;
    let _: TurnStartResponse = source.read_response(start).await?;
    timeout(
        DEADLINE,
        source.read_stream_until_notification_message("turn/completed"),
    )
    .await??;
    let rename = source
        .send_thread_set_name_request(ThreadSetNameParams {
            thread_id: id.clone(),
            name: title.to_owned(),
        })
        .await?;
    let _: ThreadSetNameResponse = source.read_response(rename).await?;
    Ok(id)
}

async fn local_app_server(home: &TempDir) -> Result<(TestAppServer, RemoteAppServerClient)> {
    let app = TestAppServer::builder()
        .with_program(&cargo_bin("codex")?)
        .with_codex_home(home.path())
        .with_plugin_startup_tasks()
        .with_args(&["app-server", "--listen", "unix://"])
        .without_auto_env()
        .without_managed_config()
        .with_mock_chatgpt_backend()
        .with_env_overrides(&[("OPENAI_API_KEY", None), ("CODEX_API_KEY", None)])
        .build()
        .await?;
    let advertised = codex_app_server::app_server_control_socket_path(home.path())?;
    timeout(DEADLINE, async {
        while !advertised.as_path().try_exists()? {
            tokio::time::sleep(Duration::from_millis(/*millis*/ 10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let socket_path =
        verified_local_daemon_socket(advertised.as_path())?.context("local app-server socket")?;
    let client = RemoteAppServerClient::connect(RemoteAppServerConnectArgs {
        required_human_approval: false,
        endpoint: RemoteAppServerEndpoint::UnixSocket { socket_path },
        client_name: "thread-tools-test-client".into(),
        client_version: "1".into(),
        experimental_api: true,
        mcp_server_openai_form_elicitation: false,
        opt_out_notification_methods: vec![],
        channel_capacity: 32,
    })
    .await?;
    Ok((app, client))
}

#[tokio::test]
async fn stdio_reader_discovers_pages_and_reads_a_saved_result() -> Result<()> {
    let home = TempDir::new()?;
    let _model = configure_history(home.path(), "saved fixture answer").await?;
    login(home.path(), "desktop")?;
    let mut source = history_writer(home.path()).await?;
    let first = persist_thread(&mut source, "first reader task").await?;
    let second = persist_thread(&mut source, "second reader task").await?;
    timeout(DEADLINE, source.shutdown_gracefully()).await??;
    let (_daemon, client) = local_app_server(&home).await?;
    let mut bridge = McpProcess::start(home.path(), /*allow_other_accounts*/ false).await?;
    let catalog = bridge.request("tools/list", json!({})).await?;
    let tools = catalog["result"]["tools"]
        .as_array()
        .context("MCP catalog")?;
    assert!(
        tools
            .iter()
            .all(|tool| tool["annotations"]["readOnlyHint"] == true)
    );
    assert_eq!(
        tools
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "list_archived_threads",
            "list_threads",
            "read_thread",
            "wait_threads"
        ])
    );
    let page = bridge.data("list_threads", json!({"limit":1})).await?;
    let next = page["nextCursor"].as_str().context("second history page")?;
    let later = bridge
        .data("list_threads", json!({"limit":1,"cursor":next}))
        .await?;
    let listed = [&page, &later]
        .into_iter()
        .map(|p| p["threads"][0]["id"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(listed, BTreeSet::from([first.as_str(), second.as_str()]));
    let matches = bridge
        .data(
            "list_threads",
            json!({"searchTerm":"first reader","limit":1}),
        )
        .await?;
    assert_eq!(matches["threads"][0]["id"], first);
    let read = bridge
        .data("read_thread", json!({"threadId":first,"turnLimit":1}))
        .await?;
    assert_eq!(read["thread"]["title"], "first reader task");
    assert!(
        read["turns"][0]["items"]
            .as_array()
            .context("saved messages")?
            .iter()
            .any(|i| i["text"] == "saved fixture answer")
    );
    let status = bridge
        .data(
            "wait_threads",
            json!({"targets":[{"threadId":first}],"timeoutMs":0}),
        )
        .await?;
    assert_eq!(status["polls"][0]["thread"]["id"], first);
    let mutation = bridge
        .call(
            "send_message_to_thread",
            json!({"threadId":first,"prompt":"should never be sent"}),
        )
        .await?;
    assert!(mutation["error"].is_object());
    bridge.stop().await?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn offline_reader_remains_discoverable_and_reconnects_on_the_next_call() -> Result<()> {
    let home = TempDir::new()?;
    let mut bridge = McpProcess::start(home.path(), /*allow_other_accounts*/ false).await?;
    let catalog = bridge.request("tools/list", json!({})).await?;
    assert_eq!(catalog["result"]["tools"].as_array().map(Vec::len), Some(4));
    let unavailable = bridge
        .call(
            "read_thread",
            json!({"threadId":"00000000-0000-7000-8000-000000000001"}),
        )
        .await?;
    assert_eq!(unavailable["result"]["isError"], true);
    assert!(
        unavailable["result"]["content"][0]["text"]
            .as_str()
            .context("offline reason")?
            .contains("app server is unavailable")
    );
    let _model = configure_history(home.path(), "unused offline model").await?;
    let (_daemon, client) = local_app_server(&home).await?;
    let fresh = bridge.data("list_threads", json!({"limit":1})).await?;
    assert_eq!(fresh["threads"], json!([]));
    bridge.stop().await?;
    client.shutdown().await?;
    Ok(())
}
