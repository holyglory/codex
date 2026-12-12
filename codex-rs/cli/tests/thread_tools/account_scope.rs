use super::DEADLINE;
use super::McpProcess;
use super::configure_history;
use super::history_writer;
use super::local_app_server;
use super::login;
use super::persist_thread;
use anyhow::Context;
use anyhow::Result;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::GetAccountParams;
use codex_app_server_protocol::GetAccountResponse;
use codex_app_server_protocol::RequestId;
use pretty_assertions::assert_eq;
use serde_json::json;
use tempfile::TempDir;

#[tokio::test]
async fn other_profile_history_requires_both_scopes_even_with_a_known_thread_id() -> Result<()> {
    let home = TempDir::new()?;
    let _model = configure_history(home.path(), "private source answer").await?;
    login(home.path(), "source")?;
    let mut writer = history_writer(home.path()).await?;
    let id = persist_thread(&mut writer, "private source question").await?;
    tokio::time::timeout(DEADLINE, writer.shutdown_gracefully()).await??;
    login(home.path(), "desktop")?;
    let (_daemon, client) = local_app_server(&home).await?;
    let account = |id| ClientRequest::GetAccount {
        request_id: RequestId::Integer(id),
        params: GetAccountParams {
            refresh_token: false,
        },
    };
    let desktop: GetAccountResponse = client.request_typed(account(1)).await?;
    assert_eq!(desktop.user_id.as_deref(), Some("desktop-user"));

    let mut scoped = McpProcess::start(home.path(), /*allow_other_accounts*/ false).await?;
    let rejected = scoped
        .call(
            "read_thread",
            json!({"threadId": id, "includeOtherAccounts": true}),
        )
        .await?;
    assert_eq!(rejected["result"]["isError"], true);
    scoped.stop().await?;

    let mut bridge = McpProcess::start(home.path(), /*allow_other_accounts*/ true).await?;
    let list_args = json!({"limit": 10, "searchTerm": "private source"});
    let listed = bridge.data("list_threads", list_args.clone()).await?;
    assert_eq!(listed["threads"], json!([]));
    for (tool, args) in [
        ("read_thread", json!({"threadId": id})),
        (
            "wait_threads",
            json!({"targets":[{"threadId": id}], "timeoutMs": 0}),
        ),
    ] {
        let denied = bridge.call(tool, args).await?;
        assert_eq!(denied["result"]["isError"], true);
        assert!(!denied.to_string().contains("private source"));
    }

    let mut across = list_args;
    across["includeOtherAccounts"] = true.into();
    let listed = bridge.data("list_threads", across).await?;
    assert_eq!(listed["threads"][0]["id"], id);
    let read = bridge
        .data(
            "read_thread",
            json!({"threadId": id, "includeOtherAccounts": true}),
        )
        .await?;
    assert_eq!(read["thread"]["id"], id);
    assert!(
        read["turns"][0]["items"]
            .as_array()
            .context("source messages")?
            .iter()
            .any(|item| item["type"] == "agentMessage" && item["text"] == "private source answer")
    );
    let waited = bridge
        .data(
            "wait_threads",
            json!({"targets":[{"threadId": id}], "timeoutMs":0, "includeOtherAccounts":true}),
        )
        .await?;
    assert_eq!(waited["polls"][0]["thread"]["id"], id);
    assert_eq!(
        client
            .request_typed::<GetAccountResponse>(account(2))
            .await?,
        desktop
    );
    bridge.stop().await?;
    client.shutdown().await?;
    Ok(())
}
