use super::*;
use codex_app_server_client::AppServerClient;
use codex_app_server_client::CloudClient;
use codex_app_server_client::CloudOperation;
use pretty_assertions::assert_eq;
use serde_json::Value;

fn desktop_messaging_catalog() -> Value {
    json!({
        "data": [{
            "name": "codex_app", "runtimeStatus": "connected",
            "tools": {"send_message_to_thread": {"name": "send_message_to_thread", "inputSchema": {}}},
            "authStatus": "bearerToken", "resources": [], "resourceTemplates": []
        }], "nextCursor": null
    })
}

#[test]
fn bare_destination_and_freeform_instructions_still_work() {
    let plain = parse_send_to_dot_args("  dot-123  ").unwrap();
    assert_eq!(plain.source_host_id, None);
    assert_eq!(plain.instruction, "Continue this task.");
    let custom = parse_send_to_dot_args("dot-123  Review this\nthen reply --source-host").unwrap();
    assert_eq!(custom.instruction, "Review this\nthen reply --source-host");
    for incomplete in [
        "",
        "--source-host",
        "--source-host remote-host",
        "--unknown dot-123",
    ] {
        assert_eq!(parse_send_to_dot_args(incomplete), Err(SEND_TO_DOT_USAGE));
    }
}

#[tokio::test]
async fn desktop_receives_the_source_reference_and_a_distinct_dot_destination() {
    let (client, mut commands, _events) = CloudClient::channel(/*capacity*/ 1);
    let handle = AppServerClient::Cloud(client).request_handle();
    let source = ThreadId::new();
    let args = parse_send_to_dot_args(
        "--source-host remote-ssh-discovered:my-server dot-123 Review the changes",
    )
    .unwrap();
    let (delivered, ()) = tokio::join!(send_to_dot(&handle, source, args), async {
        let discovery = commands.recv().await.unwrap();
        let CloudOperation::Request(request) = discovery.operation else {
            panic!("expected bridge discovery");
        };
        let ClientRequest::McpServerStatusList { params, .. } = *request else {
            panic!("expected thread-scoped MCP server status");
        };
        assert_eq!(params.thread_id, Some(source.to_string()));
        assert_eq!(params.server_name.as_deref(), Some("codex_app"));
        discovery
            .response
            .send(Ok(Ok(desktop_messaging_catalog())))
            .unwrap();
        let send = commands.recv().await.unwrap();
        let CloudOperation::Request(request) = send.operation else {
            panic!("expected a Desktop tool call");
        };
        let ClientRequest::McpServerToolCall { params, .. } = *request else {
            panic!("expected send_message_to_thread");
        };
        let args = params.arguments.unwrap();
        let prompt = args["prompt"].as_str().unwrap();
        let reference: Value = serde_json::from_str(prompt.lines().nth(1).unwrap()).unwrap();
        assert_eq!(
            reference,
            json!({"threadId": source, "hostId": "remote-ssh-discovered:my-server"})
        );
        assert!(prompt.ends_with("\n\nReview the changes"));
        assert_eq!(args, json!({"threadId": "dot-123", "prompt": prompt}));
        assert_eq!(
            (params.thread_id, params.server, params.tool, params.meta),
            (
                source.to_string(),
                "codex_app".to_owned(),
                "send_message_to_thread".to_owned(),
                None
            )
        );
        send.response
            .send(Ok(Ok(json!({"isError": false, "content": []}))))
            .unwrap();
    });
    assert_eq!(delivered, Ok(()));
}

#[tokio::test]
async fn source_id_entered_as_a_destination_does_not_dispatch() {
    let (client, mut commands, _events) = CloudClient::channel(/*capacity*/ 1);
    let handle = AppServerClient::Cloud(client).request_handle();
    let source = ThreadId::new();
    let args = parse_send_to_dot_args(&source.to_string()).unwrap();
    insta::assert_snapshot!(send_to_dot(&handle, source, args).await.unwrap_err(),
        @"Choose the destination Dot conversation ID. The supplied ID belongs to this source chat.");
    assert!(commands.try_recv().is_err());
}

#[tokio::test]
async fn disconnected_desktop_returns_a_reconnect_action_without_sending() {
    let (client, mut commands, _events) = CloudClient::channel(/*capacity*/ 1);
    let handle = AppServerClient::Cloud(client).request_handle();
    let source = ThreadId::from_string("00000000-0000-0000-0000-000000000001").unwrap();
    let (result, ()) = tokio::join!(
        send_to_dot(&handle, source, parse_send_to_dot_args("dot-123").unwrap()),
        async {
            let discovery = commands.recv().await.unwrap();
            discovery
                .response
                .send(Ok(Ok(json!({"data": [], "nextCursor": null}))))
                .unwrap();
        }
    );
    insta::assert_snapshot!(result.unwrap_err(), @r#"
    The Desktop messaging bridge is unavailable for this chat. Reconnect Codex Desktop to the source computer and open this chat there, then retry.
    Local thread reference: {"threadId":"00000000-0000-0000-0000-000000000001"}
    "#);
    assert!(commands.try_recv().is_err());
}

#[tokio::test]
async fn disconnect_after_dispatch_leaves_delivery_unconfirmed() {
    let (client, mut commands, _events) = CloudClient::channel(/*capacity*/ 1);
    let handle = AppServerClient::Cloud(client).request_handle();
    let (result, ()) = tokio::join!(
        send_to_dot(
            &handle,
            ThreadId::new(),
            parse_send_to_dot_args("dot-123").unwrap()
        ),
        async {
            let discovery = commands.recv().await.unwrap();
            discovery
                .response
                .send(Ok(Ok(desktop_messaging_catalog())))
                .unwrap();
            let send = commands.recv().await.unwrap();
            assert!(
                matches!(send.operation, CloudOperation::Request(request) if matches!(*request, ClientRequest::McpServerToolCall { .. }))
            );
            drop(send.response);
        }
    );
    insta::assert_snapshot!(result.unwrap_err(), @"Desktop did not confirm delivery. Check the Dot conversation before retrying.");
    assert!(commands.try_recv().is_err());
}
