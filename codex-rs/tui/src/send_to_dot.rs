use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::McpServerToolCallParams;
use codex_app_server_protocol::RequestId;
use codex_protocol::ThreadId;
use serde_json::json;

pub(crate) const SEND_TO_DOT_USAGE: &str = "Usage: /send-to-dot <dot-thread-id> [instruction]";
pub(crate) const DEFAULT_SEND_TO_DOT_PROMPT: &str = "Continue this task from the Codex chat.";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SendToDotArgs {
    pub(crate) target_thread_id: String,
    pub(crate) prompt: String,
}

pub(crate) fn parse_send_to_dot_args(args: &str) -> Result<SendToDotArgs, &'static str> {
    let trimmed = args.trim();
    let Some((target, prompt)) = trimmed.split_once(char::is_whitespace) else {
        if trimmed.is_empty() {
            return Err(SEND_TO_DOT_USAGE);
        }
        return Ok(SendToDotArgs {
            target_thread_id: trimmed.to_string(),
            prompt: DEFAULT_SEND_TO_DOT_PROMPT.to_string(),
        });
    };

    let target = target.trim();
    if target.is_empty() {
        return Err(SEND_TO_DOT_USAGE);
    }
    let prompt = prompt.trim();
    Ok(SendToDotArgs {
        target_thread_id: target.to_string(),
        prompt: if prompt.is_empty() {
            DEFAULT_SEND_TO_DOT_PROMPT.to_string()
        } else {
            prompt.to_string()
        },
    })
}

/// Keep the source thread on the RPC envelope and the Dot thread in the tool
/// arguments. The app-server then uses its default account context for this
/// connector call instead of a model turn's account lease.
pub(crate) fn send_to_dot_request(
    request_id: RequestId,
    source_thread_id: ThreadId,
    target_thread_id: String,
    prompt: String,
) -> ClientRequest {
    ClientRequest::McpServerToolCall {
        request_id,
        params: McpServerToolCallParams {
            thread_id: source_thread_id.to_string(),
            server: "codex_apps".to_string(),
            tool: "send_message_to_thread".to_string(),
            arguments: Some(json!({
                "threadId": target_thread_id,
                "prompt": prompt,
            })),
            meta: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn parses_target_and_instruction() {
        assert_eq!(
            parse_send_to_dot_args("dot-thread-1 Review the completed task").unwrap(),
            SendToDotArgs {
                target_thread_id: "dot-thread-1".to_string(),
                prompt: "Review the completed task".to_string(),
            }
        );
    }

    #[test]
    fn defaults_instruction_when_only_target_is_given() {
        assert_eq!(
            parse_send_to_dot_args("dot-thread-1").unwrap(),
            SendToDotArgs {
                target_thread_id: "dot-thread-1".to_string(),
                prompt: DEFAULT_SEND_TO_DOT_PROMPT.to_string(),
            }
        );
    }

    #[test]
    fn separates_source_thread_from_dot_destination_and_account_context() {
        let source = ThreadId::from_string("00000000-0000-0000-0000-000000000001").unwrap();
        let request = send_to_dot_request(
            RequestId::String("send-to-dot-test".to_string()),
            source,
            "dot-thread-2".to_string(),
            "Continue the task".to_string(),
        );

        let ClientRequest::McpServerToolCall { params, .. } = request else {
            panic!("send-to-dot must use the MCP tool-call route");
        };
        assert_eq!(params.thread_id, source.to_string());
        assert_eq!(params.server, "codex_apps");
        assert_eq!(params.tool, "send_message_to_thread");
        assert_eq!(
            params.arguments,
            Some(json!({
                "threadId": "dot-thread-2",
                "prompt": "Continue the task",
            }))
        );
        assert!(params.meta.is_none(), "the server owns routing metadata");
    }
}
