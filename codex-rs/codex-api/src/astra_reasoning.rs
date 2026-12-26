//! Recognize a specific provider rejection without changing the requested effort.
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use serde_json::Value;

const ASTRA: &str = "gpt-6.3-astra";

/// HTTP 400s (including WebSocket status wrappers) retain their body. Stream
/// failures have already had their structured fields checked by the decoder.
pub fn is_astra_reasoning_rejection(error: &CodexErr, requested_model: &str) -> bool {
    let CodexErrorDetails::InvalidRequest(body) = error.details() else {
        return false;
    };
    if requested_model != ASTRA {
        return false;
    }
    match serde_json::from_str::<Value>(body) {
        Ok(body) => rejection_message(body.get("error").unwrap_or(&body)).is_some(),
        Err(_) => matches_message(body),
    }
}

pub(crate) fn rejection_message(error: &Value) -> Option<&str> {
    // Older responses omit the code or parameter. Explicit conflicting
    // metadata must never be overridden by the text of the message.
    if error
        .get("type")
        .is_some_and(|kind| !kind.is_null() && kind != "invalid_request_error")
        || error.get("code").is_some_and(|code| {
            !code.is_null() && code != "unsupported_value" && code != "invalid_value"
        })
        || error
            .get("model")
            .is_some_and(|model| !model.is_null() && model != ASTRA)
    {
        return None;
    }
    match error.get("param") {
        None | Some(Value::Null) => {}
        Some(Value::String(path))
            if matches!(
                path.as_str(),
                "reasoning.effort" | "response.reasoning.effort"
            ) => {}
        Some(Value::Array(path))
            if matches!(path.as_slice(),
            [key, field] if key == "reasoning" && field == "effort") => {}
        _ => return None,
    }
    let message = error
        .get("message")
        .or_else(|| error.get("detail"))
        .unwrap_or(error)
        .as_str()?;
    matches_message(message).then_some(message)
}

fn matches_message(message: &str) -> bool {
    if !message.contains("disabled") || !message.contains(ASTRA) {
        return false;
    }
    let normalized = message
        .replace(['‘', '’', '“', '”', '"', '`'], "'")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let Some(values) = normalized.trim_end_matches('.').strip_prefix(
        "Unsupported value: 'disabled' is not supported with the 'gpt-6.3-astra' model. Supported values are: ",
    ) else {
        return false;
    };
    matches!(
        values,
        "'none', 'low', 'medium', 'high', 'xhigh', and 'max'"
            | "'none', 'low', 'medium', 'high', 'xhigh' and 'max'"
            | "'none', 'low', 'medium', 'high', 'xhigh', 'max'"
    )
}
