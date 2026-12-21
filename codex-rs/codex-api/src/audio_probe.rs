//! Identifies a rejection of the synthetic input on one generation request.
//! Keep only its position and whether a recording could make the error ambiguous.

use crate::ApiError;
use crate::TransportError;
use codex_protocol::models::AudioReference;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use http::StatusCode;
use serde_json::Value;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

pub struct AudioProbe {
    index: Option<usize>,
    only_audio: bool,
    rejected: AtomicBool,
}

impl AudioProbe {
    /// The caller appended one standalone message to the final, possibly incremental
    /// input. Look for competing audio in the full prompt before this addition.
    pub fn from_input(input: &[ResponseItem], full_input: &[ResponseItem]) -> Self {
        let index = input.split_last().and_then(|(item, before)| {
            let ResponseItem::Message { role, content, .. } = item else {
                return None;
            };
            (role == "user"
                && matches!(
                    content.as_slice(),
                    [ContentItem::InputAudio {
                        audio: AudioReference::Inline { .. }
                    }]
                ))
            .then_some(before.len())
        });
        Self {
            index,
            only_audio: !full_input
                .iter()
                .any(|item| item.audio_parts().next().is_some()),
            rejected: AtomicBool::new(false),
        }
    }

    pub fn rejected(&self) -> bool {
        self.rejected.load(Ordering::Relaxed)
    }

    pub(crate) fn http_rejection(&self, error: &ApiError) -> Option<ApiError> {
        let ApiError::Transport(TransportError::Http {
            status: StatusCode::BAD_REQUEST,
            body: Some(body),
            ..
        }) = error
        else {
            return None;
        };
        let body = serde_json::from_str::<Value>(body).ok()?;
        self.rejection(body.get("error")?)
    }

    pub(crate) fn rejection(&self, error: &Value) -> Option<ApiError> {
        let index = self.index?;
        if error.get("code")?.as_str()? != "invalid_value" {
            return None;
        }
        // A provider can name the entire input instead of the rejected part. In
        // that case require the same unambiguous audio error as an omitted path.
        let param = match error.get("param") {
            Some(Value::String(path)) if matches!(path.as_str(), "input" | "response.input") => {
                None
            }
            Some(Value::Array(path)) if matches!(path.as_slice(), [key] if key == "input") => None,
            param => param,
        };
        let matches = match param {
            Some(Value::String(path)) => {
                let path = path.strip_prefix("response.").unwrap_or(path);
                path.strip_prefix(&format!("input[{index}].content[0]"))
                    .or_else(|| path.strip_prefix(&format!("input.{index}.content.0")))
                    .is_some_and(|field| matches!(field, "" | ".type" | ".audio_url"))
            }
            Some(Value::Array(path)) => matches!(path.as_slice(),
                [input, position, content, part, field @ ..]
                    if input == "input" && position.as_u64() == u64::try_from(index).ok()
                        && content == "content" && part.as_u64() == Some(0)
                        && (field.is_empty() || matches!(field, [key] if key == "type" || key == "audio_url"))),
            None | Some(Value::Null) if self.only_audio => {
                let message = error.get("message")?.as_str()?.to_ascii_lowercase();
                // A list of supported values can mention audio while rejecting an image.
                let invalid = message
                    .split(" supported values")
                    .next()
                    .unwrap_or_default();
                let mut words = invalid.split(|c: char| !c.is_ascii_alphanumeric() && c != '_');
                let audio_input = words
                    .clone()
                    .any(|word| matches!(word, "input_audio" | "audio_url"));
                let unsupported = [
                    "not support",
                    "unsupported",
                    "doesn't support",
                    "not currently supported",
                ]
                .into_iter()
                .any(|phrase| invalid.contains(phrase));
                (audio_input && (unsupported || invalid.contains("invalid value")))
                    || (unsupported
                        && words.any(|word| word == "audio")
                        && !invalid.contains("output")
                        && !invalid.contains("format"))
            }
            _ => false,
        };
        if !matches {
            return None;
        }
        self.rejected.store(true, Ordering::Relaxed);
        Some(ApiError::InvalidRequest {
            message: "The provider rejected the Astra audio check (invalid_value).".to_owned(),
        })
    }
}
