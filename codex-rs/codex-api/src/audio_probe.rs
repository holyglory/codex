//! Classify only the isolated, empty-WAV check. Never interpret a user's audio
//! validation error as evidence about an account.
use crate::ApiError;
use crate::ResponsesObserver;
use crate::ResponsesOutcome;
use crate::TransportError;
use http::StatusCode;
use serde_json::Value;
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AudioProbeResult {
    TooShort,
    Unsupported,
}

#[derive(Default)]
pub struct AudioProbe(OnceLock<AudioProbeResult>);

impl ResponsesObserver for AudioProbe {
    fn observe(&self, _outcome: ResponsesOutcome) {}

    fn audio_probe(&self) -> Option<&Self> {
        Some(self)
    }
}

impl AudioProbe {
    pub fn result(&self) -> Option<AudioProbeResult> {
        self.0.get().copied()
    }

    pub(crate) fn http_rejection(&self, error: &ApiError) -> Option<ApiError> {
        let ApiError::Transport(TransportError::Http {
            status: StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY,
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
        let result = match error.get("code")?.as_str()? {
            "audio_too_short" => AudioProbeResult::TooShort,
            "unsupported_audio" | "unsupported_audio_input" | "audio_input_not_supported" => {
                AudioProbeResult::Unsupported
            }
            "invalid_value" | "unsupported_value" | "invalid_request_error" => {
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
                if !(audio_input && (unsupported || invalid.contains("invalid value"))
                    || unsupported
                        && words.any(|word| word == "audio")
                        && !invalid.contains("output")
                        && !invalid.contains("format"))
                {
                    return None;
                }
                AudioProbeResult::Unsupported
            }
            _ => return None,
        };
        let _ = self.0.set(result);
        Some(ApiError::InvalidRequest {
            message: "The provider responded to the Astra audio diagnostic.".to_owned(),
        })
    }
}
