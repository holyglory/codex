//! Content-free terminal outcomes from actual Responses requests.

use crate::AudioProbe;
use crate::error::ApiError;
use crate::error::SERVER_OVERLOADED_CODE;
use codex_client::TransportError;
use codex_http_client::RetryAfter;
use http::HeaderMap;
use http::StatusCode;
use serde_json::Value;
use std::sync::Arc;

/// A provider reply, excluding handshakes, local errors, and transport failures.
#[derive(Debug)]
pub enum ResponsesOutcome {
    Other,
    ServerOverloaded {
        status: Option<StatusCode>,
        retry_after: Option<RetryAfter>,
        provider_request_id: Option<String>,
    },
}

/// Observes one generation without exposing request or response content.
/// Plain callbacks observe outcomes. A request-aware observer can additionally
/// identify the injected audio before the transport drops structured error fields.
pub trait ResponsesObserver: Send + Sync {
    fn observe(&self, outcome: ResponsesOutcome);

    fn audio_probe(&self) -> Option<&AudioProbe> {
        None
    }

    fn astra_buffering(&self) -> Option<&crate::AstraBuffering> {
        None
    }
}

impl<F: Fn(ResponsesOutcome) + Send + Sync> ResponsesObserver for F {
    fn observe(&self, outcome: ResponsesOutcome) {
        self(outcome);
    }
}

pub type ResponsesOutcomeObserver = Arc<dyn ResponsesObserver>;

impl ResponsesOutcome {
    /// Classifies an HTTP rejection before any underlying transport retry takes place.
    pub fn from_http_rejection(error: &TransportError) -> Option<Self> {
        let TransportError::Http {
            status,
            headers,
            body,
            retry_after,
            ..
        } = error
        else {
            return None;
        };
        if *status == StatusCode::SERVICE_UNAVAILABLE
            && let Some(body) = body
            && let Ok(body) = serde_json::from_str::<Value>(body)
            && body["error"]["code"].as_str() == Some(SERVER_OVERLOADED_CODE)
        {
            return Some(Self::ServerOverloaded {
                status: Some(*status),
                retry_after: *retry_after,
                provider_request_id: headers.as_ref().and_then(request_id_from_headers),
            });
        }
        Some(Self::Other)
    }

    pub(crate) fn from_stream_failure(
        error: &ApiError,
        status: Option<StatusCode>,
        provider_request_id: Option<String>,
    ) -> Self {
        match error {
            ApiError::ServerOverloaded { retry_after } => Self::ServerOverloaded {
                status,
                retry_after: *retry_after,
                provider_request_id,
            },
            ApiError::Transport(error) => match Self::from_http_rejection(error) {
                Some(Self::ServerOverloaded {
                    status,
                    retry_after,
                    provider_request_id: header_request_id,
                }) => Self::ServerOverloaded {
                    status,
                    retry_after,
                    provider_request_id: header_request_id.or(provider_request_id),
                },
                _ => Self::Other,
            },
            _ => Self::Other,
        }
    }
}

const REQUEST_ID_HEADERS: [&str; 2] = ["x-request-id", "x-oai-request-id"];

pub(crate) fn request_id_from_headers(headers: &HeaderMap) -> Option<String> {
    REQUEST_ID_HEADERS.iter().find_map(|name| {
        let value = headers.get(*name)?.to_str().ok()?;
        safe_request_id(value)
    })
}

pub(crate) fn request_id_from_event_headers(headers: &Value) -> Option<String> {
    let headers = headers.as_object()?;
    REQUEST_ID_HEADERS.iter().find_map(|name| {
        headers.iter().find_map(|(key, value)| {
            if key.eq_ignore_ascii_case(name) {
                value.as_str().and_then(safe_request_id)
            } else {
                None
            }
        })
    })
}

fn safe_request_id(value: &str) -> Option<String> {
    const MAX_REQUEST_ID_BYTES: usize = 128;
    (value.len() <= MAX_REQUEST_ID_BYTES
        && (value.starts_with("req_")
            || value.starts_with("req-")
            || uuid::Uuid::try_parse(value).is_ok())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')))
    .then(|| value.to_owned())
}
