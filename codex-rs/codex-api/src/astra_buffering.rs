//! A single managed generation's marker, separate from the provider's buffering treatment.
use crate::ApiError;
use crate::ResponseEvent;
use crate::safety_buffering::X_CODEX_SAFETY_BUFFERING_ENABLED_HEADER;
use http::HeaderMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

#[derive(Default)]
pub struct AstraBuffering {
    required: bool,
    enabled: AtomicBool,
    confirmed: AtomicBool,
    completed: AtomicBool,
    rejected: AtomicBool,
}

impl AstraBuffering {
    pub fn required() -> Self {
        Self {
            required: true,
            ..Self::default()
        }
    }

    pub fn confirmed(&self) -> bool {
        self.confirmed.load(Ordering::Relaxed)
    }

    pub fn completed(&self) -> bool {
        self.completed.load(Ordering::Relaxed)
    }

    pub fn rejected(&self) -> bool {
        self.rejected.load(Ordering::Relaxed)
    }

    pub(crate) fn observe_headers(&self, headers: &HeaderMap) {
        if let Some(value) = headers.get(X_CODEX_SAFETY_BUFFERING_ENABLED_HEADER) {
            let enabled = value
                .to_str()
                .is_ok_and(|value| value.trim().eq_ignore_ascii_case("true"));
            self.enabled.store(enabled, Ordering::Relaxed);
        }
    }

    pub(crate) fn check(&self, event: &ResponseEvent) -> Result<(), ApiError> {
        // A creation acknowledgement can precede both WebSocket metadata and
        // a provider failure. Wait until the first decoded output or completion.
        if matches!(event, ResponseEvent::Created { .. }) {
            return Ok(());
        }
        let enabled = self.enabled.load(Ordering::Relaxed);
        if self.required && !enabled {
            self.rejected.store(true, Ordering::Relaxed);
            return Err(ApiError::InvalidRequest {
                message: "The provider did not confirm safety buffering for this Astra response."
                    .to_owned(),
            });
        }
        if matches!(event, ResponseEvent::Completed { .. }) {
            self.confirmed.store(enabled, Ordering::Relaxed);
            self.completed.store(true, Ordering::Relaxed);
        }
        Ok(())
    }
}
