//! Observe model capacity for the managed profile that actually sent each generation.

use super::ModelClient;
use crate::responses_metadata::CodexResponsesMetadata;
use crate::responses_metadata::CodexResponsesRequestKind;
use codex_account_registry::AccountId;
use codex_api::RequestTelemetry;
use codex_api::ResponsesOutcome;
use codex_api::ResponsesOutcomeObserver;
use codex_api::TransportError;
use codex_client::RetryPolicy;
use codex_http_client::RetryAfter;
use codex_login::CodexAuth;
use codex_login::ModelCapacityOutcome;
use codex_login::SharedProfileAuthRouter;
use codex_protocol::ThreadId;
use http::StatusCode;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use uuid::Uuid;

pub(super) struct ModelCapacityObserver {
    router: Arc<SharedProfileAuthRouter>,
    account_id: AccountId,
    thread_id: ThreadId,
    turn_id: String,
    request_id: Uuid,
    attempt: AtomicU64,
    model: String,
}

pub(super) enum StreamOrigin {
    Sse,
    Websocket,
}

pub(super) struct HttpCapacityTelemetry {
    pub(super) observer: Arc<ModelCapacityObserver>,
    pub(super) retry: RetryPolicy,
}

impl ModelClient {
    pub(super) fn model_capacity_observer(
        &self,
        auth: Option<&CodexAuth>,
        metadata: &CodexResponsesMetadata,
        model: &str,
    ) -> Option<Arc<ModelCapacityObserver>> {
        if !matches!(auth, Some(CodexAuth::Chatgpt(_)))
            || !matches!(metadata.request_kind, Some(CodexResponsesRequestKind::Turn))
            || self.state.session_source.is_internal()
            || crate::guardian::is_basic_session_source(&self.state.session_source)
        {
            return None;
        }
        Some(Arc::new(ModelCapacityObserver {
            router: self.model_capacity_router.clone()?,
            account_id: self._auth_lease.as_ref()?.account_id()?.clone(),
            thread_id: self.state.thread_id,
            turn_id: metadata.turn_id.clone()?,
            request_id: Uuid::now_v7(),
            attempt: AtomicU64::new(1),
            model: model.to_owned(),
        }))
    }
}

impl RequestTelemetry for HttpCapacityTelemetry {
    fn on_request(
        &self,
        attempt: u64,
        _status: Option<StatusCode>,
        error: Option<&TransportError>,
        _duration: Duration,
    ) {
        self.observer.attempt.store(attempt + 1, Ordering::Relaxed);
        // A successful HTTP handshake is followed by a separately observed stream outcome.
        if let Some(error) = error
            && let Some(outcome) = ResponsesOutcome::from_http_rejection(error)
        {
            self.observer.record(
                outcome,
                "http",
                "http_response",
                self.retry
                    .retry_on
                    .should_retry(error, attempt, self.retry.max_attempts),
            );
        }
    }
}

impl ModelCapacityObserver {
    pub(super) fn stream_observer(
        self: Arc<Self>,
        origin: StreamOrigin,
    ) -> ResponsesOutcomeObserver {
        Arc::new(move |outcome| {
            let (transport, origin) = match origin {
                StreamOrigin::Sse => ("http", "sse_event"),
                StreamOrigin::Websocket => ("websocket", "websocket_event"),
            };
            self.record(outcome, transport, origin, /*http_retry*/ false);
        })
    }

    fn record(
        &self,
        outcome: ResponsesOutcome,
        transport: &'static str,
        origin: &'static str,
        http_retry: bool,
    ) {
        let routing_outcome = match outcome {
            ResponsesOutcome::Other => ModelCapacityOutcome::Other,
            ResponsesOutcome::ServerOverloaded { .. } => ModelCapacityOutcome::AtCapacity,
        };
        let observation = self.router.record_model_capacity_outcome(
            self.thread_id,
            &self.account_id,
            routing_outcome,
            chrono::Utc::now().timestamp(),
        );
        let observation = observation.ok();
        if let ResponsesOutcome::ServerOverloaded {
            status,
            retry_after,
            provider_request_id,
        } = outcome
        {
            let retry_disposition = match (http_retry, retry_after) {
                (true, _) => "http_retry",
                (false, Some(_)) => "handed_to_sampling_retry_policy",
                (false, None) => "terminal_without_retry_advice",
            };
            tracing::info!(
                event.name = "codex.model_capacity_rejection",
                error.kind = "server_overloaded",
                route = "managed_chatgpt",
                api.path = codex_api::RESPONSES_PATH,
                transport,
                origin,
                model = self.model.as_str(),
                local_account_id = self.account_id.as_str(),
                thread_id = %self.thread_id,
                turn_id = self.turn_id.as_str(),
                request_id = %self.request_id,
                attempt = self.attempt.load(Ordering::Relaxed),
                http_status = status.map(|value| value.as_u16()),
                retry_after_ms = retry_after.map(RetryAfter::remaining_delay).map(|delay| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
                provider_request_id = provider_request_id.as_deref(),
                retry_disposition,
                consecutive = observation.as_ref().map(|value| value.consecutive),
                penalty_count = observation.as_ref().map(|value| value.penalty_count),
                penalty_applied = observation.as_ref().map(|value| value.penalty_applied),
                penalty_expires_at = observation.as_ref().and_then(|value| value.next_expiry_at),
                routing_observation_recorded = observation.is_some(),
                "Provider rejected a model request due to capacity"
            );
        }
    }
}
