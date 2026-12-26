//! Observe model capacity for the managed profile that actually sent each generation.

use super::ModelClient;
use crate::config::AccountRoutingConfig;
use crate::responses_metadata::CodexResponsesMetadata;
use crate::responses_metadata::CodexResponsesRequestKind;
use crate::session::astra_buffering::AstraBufferingHistory;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::AccountId;
use codex_account_registry::BufferingResult;
use codex_analytics::CompactionPhase;
use codex_analytics::CompactionTrigger;
use codex_api::AstraBuffering;
use codex_api::RequestTelemetry;
use codex_api::ResponsesObserver;
use codex_api::ResponsesOutcome;
use codex_api::TransportError;
use codex_client::RetryPolicy;
use codex_http_client::RetryAfter;
use codex_login::CodexAuth;
use codex_login::ModelCapacityOutcome;
use codex_login::SharedProfileAuthRouter;
use codex_protocol::ThreadId;
use http::StatusCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use uuid::Uuid;

/// Only required foreground compaction may affect the chat's account route.
pub(crate) struct ForegroundCompactionCapacity;

fn supports_capacity_failover(
    kind: Option<CodexResponsesRequestKind>,
    store: &codex_extension_api::ExtensionData,
) -> bool {
    match kind {
        Some(CodexResponsesRequestKind::Turn) => true,
        Some(CodexResponsesRequestKind::Compaction(compaction)) => {
            store.get::<ForegroundCompactionCapacity>().is_some()
                && matches!(compaction.trigger(), CompactionTrigger::Auto)
                && matches!(
                    compaction.phase(),
                    CompactionPhase::PreTurn | CompactionPhase::MidTurn | CompactionPhase::PostTurn
                )
        }
        Some(CodexResponsesRequestKind::Prewarm | CodexResponsesRequestKind::Memory) | None => {
            false
        }
    }
}

/// A signal shared by the transport and retry policy for one dispatch only.
#[derive(Default)]
pub(crate) struct CapacityFailover(AtomicBool);

impl CapacityFailover {
    pub(crate) fn observe(&self, delay: Option<Duration>, threshold: Duration) {
        self.0.store(
            delay.is_some_and(|delay| delay > threshold),
            Ordering::Relaxed,
        );
    }

    pub(crate) fn reached_threshold(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    pub(crate) fn reset(&self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

pub(super) struct AccountHealth {
    store: AccountHealthStore,
    config: AccountRoutingConfig,
}

impl std::fmt::Debug for AccountHealth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountHealth")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

pub(super) struct ModelCapacityObserver {
    failover: Arc<CapacityFailover>,
    can_switch: bool,
    router: Option<Arc<SharedProfileAuthRouter>>,
    health: Option<Arc<AccountHealth>>,
    account_id: AccountId,
    thread_id: ThreadId,
    turn_id: Option<String>,
    request_id: Uuid,
    /// Zero before dispatch and after an attempt has been accounted for.
    attempt: AtomicU64,
    http_retry: Option<RetryPolicy>,
    model: String,
    astra_buffering: Option<Arc<AstraBuffering>>,
}

impl ModelClient {
    pub(crate) fn with_account_health(
        mut self,
        codex_home: &std::path::Path,
        config: &AccountRoutingConfig,
    ) -> Self {
        self.account_health = Some(Arc::new(AccountHealth {
            store: AccountHealthStore::new(codex_home).with_overload_threshold(
                Duration::from_secs(config.overload_retry_threshold_seconds),
            ),
            config: *config,
        }));
        self
    }

    pub(super) fn model_capacity_observer(
        &self,
        auth: Option<&CodexAuth>,
        metadata: &CodexResponsesMetadata,
        model: &str,
        http_retry: Option<RetryPolicy>,
    ) -> Option<Arc<ModelCapacityObserver>> {
        if !matches!(auth, Some(CodexAuth::Chatgpt(_)))
            || matches!(
                metadata.request_kind,
                Some(CodexResponsesRequestKind::Prewarm)
            )
        {
            return None;
        }
        let account_id = self._auth_lease.as_ref()?.account_id()?.clone();
        let store = metadata.request_store();
        // Long overloads affect this account even on manual or background work.
        // Only a foreground request can transfer the chat to another account.
        let router = self.model_capacity_router.clone();
        let can_switch = router.is_some()
            && supports_capacity_failover(metadata.request_kind, &store)
            && !self.state.session_source.is_internal()
            && !crate::guardian::is_basic_session_source(&self.state.session_source)
            && metadata.turn_id.is_some();
        let failover = Arc::new(CapacityFailover::default());
        if can_switch {
            store.insert_arc(Arc::clone(&failover));
        }
        store.remove::<AstraBuffering>();
        let astra_buffering = if can_switch
            && model == "gpt-6.3-astra"
            && matches!(metadata.request_kind, Some(CodexResponsesRequestKind::Turn))
            && self.uses_codex_backend(auth)
            && let Some(history) = store.get::<AstraBufferingHistory>()
        {
            let check = Arc::new(match history.as_ref() {
                AstraBufferingHistory::Unconfirmed => AstraBuffering::default(),
                AstraBufferingHistory::PendingPersistence | AstraBufferingHistory::Confirmed => {
                    AstraBuffering::required()
                }
            });
            store.insert_arc(Arc::clone(&check));
            Some(check)
        } else {
            None
        };
        Some(Arc::new(ModelCapacityObserver {
            failover,
            can_switch,
            router,
            health: self.account_health.clone(),
            account_id,
            thread_id: self.state.thread_id,
            turn_id: metadata.turn_id.clone(),
            request_id: Uuid::now_v7(),
            attempt: AtomicU64::new(0),
            http_retry,
            model: model.to_owned(),
            astra_buffering,
        }))
    }
}

impl RequestTelemetry for ModelCapacityObserver {
    fn on_request_start(&self, attempt: u64) {
        self.attempt.store(attempt + 1, Ordering::Relaxed);
    }

    fn on_request(
        &self,
        attempt: u64,
        _status: Option<StatusCode>,
        error: Option<&TransportError>,
        _duration: Duration,
    ) {
        // HTTP failures, including transport errors, finish here. A successful
        // handshake belongs to the stream and must not count as a second request.
        if let Some(error) = error {
            let retry = self.http_retry.as_ref().is_some_and(|policy| {
                policy
                    .retry_on
                    .should_retry(error, attempt, policy.max_attempts)
            });
            self.record(
                ResponsesOutcome::from_http_rejection(error).unwrap_or(ResponsesOutcome::Other),
                "http",
                "http_response",
                retry,
            );
        }
    }

    fn on_request_cancelled(&self, _attempt: u64, _duration: Duration) {
        self.record(
            ResponsesOutcome::Other,
            "transport",
            "cancelled",
            /*http_retry*/ false,
        );
    }
}

impl ResponsesObserver for ModelCapacityObserver {
    fn observe(&self, outcome: ResponsesOutcome) {
        let (transport, origin) = if self.http_retry.is_some() {
            ("http", "sse_event")
        } else {
            ("websocket", "websocket_event")
        };
        self.record(outcome, transport, origin, /*http_retry*/ false);
    }

    fn astra_buffering(&self) -> Option<&AstraBuffering> {
        self.astra_buffering.as_deref()
    }
}

impl Drop for ModelCapacityObserver {
    fn drop(&mut self) {
        // Interrupted streams, failed WebSocket sends, and EOF can lack a final
        // provider event. Only an actually dispatched, still-open attempt counts.
        self.observe(ResponsesOutcome::Other);
    }
}

impl ModelCapacityObserver {
    pub(super) fn http_retry_filter(&self) -> codex_client::RetryFilter {
        let signal = Arc::clone(&self.failover);
        Arc::new(move |_| !signal.reached_threshold())
    }

    fn record(
        &self,
        outcome: ResponsesOutcome,
        transport: &'static str,
        origin: &'static str,
        http_retry: bool,
    ) {
        let attempt = self.attempt.swap(0, Ordering::Relaxed);
        if attempt == 0 {
            return;
        }
        let now = chrono::Utc::now().timestamp();
        let overload = match &outcome {
            ResponsesOutcome::Other => None,
            ResponsesOutcome::ServerOverloaded { retry_after, .. } => {
                Some(retry_after.map(RetryAfter::original_delay))
            }
        };
        let buffering = self.astra_buffering.as_ref().and_then(|check| {
            if check.rejected() {
                Some(BufferingResult::Rejected)
            } else if check.confirmed() {
                Some(BufferingResult::Present)
            } else if check.completed() {
                Some(BufferingResult::Missing)
            } else {
                None
            }
        });
        if let Some(health) = &self.health
            && let Err(error) =
                health
                    .store
                    .record_request(&self.account_id, now, overload, buffering)
        {
            tracing::warn!(kind = ?error.kind(), "Could not record account request statistics");
        }
        let (
            Some(router),
            ResponsesOutcome::ServerOverloaded {
                status,
                retry_after,
                provider_request_id,
            },
        ) = (&self.router, outcome)
        else {
            return;
        };
        let config = self
            .health
            .as_ref()
            .map(|health| health.config)
            .unwrap_or_default();
        self.failover.observe(
            overload.flatten(),
            Duration::from_secs(config.overload_retry_threshold_seconds),
        );
        let long = self.failover.reached_threshold();
        let http_retry = http_retry && !long;
        let routing_outcome = if long {
            ModelCapacityOutcome::LongOverload {
                penalty_seconds: config.overload_penalty_seconds,
            }
        } else {
            ModelCapacityOutcome::AtCapacity
        };
        let observation = router
            .record_model_capacity_outcome(&self.account_id, routing_outcome, now)
            .ok();
        let retry_disposition = match (http_retry, retry_after) {
            _ if long && self.can_switch => "switch_account",
            _ if long => "penalize_account",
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
            turn_id = self.turn_id.as_deref(),
            request_id = %self.request_id,
            attempt,
            http_status = status.map(|value| value.as_u16()),
            retry_after_ms = retry_after.map(RetryAfter::original_delay).map(|delay| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
            provider_request_id = provider_request_id.as_deref(),
            retry_disposition,
            penalty_count = observation.as_ref().map(|value| value.penalty_count),
            penalty_applied = observation.as_ref().map(|value| value.penalty_applied),
            penalty_expires_at = observation.as_ref().and_then(|value| value.next_expiry_at),
            routing_observation_recorded = observation.is_some(),
            "Provider rejected a model request due to capacity"
        );
    }
}

#[cfg(test)]
#[path = "client_model_capacity_tests.rs"]
mod tests;
