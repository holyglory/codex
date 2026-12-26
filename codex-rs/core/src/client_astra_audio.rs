//! An isolated, non-stored request validates the managed account without putting
//! any diagnostic content, conversation identifiers, or tools on a chat request.
use crate::config::Config;
use crate::context::AstraAudioProbe;
use crate::context::ContextualUserFragment;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::AccountId;
use codex_api::ApiError;
use codex_api::AudioProbe;
use codex_api::AudioProbeResult;
use codex_api::Compression;
use codex_api::RequestTelemetry;
use codex_api::ResponseEvent;
use codex_api::ResponsesClient;
use codex_api::ResponsesOutcome;
use codex_api::TransportError;
use codex_http_client::RetryAfter;
use codex_login::AccountLease;
use codex_login::CodexAuth;
use futures::StreamExt;
use http::StatusCode;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AstraWavDiagnostic {
    Passed,
    Failed,
    Overloaded(Option<Duration>),
    Inconclusive,
    Ineligible,
}

pub(crate) fn astra_wav_eligible(config: &Config, lease: &AccountLease, model: &str) -> bool {
    model == "gpt-6.3-astra"
        && config.account_routing.wav_diagnostic
        && config.model_provider.is_openai()
        && codex_model_provider::provider_uses_first_party_auth_path(&config.model_provider)
        && !crate::router_external_auth_state(config).header_or_host
        && matches!(
            lease.auth_manager().auth_cached(),
            Some(CodexAuth::Chatgpt(_))
        )
}

// The diagnostic makes at most one HTTP attempt. Count it from actual dispatch
// even when the caller times out before a response arrives. Setup is excluded.
#[derive(Default)]
struct ProbeDispatch(AtomicBool);

impl RequestTelemetry for ProbeDispatch {
    fn on_dispatch(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    fn on_request(
        &self,
        _attempt: u64,
        _status: Option<StatusCode>,
        _error: Option<&TransportError>,
        _duration: Duration,
    ) {
    }
}

struct ProbeObservation<'a> {
    dispatched: Arc<ProbeDispatch>,
    account: &'a AccountId,
    store: &'a AccountHealthStore,
    overload: Option<Option<Duration>>,
}

impl Drop for ProbeObservation<'_> {
    fn drop(&mut self) {
        if self.dispatched.0.load(Ordering::Relaxed)
            && let Err(error) = self.store.record_diagnostic_request(
                self.account,
                chrono::Utc::now().timestamp(),
                self.overload,
            )
        {
            tracing::warn!(kind = ?error.kind(), "Could not record diagnostic request statistics");
        }
    }
}

pub(crate) async fn astra_wav_diagnostic(
    config: &Config,
    lease: &AccountLease,
    model: &str,
    store: &AccountHealthStore,
) -> AstraWavDiagnostic {
    use AstraWavDiagnostic::*;
    if !astra_wav_eligible(config, lease, model) {
        return Ineligible;
    }

    let provider = codex_model_provider::create_model_provider(
        config.model_provider.clone(),
        Some(Arc::clone(lease.auth_manager())),
    );
    let Ok(mut setup) = codex_model_provider::resolve_request(
        provider.as_ref(),
        /*scope*/ None,
        Some(&config.workspace_routing_context()),
        config.http_client_factory(),
    )
    .await
    else {
        return Inconclusive;
    };
    if !matches!(setup.auth.as_ref(), Some(CodexAuth::Chatgpt(_)))
        || setup
            .auth_owner
            .as_ref()
            .is_some_and(|owner| !owner.is_current())
    {
        return Inconclusive;
    }
    let Ok(transport) = setup.http_transport("/responses") else {
        return Inconclusive;
    };
    // A diagnostic has its own schedule. Never sleep through an overload or retry it here.
    let mut observation = ProbeObservation {
        dispatched: Arc::new(ProbeDispatch::default()),
        account: lease.account_id(),
        store,
        overload: None,
    };
    setup.api_provider.retry.max_attempts = 0;
    let probe = Arc::new(AudioProbe::default());
    let client = ResponsesClient::new(transport, setup.api_provider, setup.api_auth)
        .with_telemetry(Some(observation.dispatched.clone()), /*sse*/ None)
        .with_outcome_observer(Some(probe.clone()));
    let body = json!({
        "model": model,
        "stream": true,
        "store": false,
        "input": [{"type": "message", "role": "user", "content": [
            {"type": "input_text", "text": "Reply OK."},
            AstraAudioProbe.body()
        ]}]
    });
    let result = async {
        let mut stream = client
            .stream(
                body,
                http::HeaderMap::new(),
                Compression::None,
                /*turn_state*/ None,
            )
            .await?;
        while let Some(event) = stream.next().await {
            if matches!(event?, ResponseEvent::Completed { .. }) {
                // Successful generation accepted a zero-sample recording.
                return Ok(Failed);
            }
        }
        Ok::<_, ApiError>(Inconclusive)
    }
    .await;
    let diagnostic = match (probe.result(), result) {
        (Some(AudioProbeResult::TooShort), _) => Passed,
        (Some(AudioProbeResult::Unsupported), _) => Failed,
        (None, Ok(result)) => result,
        (None, Err(ApiError::ServerOverloaded { retry_after })) => {
            Overloaded(retry_after.map(RetryAfter::original_delay))
        }
        (None, Err(ApiError::Transport(error))) => {
            match ResponsesOutcome::from_http_rejection(&error) {
                Some(ResponsesOutcome::ServerOverloaded { retry_after, .. }) => {
                    Overloaded(retry_after.map(RetryAfter::original_delay))
                }
                _ => Inconclusive,
            }
        }
        (None, Err(_)) => Inconclusive,
    };
    if let Overloaded(advice) = diagnostic {
        observation.overload = Some(advice);
    }
    diagnostic
}
