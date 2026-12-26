use codex_http_client::Request;
use codex_http_client::RetryAfter;
use codex_http_client::TransportError;
use rand::Rng;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use crate::RequestTelemetry;
use crate::RetryWaitOutcome;

/// An endpoint may return an error to its caller before the next transport retry.
pub type RetryFilter = Arc<dyn Fn(&TransportError) -> bool + Send + Sync>;

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_attempts: u64,
    pub base_delay: Duration,
    pub retry_on: RetryOn,
}

#[derive(Debug, Clone)]
pub struct RetryOn {
    pub retry_429: bool,
    pub retry_5xx: bool,
    pub retry_transport: bool,
}

impl RetryOn {
    pub fn should_retry(&self, err: &TransportError, attempt: u64, max_attempts: u64) -> bool {
        if attempt >= max_attempts {
            return false;
        }
        match err {
            TransportError::Http { status, .. } => {
                (self.retry_429 && status.as_u16() == 429)
                    || (self.retry_5xx && status.is_server_error())
            }
            TransportError::Timeout
            | TransportError::Connection(_)
            | TransportError::Network(_) => self.retry_transport,
            TransportError::Build(_)
            | TransportError::RetryLimit
            | TransportError::Policy(_)
            | TransportError::ResponseTooLarge { .. } => false,
        }
    }
}

pub fn backoff(base: Duration, attempt: u64) -> Duration {
    if attempt == 0 {
        return base;
    }
    let exp = 2u64.saturating_pow(attempt as u32 - 1);
    let millis = base.as_millis() as u64;
    let raw = millis.saturating_mul(exp);
    let jitter: f64 = rand::rng().random_range(0.9..1.1);
    Duration::from_millis((raw as f64 * jitter) as u64)
}

/// Identifies a retry path and its associated trace-event layer.
#[derive(Debug, Clone, Copy)]
pub enum RetryOperation {
    HttpRequest,
    Sampling,
    LocalCompaction,
    RemoteCompactionV2,
}

/// Emits retry telemetry at the caller's source location without adding it to normal OTEL logs.
#[macro_export]
macro_rules! record_retry {
    ($attempt:expr, $delay:expr, $operation:expr $(,)?) => {{
        let (layer, operation) = match $operation {
            $crate::RetryOperation::HttpRequest => ("http", "request"),
            $crate::RetryOperation::Sampling => ("stream", "sampling"),
            $crate::RetryOperation::LocalCompaction => ("stream", "local_compaction"),
            $crate::RetryOperation::RemoteCompactionV2 => ("stream", "remote_compaction_v2"),
        };

        ::tracing::event!(
            target: "codex_otel.trace_safe",
            ::tracing::Level::TRACE,
            event.name = "codex.retry",
            retry.attempt = $attempt,
            retry.delay_ms = ($delay).as_millis() as u64,
            retry.layer = layer,
            retry.operation = operation,
        );
    }};
}

pub async fn run_with_retry<T, F, Fut>(
    policy: RetryPolicy,
    make_req: impl FnMut() -> Request,
    op: F,
) -> Result<T, TransportError>
where
    F: Fn(Request, u64) -> Fut,
    Fut: Future<Output = Result<T, TransportError>>,
{
    run_with_retry_and_telemetry(policy, make_req, op, /*telemetry*/ None).await
}

/// Runs the same retry policy while observing actual retry timer lifetimes.
pub async fn run_with_retry_and_telemetry<T, F, Fut>(
    policy: RetryPolicy,
    make_req: impl FnMut() -> Request,
    op: F,
    telemetry: Option<Arc<dyn RequestTelemetry>>,
) -> Result<T, TransportError>
where
    F: Fn(Request, u64) -> Fut,
    Fut: Future<Output = Result<T, TransportError>>,
{
    run_with_retry_and_filter(policy, make_req, op, telemetry, /*retry_filter*/ None).await
}

/// Runs the retry policy with telemetry and an optional endpoint policy veto.
/// Returning `false` from the filter surfaces the current error without waiting.
pub async fn run_with_retry_and_filter<T, F, Fut>(
    policy: RetryPolicy,
    mut make_req: impl FnMut() -> Request,
    op: F,
    telemetry: Option<Arc<dyn RequestTelemetry>>,
    retry_filter: Option<RetryFilter>,
) -> Result<T, TransportError>
where
    F: Fn(Request, u64) -> Fut,
    Fut: Future<Output = Result<T, TransportError>>,
{
    for attempt in 0..=policy.max_attempts {
        let req = make_req();
        match op(req, attempt).await {
            Ok(resp) => return Ok(resp),
            Err(err)
                if policy
                    .retry_on
                    .should_retry(&err, attempt, policy.max_attempts)
                    && retry_filter.as_ref().is_none_or(|filter| filter(&err)) =>
            {
                let retry_attempt = attempt + 1;
                let retry_after = err.retry_after();
                let delay = retry_after
                    .map(RetryAfter::remaining_delay)
                    .unwrap_or_else(|| backoff(policy.base_delay, retry_attempt));
                crate::record_retry!(retry_attempt, delay, RetryOperation::HttpRequest);
                let wait = RetryWait::start(telemetry.clone(), retry_attempt);
                if let Some(retry_after) = retry_after {
                    tokio::time::sleep_until(retry_after.deadline()).await;
                } else {
                    tokio::time::sleep(delay).await;
                }
                wait.finish();
            }
            Err(err) => return Err(err),
        }
    }
    Err(TransportError::RetryLimit)
}

struct RetryWait {
    telemetry: Option<Arc<dyn RequestTelemetry>>,
    attempt: u64,
    started: Instant,
}

impl RetryWait {
    fn start(telemetry: Option<Arc<dyn RequestTelemetry>>, attempt: u64) -> Self {
        if let Some(telemetry) = &telemetry {
            telemetry.on_retry_wait_started(attempt);
        }
        Self {
            telemetry,
            attempt,
            started: Instant::now(),
        }
    }

    fn finish(mut self) {
        if let Some(telemetry) = self.telemetry.take() {
            telemetry.on_retry_wait_finished(
                self.attempt,
                self.started.elapsed(),
                RetryWaitOutcome::Completed,
            );
        }
    }
}

impl Drop for RetryWait {
    fn drop(&mut self) {
        if let Some(telemetry) = &self.telemetry {
            telemetry.on_retry_wait_finished(
                self.attempt,
                self.started.elapsed(),
                RetryWaitOutcome::Cancelled,
            );
        }
    }
}
