//! Bound independent local-usage reads and share identical in-flight requests.
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use codex_app_server_protocol::JSONRPCErrorError;
use codex_app_server_protocol::LocalUsageSummaryParams;
use codex_app_server_protocol::LocalUsageSummaryResponse;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::future::WeakShared;
use serde_json::json;
use tokio::sync::Semaphore;

use crate::error_code::internal_error;

type ReadResult = Result<LocalUsageSummaryResponse, JSONRPCErrorError>;
type RequestKey = (PathBuf, Vec<u8>);

struct Admission {
    active: Arc<Semaphore>,
    admitted: Arc<Semaphore>,
    // Only active callers keep the shared future and cancellation guard alive.
    requests: Mutex<BTreeMap<RequestKey, WeakShared<BoxFuture<'static, ReadResult>>>>,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            active: Arc::new(Semaphore::new(2)),
            admitted: Arc::new(Semaphore::new(10)),
            requests: Mutex::new(BTreeMap::new()),
        }
    }
}

static HEADLINES: LazyLock<Arc<Admission>> = LazyLock::new(Arc::default);
static RICH: LazyLock<Arc<Admission>> = LazyLock::new(Arc::default);

pub(super) async fn summary(
    home: PathBuf,
    params: LocalUsageSummaryParams,
    until: Instant,
) -> ReadResult {
    let headline =
        !params.include_review && params.record_limit == 0 && params.operation_limit == 0;
    if !headline && Instant::now() >= until {
        return Err(unavailable("review_deadline_exceeded"));
    }
    let admission = Arc::clone(if headline { &HEADLINES } else { &RICH });
    let key = (
        home.clone(),
        serde_json::to_vec(&params).map_err(|_| unavailable("request_unavailable"))?,
    );
    let request = admission.read(key, move || {
        if headline {
            super::local_usage_headline::read(home, params)
        } else if codex_usage::review_worker::enabled() {
            // Every rich request prepares performance facts, including detail
            // pages. Keep the immutable reader and result cache in the child.
            codex_usage::review_worker::ReviewWorker::Local
                .request(&(home.into_os_string(), params), until)
                .map_err(|_| unavailable("review_worker_unavailable"))?
        } else {
            super::local_usage_processor::read(home, params)
        }
    });
    if headline {
        return request.await;
    }
    tokio::time::timeout_at(until.into(), request)
        .await
        .map_err(|_| unavailable("review_deadline_exceeded"))?
}

impl Admission {
    async fn read(
        self: Arc<Self>,
        key: RequestKey,
        read: impl FnOnce() -> ReadResult + Send + 'static,
    ) -> ReadResult {
        let shared = {
            let mut requests = self
                .requests
                .lock()
                .map_err(|_| unavailable("reader_unavailable"))?;
            // Bound the map to current reads. Never revive a cancelled request
            // or hand a completed result to a new caller with a newer snapshot.
            if let Some(pending) = requests.get(&key).and_then(WeakShared::upgrade)
                && pending.peek().is_none()
            {
                pending
            } else {
                requests.retain(|_, pending| {
                    pending.upgrade().is_some_and(|read| read.peek().is_none())
                });
                let admitted = Arc::clone(&self.admitted)
                    .try_acquire_owned()
                    .map_err(|_| unavailable("reader_busy"))?;
                let active = Arc::clone(&self.active);
                let pending = async move {
                    // The timeout covers queueing only. The blocking worker
                    // owns both permits until the interrupted scan has stopped.
                    let active =
                        tokio::time::timeout(Duration::from_secs(5), active.acquire_owned())
                            .await
                            .ok()
                            .and_then(Result::ok)
                            .ok_or_else(|| unavailable("reader_busy"))?;
                    let (_cancel, worker) = codex_usage::cancellable_read(move || {
                        let _permits = (active, admitted);
                        read()
                    });
                    tokio::task::spawn_blocking(worker)
                        .await
                        .ok()
                        .flatten()
                        .ok_or_else(|| unavailable("reader_unavailable"))?
                }
                .boxed()
                .shared();
                let weak = pending
                    .downgrade()
                    .ok_or_else(|| unavailable("reader_unavailable"))?;
                requests.insert(key, weak);
                pending
            }
        };
        shared.await
    }
}

fn unavailable(reason: &str) -> JSONRPCErrorError {
    let mut error = internal_error("local usage reader unavailable");
    error.data = Some(
        json!({"source":"usage-v2","coverage":"unavailable","reason":reason,"retryable":true}),
    );
    error
}

#[cfg(test)]
#[path = "local_usage_admission_tests.rs"]
mod tests;
