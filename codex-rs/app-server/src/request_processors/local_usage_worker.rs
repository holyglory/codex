//! Private child entry shared by the standalone server and embedded hosts.
use codex_app_server_protocol::LocalUsageSummaryParams;
use codex_usage::review_worker::ReviewWorker;
use std::ffi::OsString;

/// Dispatch before the application runtime is built. Only a local RPC child
/// needs an executor, for the existing idle reader lease expiry timer.
pub fn dispatch_usage_worker() {
    let timer = std::cell::OnceCell::new();
    codex_usage::review_worker::dispatch(|worker, request| match worker {
        ReviewWorker::Tool => codex_core::run_usage_review(request),
        ReviewWorker::Local => {
            let runtime = timer.get_or_init(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_time()
                    .build()
            });
            let _entered = runtime.as_ref().map_err(std::io::Error::kind)?.enter();
            let (home, params): (OsString, LocalUsageSummaryParams) =
                serde_json::from_slice(request)?;
            let response = super::validate(&params)
                .and_then(|()| super::read(home.into(), params));
            Ok(serde_json::to_vec(&response)?)
        }
    });
}
