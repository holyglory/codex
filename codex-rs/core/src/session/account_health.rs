//! One serving process samples each profile at a time. Diagnostics have a
//! separate lease so a foreground first use can race startup without probing twice.
use super::Session;
use super::account_routing::AdmissionWait;
use super::account_routing::TurnAuth;
use super::turn_context::TurnContext;
use super::turn_context::TurnContextBuildMode;
use crate::client::AstraWavDiagnostic;
use crate::client::astra_wav_diagnostic;
use crate::client::astra_wav_eligible;
use crate::config::Config;
use chrono::Utc;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::AccountId;
use codex_account_registry::RegistryStore;
use codex_account_registry::WavResult;
use codex_login::AccountLease;
use codex_login::AuthManagerLease;
use codex_login::ModelCapacityOutcome;
use codex_login::SharedProfileAuthRouter;
use codex_protocol::auth::AuthMode;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result;
use futures::StreamExt;
use rand::Rng;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

const ASTRA: &str = "gpt-6.3-astra";
const SAMPLE_INTERVAL: Duration = Duration::from_secs(60);
const CHECK_TIMEOUT: Duration = Duration::from_secs(20);

// Weekly history keeps the first observation per UTC minute. Start at :20 so
// the quota client's ten-second timeout leaves ample room before the boundary.
// Recompute after each batch, skipping elapsed slots instead of catching up.
fn next_sample_delay(started_minute: i64, now_ms: i64) -> Duration {
    const MINUTE_MS: i64 = 60_000;
    const PHASE_MS: i64 = 20_000;
    let offset = now_ms.rem_euclid(MINUTE_MS);
    let target = if now_ms.div_euclid(MINUTE_MS) == started_minute || offset >= PHASE_MS {
        MINUTE_MS + PHASE_MS
    } else {
        PHASE_MS
    };
    Duration::from_millis((target - offset) as u64)
}

#[derive(Clone, Copy)]
struct QuotaSample {
    minute: i64,
    completed: Instant,
}

impl QuotaSample {
    fn observed(at: i64) -> Self {
        Self {
            minute: at.div_euclid(60),
            completed: Instant::now(),
        }
    }

    fn covers(self, minute: i64) -> bool {
        // A wall-clock correction must not indefinitely suppress fresh probes.
        self.minute == minute && self.completed.elapsed() < SAMPLE_INTERVAL
    }
}

/// Run until server shutdown. Keep only the sampler locks across ticks, never
/// account leases. Each client with a process pin can sample just that account.
pub async fn run_account_health_monitor(config: Arc<Config>, router: SharedProfileAuthRouter) {
    if crate::router_external_auth_state(&config).header_or_host {
        return;
    }
    let home = config.codex_home.as_path();
    let health = AccountHealthStore::new(home);
    let router = router.for_model(ASTRA);
    let (refresh, mut ready) = tokio::sync::watch::channel(Vec::<AccountId>::new());
    let sample = async {
        let mut owned = HashMap::new();
        let mut previous_minute = None;
        loop {
            if let Some(started) = previous_minute {
                tokio::time::sleep(next_sample_delay(started, Utc::now().timestamp_millis())).await;
            }
            let minute = Utc::now().timestamp().div_euclid(60);
            previous_minute = Some(minute);
            let Ok(Some(profiles)) = router.router_if_configured().await else {
                owned.clear();
                refresh.send_replace(Vec::new());
                continue;
            };
            let Ok(registry) = RegistryStore::new(home).read() else {
                continue;
            };
            let pin = profiles.process_pin_account_id();
            let targets = registry
                .accounts
                .into_iter()
                .filter(|a| {
                    a.enabled
                        && a.auth_mode == AuthMode::Chatgpt
                        && pin.as_ref().is_none_or(|id| id == &a.id)
                })
                .map(|a| a.id)
                .collect::<HashSet<_>>();
            owned.retain(|id, _| targets.contains(id));
            for id in targets {
                if let Entry::Vacant(entry) = owned.entry(id) {
                    match health.try_claim_sampler(entry.key()) {
                        Ok(Some(lock)) => {
                            entry.insert((lock, None::<QuotaSample>));
                        }
                        Ok(None) => {}
                        Err(_) => tracing::warn!("Could not acquire the account usage sampler"),
                    }
                }
            }
            let profiles = &profiles;
            let router = &router;
            let config = config.as_ref();
            // Startup replies can straddle a boundary. Only skip the profiles
            // whose own successful probe already landed in this minute.
            owned = futures::stream::iter(owned)
                .map(|(id, (lock, mut last))| async move {
                    if !last.is_some_and(|sample| sample.covers(minute))
                        && let Ok(lease) = profiles.lease_for_account(&id).await
                    {
                        last = refresh_quota(config, router, lease).await;
                    }
                    (id, (lock, last))
                })
                .buffer_unordered(16)
                .collect()
                .await;
            refresh.send_replace(owned.keys().cloned().collect());
        }
    };
    // A diagnostic deadline can fall anywhere between minute samples.
    let diagnose = async {
        loop {
            let ids = ready.borrow_and_update().clone();
            let due = dispatch_diagnostics(&config, &router, &health, ids).await;
            let delay = due
                .map(|at| {
                    Duration::from_millis(
                        at.saturating_sub(Utc::now().timestamp_millis()).max(1) as u64
                    )
                })
                .unwrap_or(SAMPLE_INTERVAL);
            tokio::select! {
                _ = ready.changed() => {},
                _ = tokio::time::sleep(delay) => {},
            }
        }
    };
    tokio::select! {
        _ = sample => {},
        _ = diagnose => {},
    }
}

async fn refresh_quota(
    config: &Config,
    router: &SharedProfileAuthRouter,
    lease: AccountLease,
) -> Option<QuotaSample> {
    let id = lease.account_id().clone();
    let limits = codex_backend_client::fetch_profile_rate_limits(
        AuthManagerLease::profile(lease),
        config.chatgpt_base_url.clone(),
        config.http_client_factory(),
    )
    .await?;
    let observed_at = Utc::now().timestamp();
    let sample = QuotaSample::observed(observed_at);
    let _ = router.record_rate_limits(id, observed_at, limits);
    Some(sample)
}

async fn dispatch_diagnostics(
    config: &Config,
    router: &SharedProfileAuthRouter,
    health: &AccountHealthStore,
    ids: Vec<AccountId>,
) -> Option<i64> {
    if ids.is_empty() || !config.account_routing.wav_diagnostic {
        return None;
    }
    let home = config.codex_home.as_path();
    let profiles = router.router_if_configured().await.ok()??;
    let active = codex_login::active_account_turns(home).ok()?;
    let now = Utc::now().timestamp_millis();
    let mut next = None;
    let mut ready = Vec::new();
    for id in ids {
        if !router.has_available_quota(&id, now.div_euclid(1000)) {
            continue;
        }
        let Ok(state) = health.diagnostic_state(&id, now.div_euclid(1000)) else {
            continue;
        };
        if state.diagnostic_in_flight {
            continue;
        }
        if let Some(at) = state.next_diagnostic_at_ms.filter(|at| *at > now) {
            next = Some(next.map_or(at, |prior: i64| prior.min(at)));
            continue;
        }
        let running = active.contains_key(&id);
        if running || !state.initial_check_completed {
            ready.push((id, running));
        }
    }
    let profiles = &profiles;
    futures::stream::iter(ready)
        .for_each_concurrent(16, |(id, running)| async move {
            if !matches!(router.account_penalized(&id), Ok(false)) {
                return;
            }
            let Ok(lease) = profiles.lease_for_account(&id).await else {
                return;
            };
            if astra_wav_eligible(config, &lease, ASTRA)
                && run_diagnostic(config, router, &lease, running)
                    .await
                    .is_err()
            {
                tracing::warn!("Could not persist an account diagnostic");
            }
        })
        .await;
    next
}

// Normal cancellation releases this reservation immediately. A bounded lease
// in the store handles a process crash without relying on Drop.
struct DiagnosticReservation<'a> {
    health: &'a AccountHealthStore,
    account: &'a AccountId,
    finished: bool,
}

impl Drop for DiagnosticReservation<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.health.cancel_diagnostic(self.account);
        }
    }
}

async fn run_diagnostic(
    config: &Config,
    router: &SharedProfileAuthRouter,
    lease: &AccountLease,
    active: bool,
) -> io::Result<()> {
    let health = AccountHealthStore::new(config.codex_home.as_path()).with_overload_threshold(
        Duration::from_secs(config.account_routing.overload_retry_threshold_seconds),
    );
    let account = lease.account_id();
    if !health.claim_diagnostic(account, Utc::now().timestamp_millis(), active)? {
        return Ok(());
    }
    let mut reservation = DiagnosticReservation {
        health: &health,
        account,
        finished: false,
    };
    let response = tokio::time::timeout(
        CHECK_TIMEOUT,
        astra_wav_diagnostic(config, lease, ASTRA, &health),
    )
    .await
    .unwrap_or(AstraWavDiagnostic::Inconclusive);
    let observed = Utc::now();
    let now = observed.timestamp();
    let policy = config.account_routing;
    let (result, penalty, delay) = match response {
        AstraWavDiagnostic::Passed => {
            let jitter = Duration::from_millis(rand::rng().random_range(0..600_000));
            (
                WavResult::Passed,
                None,
                Duration::from_secs(15 * 60) + jitter,
            )
        }
        AstraWavDiagnostic::Failed => (
            WavResult::Failed,
            Some(ModelCapacityOutcome::AudioProbeRejected),
            Duration::from_secs(12 * 60 * 60),
        ),
        AstraWavDiagnostic::Overloaded(hint) => {
            let long = hint.is_some_and(|delay| {
                delay > Duration::from_secs(policy.overload_retry_threshold_seconds)
            });
            if long {
                (
                    WavResult::Inconclusive,
                    Some(ModelCapacityOutcome::LongOverload {
                        penalty_seconds: policy.overload_penalty_seconds,
                    }),
                    Duration::from_secs(policy.overload_penalty_seconds),
                )
            } else {
                (
                    WavResult::Inconclusive,
                    None,
                    hint.unwrap_or_default().max(SAMPLE_INTERVAL),
                )
            }
        }
        AstraWavDiagnostic::Inconclusive => (WavResult::Inconclusive, None, SAMPLE_INTERVAL),
        AstraWavDiagnostic::Ineligible => return Ok(()),
    };
    // Persist the exclusion before releasing waiting turns. This request is
    // independent of any chat and never contributes a turn outcome.
    if let Some(penalty) = penalty {
        router
            .record_model_capacity_outcome(account, penalty, now)
            .map_err(io::Error::other)?;
    }
    let next = observed
        .timestamp_millis()
        .saturating_add(i64::try_from(delay.as_millis()).unwrap_or(i64::MAX));
    health.finish_diagnostic(account, now, result, next)?;
    reservation.finished = true;
    Ok(())
}

impl Session {
    pub(super) async fn check_account_diagnostic(
        &self,
        config: &Config,
        model: &str,
        lease: &AccountLease,
        wait: AdmissionWait,
    ) -> Result<bool> {
        if !astra_wav_eligible(config, lease, model) {
            return Ok(true);
        }
        let Some(router) = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()
        else {
            return Ok(true);
        };
        let health = AccountHealthStore::new(config.codex_home.as_path());
        let id = lease.account_id();
        loop {
            let now = Utc::now().timestamp();
            if lease.automatically_selected() && !router.has_available_quota(id, now) {
                return Ok(true);
            }
            let state = health.diagnostic_state(id, now).map_err(diagnostic_error)?;
            if !state.diagnostic_in_flight
                && state
                    .next_diagnostic_at_ms
                    .is_some_and(|next| next > Utc::now().timestamp_millis())
            {
                return Ok(true);
            }
            if wait == AdmissionWait::Defer {
                return Ok(false);
            }
            if state.diagnostic_in_flight {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            // Manual selection and explicit pins bypass the automatic quota
            // lookup. Verify included allowance before probing a cold profile.
            if !lease.automatically_selected() && !router.has_available_quota(id, now) {
                Box::pin(refresh_quota(config, &router, lease.clone())).await;
                if !router.has_available_quota(id, Utc::now().timestamp()) {
                    return Ok(true);
                }
            }
            run_diagnostic(config, &router, lease, /*active*/ true)
                .await
                .map_err(diagnostic_error)?;
            // A concurrent sampler may have won the claim. Wait for its result
            // before allowing this turn to send a prompt.
            if !health
                .diagnostic_state(id, Utc::now().timestamp())
                .map_err(diagnostic_error)?
                .diagnostic_in_flight
            {
                return Ok(true);
            }
        }
    }

    pub(crate) async fn finish_account_admission(
        &self,
        turn: &Arc<TurnContext>,
    ) -> Result<Arc<TurnContext>> {
        let auth = Box::pin(self.select_turn_auth(
            &turn.config,
            &turn.model_info().slug,
            TurnContextBuildMode::Full,
            turn.parent_thread_id,
            AdmissionWait::Wait,
        ))
        .await;
        let lease = auth.into_result()?.ok_or_else(|| {
            CodexErr::Fatal("Managed account selection became unavailable. Retry the turn.".into())
        })?;
        let next = Arc::new(turn.with_auth_lease(self, lease));
        self.publish_failover_turn_auth(turn, &next).await?;
        Ok(next)
    }
}

impl TurnContext {
    pub(super) fn permits_account_prewarm(&self) -> bool {
        if self.model_info().slug != ASTRA || !self.config.account_routing.wav_diagnostic {
            return true;
        }
        let Some(lease) = self.extension_data.get::<AuthManagerLease>() else {
            return true;
        };
        let Some(id) = super::account_routing::managed_chatgpt_profile_id(&lease) else {
            return true;
        };
        let now = Utc::now();
        AccountHealthStore::new(self.config.codex_home.as_path())
            .diagnostic_state(id, now.timestamp())
            .is_ok_and(|state| {
                !state.diagnostic_in_flight
                    && state.last_diagnostic == Some(WavResult::Passed)
                    && state
                        .next_diagnostic_at_ms
                        .is_some_and(|next| next > now.timestamp_millis())
            })
    }

    pub(crate) fn awaiting_account_admission(&self) -> bool {
        self.extension_data
            .get::<TurnAuth>()
            .is_some_and(|auth| auth.is_awaiting_admission())
    }
}

fn diagnostic_error(_: io::Error) -> CodexErr {
    CodexErr::Fatal("Unable to read or save account health. Retry the turn.".into())
}

#[cfg(test)]
#[path = "account_health_tests.rs"]
mod tests;
