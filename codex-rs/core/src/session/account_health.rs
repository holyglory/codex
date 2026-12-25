//! Account monitoring is owned by one serving process per home. Checks have a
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
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::MissedTickBehavior;

const ASTRA: &str = "gpt-6.3-astra";
const SAMPLE_INTERVAL: Duration = Duration::from_secs(60);
const CHECK_TIMEOUT: Duration = Duration::from_secs(20);

/// Run until server shutdown. Only processes serving a managed account registry
/// participate. The sampling lock survives timer ticks, never registry updates.
pub async fn run_account_health_monitor(config: Arc<Config>, router: SharedProfileAuthRouter) {
    if config.process_account.is_some() || crate::router_external_auth_state(&config).header_or_host
    {
        return;
    }
    let home = config.codex_home.as_path();
    let health = AccountHealthStore::new(home);
    let mut ticks = tokio::time::interval(SAMPLE_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let router = router.for_model(ASTRA);
    loop {
        ticks.tick().await;
        let Ok(Some(profiles)) = router.router_if_configured().await else {
            continue;
        };
        let _sampler = match health.try_claim_sampler() {
            Ok(Some(lock)) => lock,
            Ok(None) => continue,
            Err(_) => {
                tracing::warn!("Could not acquire the account usage sampler");
                continue;
            }
        };
        // Keep the quota clock independent of the diagnostic clock. The
        // per-account deadline can fall anywhere between minute samples.
        let refreshed = tokio::sync::Notify::new();
        let sample = async {
            let mut profiles = profiles;
            loop {
                if let Ok(registry) = RegistryStore::new(home).read() {
                    let profiles = &profiles;
                    let router = &router;
                    let config = config.as_ref();
                    futures::stream::iter(registry.accounts.into_iter().filter(|account| {
                        account.enabled && account.auth_mode == AuthMode::Chatgpt
                    }))
                    .for_each_concurrent(16, |account| async move {
                        let Ok(lease) = profiles.lease_for_account(&account.id).await else {
                            return;
                        };
                        let Some(limits) = codex_backend_client::fetch_profile_rate_limits(
                            AuthManagerLease::profile(lease),
                            config.chatgpt_base_url.clone(),
                            config.http_client_factory(),
                        )
                        .await
                        else {
                            return;
                        };
                        let _ =
                            router.record_rate_limits(account.id, Utc::now().timestamp(), limits);
                    })
                    .await;
                    refreshed.notify_one();
                }
                ticks.tick().await;
                let Ok(Some(current)) = router.router_if_configured().await else {
                    break;
                };
                profiles = current;
            }
        };
        let diagnose = async {
            refreshed.notified().await;
            loop {
                let due = dispatch_diagnostics(&config, &router, &health).await;
                let delay = due
                    .map(|at| {
                        Duration::from_millis(
                            at.saturating_sub(Utc::now().timestamp_millis()).max(1) as u64,
                        )
                    })
                    .unwrap_or(SAMPLE_INTERVAL);
                tokio::select! {
                    _ = refreshed.notified() => {},
                    _ = tokio::time::sleep(delay) => {},
                }
            }
        };
        tokio::select! {
            _ = sample => {},
            _ = diagnose => {},
        }
    }
}

async fn dispatch_diagnostics(
    config: &Config,
    router: &SharedProfileAuthRouter,
    health: &AccountHealthStore,
) -> Option<i64> {
    if !config.account_routing.wav_diagnostic {
        return None;
    }
    let home = config.codex_home.as_path();
    let profiles = router.router_if_configured().await.ok()??;
    let registry = RegistryStore::new(home).read().ok()?;
    let active = codex_login::active_account_turns(home).ok()?;
    let now = Utc::now().timestamp_millis();
    let mut next = None;
    let mut ready = Vec::new();
    for account in registry.accounts {
        let id = account.id;
        if !account.enabled
            || account.auth_mode != AuthMode::Chatgpt
            || !router.has_available_quota(&id, now.div_euclid(1000))
        {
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
            if !router.has_available_quota(id, now) {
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
