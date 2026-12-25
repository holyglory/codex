use super::Session;
use super::turn_context::TurnContext;
use super::turn_context::TurnContextBuildMode;
use crate::client::ModelClient;
use crate::config::Config;
use arc_swap::ArcSwapOption;
use codex_account_registry::AccountId;
use codex_account_registry::RegistryStore;
use codex_login::AuthManagerLease;
use codex_login::AuthOwner;
use codex_login::CodexAuth;
use codex_login::RouterExternalAuthState;
use codex_login::SharedProfileAuthRouter;
use codex_protocol::ThreadId;
use codex_protocol::auth::AuthMode;
use codex_protocol::error::ADD_CREDITS_LIMIT_PROMO;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result;
use codex_protocol::error::UsageLimitReachedError;
use codex_protocol::protocol::RateLimitReachedType;
use codex_protocol::protocol::RateLimitSnapshot;
use codex_protocol::protocol::RateLimitWindow;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

mod model_access;
mod thread_assignment;

pub(crate) use model_access::is_model_access_rejection;
pub use thread_assignment::assigned_account_threads;

const WEEKLY_WINDOW_MINUTES: u16 = 7 * 24 * 60;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AdmissionWait {
    Defer,
    Wait,
}

#[derive(Default)]
pub(super) struct TurnAuth {
    pub(super) lease: Option<AuthManagerLease>,
    error: Option<String>,
    pending: bool,
}

impl TurnAuth {
    pub(super) fn awaiting_admission() -> Self {
        Self {
            lease: None,
            error: Some("Account selection is still pending".to_string()),
            pending: true,
        }
    }

    pub(super) fn is_awaiting_admission(&self) -> bool {
        self.pending
    }

    pub(super) fn into_result(self) -> Result<Option<AuthManagerLease>> {
        match self.error {
            Some(error) => Err(CodexErr::Fatal(error)),
            None => Ok(self.lease),
        }
    }
}

struct TurnModelClient {
    client: ModelClient,
    owner: AuthOwner,
    main_rate_limits: ArcSwapOption<RateLimitSnapshot>,
}

#[derive(Default)]
struct RejectedProfiles {
    profiles: std::sync::Mutex<HashSet<AccountId>>,
    replacing: AtomicBool,
}

// A dropped probe or cancelled cooldown leaves the previous assignment usable for another attempt.
struct Replacement<'a>(&'a AtomicBool);

impl Drop for Replacement<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

enum ProfileUsageLimit<'a> {
    Codex,
    ReserveFallback,
    ObservedWeekly {
        observed: &'a RateLimitSnapshot,
        confirm_reset: Option<i64>,
    },
}

/// Quota-based switching is limited to the main Codex quota. Specific model limits,
/// workspace spend caps and credit depletion retain their normal recovery path.
fn profile_usage_limit<'a>(
    error: &UsageLimitReachedError,
    main_rate_limits: Option<&'a RateLimitSnapshot>,
    now: i64,
) -> Option<ProfileUsageLimit<'a>> {
    if error
        .rate_limit_reached_type
        .is_some_and(|kind| kind != RateLimitReachedType::RateLimitReached)
    {
        return None;
    }
    let Some(limits) = error.rate_limits.as_deref() else {
        return Some(ProfileUsageLimit::Codex);
    };
    if limits.spend_control_reached == Some(true)
        || limits
            .rate_limit_reached_type
            .is_some_and(|kind| kind != RateLimitReachedType::RateLimitReached)
    {
        return None;
    }
    let id = limits.limit_id.as_deref();
    let name = limits.limit_name.as_deref();
    let codex_id = id.is_none_or(|id| id.eq_ignore_ascii_case("codex"));
    let codex_name = name.is_none_or(|name| name.eq_ignore_ascii_case("codex"));
    if codex_id && codex_name {
        return Some(ProfileUsageLimit::Codex);
    }
    // The active premium ID can be metadata on a rejection of the main weekly quota.
    // Only an exact future reset match is sufficient without independent confirmation.
    if id.is_some_and(|id| id.eq_ignore_ascii_case("premium"))
        && name.is_none()
        && limits.normal_model_slug.is_none()
        && limits.primary.is_none()
        && limits.secondary.is_none()
        && limits.individual_limit.is_none()
        && limits.spend_control_reached.is_none()
        && error.promo_message.is_none()
        && error
            .limit_window_minutes
            .is_none_or(|minutes| minutes == WEEKLY_WINDOW_MINUTES)
        && let Some(reset) = error.resets_at.as_ref().map(chrono::DateTime::timestamp)
        && reset > now
        && let Some(main_rate_limits) = main_rate_limits
    {
        let confirm_reset = if confirms_weekly_codex_limit(main_rate_limits, reset) {
            None
        } else {
            // A weekly error can report one second *before* the main stream reset.
            // Never round a reset or treat a later rejection as equivalent.
            let observed_reset = reset.checked_add(1)?;
            if error.limit_window_minutes != Some(WEEKLY_WINDOW_MINUTES)
                || has_credit_capacity(limits)
                || !isolated_weekly_limit(main_rate_limits, observed_reset)
            {
                return None;
            }
            Some(observed_reset)
        };
        return Some(ProfileUsageLimit::ObservedWeekly {
            observed: main_rate_limits,
            confirm_reset,
        });
    }
    // Reserve is the fallback for exhausted ordinary usage. The ordinary add-credits
    // prompt is the account-level rejection signal even when the reserve bucket is active.
    let reserve_id = id.is_some_and(|id| {
        id.eq_ignore_ascii_case("gpt_reserve") || id.eq_ignore_ascii_case("gpt-reserve")
    });
    let reserve_name = name.is_some_and(|name| name.eq_ignore_ascii_case("gpt-reserve"));
    (error.promo_message.as_deref() == Some(ADD_CREDITS_LIMIT_PROMO)
        && error.resets_at.is_none()
        && (codex_id || reserve_id)
        && (codex_name || reserve_name))
        .then_some(ProfileUsageLimit::ReserveFallback)
}

fn has_credit_capacity(limits: &RateLimitSnapshot) -> bool {
    limits.credits.as_ref().is_some_and(|credits| {
        credits.has_credits
            || credits.unlimited
            || credits
                .balance
                .as_deref()
                .is_some_and(|balance| balance.parse::<f64>() != Ok(0.0))
    })
}

fn isolated_weekly_limit(limits: &RateLimitSnapshot, reset: i64) -> bool {
    limits
        .limit_id
        .as_deref()
        .is_some_and(|id| id.eq_ignore_ascii_case("codex"))
        && limits.secondary.is_none()
        && !has_credit_capacity(limits)
        && confirms_weekly_codex_limit(limits, reset)
}

fn confirms_weekly_codex_limit(limits: &RateLimitSnapshot, reset: i64) -> bool {
    if limits
        .limit_name
        .as_deref()
        .is_some_and(|name| !name.eq_ignore_ascii_case("codex"))
        || limits.normal_model_slug.is_some()
        || limits.individual_limit.is_some()
        || limits.spend_control_reached == Some(true)
        || limits
            .rate_limit_reached_type
            .is_some_and(|kind| kind != RateLimitReachedType::RateLimitReached)
    {
        return false;
    }
    let mut weekly_windows = [limits.primary.as_ref(), limits.secondary.as_ref()]
        .into_iter()
        .flatten()
        .filter(|window| is_weekly_window(window));
    weekly_windows.next().is_some_and(|window| {
        window.used_percent.is_finite()
            && window.used_percent >= 100.0
            && window.resets_at == Some(reset)
    }) && weekly_windows.next().is_none()
}

fn is_weekly_window(window: &RateLimitWindow) -> bool {
    window.window_minutes == Some(i64::from(WEEKLY_WINDOW_MINUTES))
}

pub(super) fn managed_chatgpt_profile_id(lease: &AuthManagerLease) -> Option<&AccountId> {
    let account_id = lease.account_id()?;
    matches!(
        lease.auth_manager().auth_cached(),
        Some(CodexAuth::Chatgpt(_))
    )
    .then_some(account_id)
}

/// Identify explicit provider credentials that must retain their upstream owner.
pub fn router_external_auth_state(config: &Config) -> RouterExternalAuthState {
    let provider = &config.model_provider;
    let is_auth_header = |name: &str| {
        matches!(
            name.to_ascii_lowercase().as_str(),
            "authorization" | "api-key" | "x-api-key" | "x-goog-api-key"
        )
    };
    let direct_header = provider
        .http_headers
        .as_ref()
        .is_some_and(|headers| headers.keys().any(|name| is_auth_header(name)));
    let environment_header = provider.env_http_headers.as_ref().is_some_and(|headers| {
        headers.iter().any(|(name, variable)| {
            is_auth_header(name)
                && std::env::var_os(variable).is_some_and(|value| !value.is_empty())
        })
    });
    let environment_key = provider
        .env_key
        .as_ref()
        .is_some_and(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
    RouterExternalAuthState {
        header_or_host: !provider.requires_openai_auth
            || provider.experimental_bearer_token.is_some()
            || provider.auth.is_some()
            || provider.aws.is_some()
            || direct_header
            || environment_header
            || environment_key,
        ..Default::default()
    }
}

impl Session {
    pub(super) async fn record_rate_limits_for_turn(
        &self,
        turn_context: &TurnContext,
        new_rate_limits: RateLimitSnapshot,
    ) {
        // SSE emits a default snapshot even when the response has no limit headers.
        // Missing headers must neither erase a probe nor refresh its observation time.
        let has_quota_observation = new_rate_limits.primary.is_some()
            || new_rate_limits.secondary.is_some()
            || new_rate_limits.individual_limit.is_some()
            || new_rate_limits.spend_control_reached.is_some()
            || new_rate_limits.rate_limit_reached_type.is_some();
        if (has_quota_observation
            || new_rate_limits.limit_name.is_some()
            || new_rate_limits.normal_model_slug.is_some())
            && new_rate_limits
                .limit_id
                .as_deref()
                .is_some_and(|id| id.eq_ignore_ascii_case("codex"))
            && let Some(client) = turn_context.extension_data.get::<TurnModelClient>()
            && client.owner.is_current()
        {
            // A stream observation can supersede an admission probe in the same second.
            client
                .main_rate_limits
                .store(Some(Arc::new(new_rate_limits.clone())));
        }
        if (has_quota_observation || new_rate_limits.credits.is_some())
            && let Some(router) = self
                .services
                .thread_extension_data
                .get::<SharedProfileAuthRouter>()
            && let Some(lease) = turn_context.extension_data.get::<AuthManagerLease>()
            && let Some(id) = lease.account_id()
        {
            let _ = router.observe_rate_limits(
                id.clone(),
                chrono::Utc::now().timestamp(),
                vec![new_rate_limits.clone()],
            );
        }
        self.record_rate_limits_info(new_rate_limits).await;
    }

    pub(super) async fn record_usage_limit_rejection(
        &self,
        turn: &TurnContext,
        error: &UsageLimitReachedError,
        unaccepted_sampling_account: Option<&AccountId>,
    ) -> bool {
        if let Some(limit) = error.rate_limits.as_deref() {
            self.record_rate_limits_info(limit.clone()).await;
            self.send_token_count_event(turn).await;
        }
        let Some(lease) = turn.extension_data.get::<AuthManagerLease>() else {
            return false;
        };
        let Some(account_id) = managed_chatgpt_profile_id(lease.as_ref()) else {
            return false;
        };
        let Some(router) = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()
        else {
            return false;
        };
        let mut observed_at = chrono::Utc::now().timestamp();
        let main_rate_limits = turn
            .extension_data
            .get::<TurnModelClient>()
            .filter(|client| client.owner.is_current())
            .and_then(|client| client.main_rate_limits.load_full());
        let Some(limit) = profile_usage_limit(error, main_rate_limits.as_deref(), observed_at)
        else {
            return false;
        };
        let mut snapshot = match limit {
            ProfileUsageLimit::Codex => error.rate_limits.as_deref().cloned(),
            // Record the rejection against the main quota without copying reserve measurements.
            ProfileUsageLimit::ReserveFallback => None,
            ProfileUsageLimit::ObservedWeekly {
                observed,
                confirm_reset,
            } => {
                if let Some(reset) = confirm_reset {
                    if unaccepted_sampling_account != Some(account_id)
                        || !tokio::time::timeout(
                            Duration::from_secs(/*secs*/ 10),
                            self.confirm_weekly_rejection(turn, &lease, &router, observed, reset),
                        )
                        .await
                        .unwrap_or(false)
                    {
                        return false;
                    }
                    observed_at = chrono::Utc::now().timestamp();
                    if reset - 1 <= observed_at {
                        return false;
                    }
                }
                // Only the matching window was confirmed by this rejection.
                let mut snapshot = observed.clone();
                snapshot.primary = snapshot.primary.filter(is_weekly_window);
                snapshot.secondary = snapshot.secondary.filter(is_weekly_window);
                snapshot.credits = None;
                Some(snapshot)
            }
        }
        .unwrap_or(RateLimitSnapshot {
            limit_id: None,
            limit_name: None,
            normal_model_slug: None,
            primary: None,
            secondary: None,
            credits: None,
            individual_limit: None,
            spend_control_reached: None,
            plan_type: error.plan_type.clone().map(Into::into),
            rate_limit_reached_type: None,
        });
        snapshot.rate_limit_reached_type = Some(
            error
                .rate_limit_reached_type
                .or(snapshot.rate_limit_reached_type)
                .unwrap_or(RateLimitReachedType::RateLimitReached),
        );
        // A rejection supersedes a preflight observation, including one from this same second.
        // Do not fabricate percentages or refresh unrelated buckets from the rejected request.
        let _ = router.record_usage_limit_rejection(account_id.clone(), observed_at, snapshot);
        true
    }

    async fn confirm_weekly_rejection(
        &self,
        turn: &TurnContext,
        lease: &AuthManagerLease,
        router: &SharedProfileAuthRouter,
        observed: &RateLimitSnapshot,
        reset: i64,
    ) -> bool {
        let Some(account_id) = lease.account_id() else {
            return false;
        };
        if !lease.automatically_selected() || turn.config.process_account.is_some() {
            return false;
        }
        // Recheck the live routing policy and owner on both sides of the read.
        // A superseded observation or a change of identity invalidates the probe.
        let eligible = async || {
            !lease.auth_manager().has_external_auth()
                && !router_external_auth_state(&turn.config).header_or_host
                && !self.services.model_client.runtime_auth_is_owned()
                && matches!(router.router_if_configured().await, Ok(Some(active)) if active.process_pin_account_id().is_none())
                && self
                    .turn_context_for_sub_id(&turn.sub_id)
                    .await
                    .is_some_and(|active| std::ptr::eq(active.as_ref(), turn))
                && RegistryStore::new(&router.auth_config().codex_home)
                    .read()
                    .is_ok_and(|registry| {
                        registry.auto_selection.enabled
                            && registry.lookup(account_id.as_str()).is_ok_and(|account| {
                                &account.id == account_id && account.auth_mode == AuthMode::Chatgpt
                            })
                    })
                && turn
                    .extension_data
                    .get::<TurnModelClient>()
                    .is_some_and(|client| {
                        client.owner == lease.auth_manager().auth_owner()
                            && client
                                .main_rate_limits
                                .load_full()
                                .is_some_and(|latest| std::ptr::eq(latest.as_ref(), observed))
                    })
        };
        if !eligible().await {
            return false;
        }
        let Some(snapshots) = codex_backend_client::fetch_profile_rate_limits(
            lease.clone(),
            turn.config.chatgpt_base_url.clone(),
            turn.config.http_client_factory(),
        )
        .await
        else {
            return false;
        };
        let [fresh] = snapshots.as_slice() else {
            return false;
        };
        fresh.rate_limit_reached_type == Some(RateLimitReachedType::RateLimitReached)
            && fresh.spend_control_reached == Some(false)
            && isolated_weekly_limit(fresh, reset)
            && eligible().await
    }

    async fn chat_router(
        &self,
        router: &SharedProfileAuthRouter,
        config: &Config,
        model: &str,
        parent_thread_id: Option<ThreadId>,
    ) -> SharedProfileAuthRouter {
        let repository = crate::usage_identity::repository_id(config.cwd.as_path());
        // A host can start or resume a child with its own local session. Look up the
        // declared parent in this manager and verify the account registry and Git
        // repository. A live turn marker takes precedence over an idle assignment.
        let parent_assignment = if let Some(parent_id) = parent_thread_id
            && parent_id != self.thread_id()
            && repository.is_some()
            && let Ok(manager) = self.services.local_agent_runtime.upgrade()
            && let Ok(parent) = manager.get_thread(parent_id).await
        {
            let parent_config = parent.config().await;
            let environments = parent.session.services.turn_environments.snapshot_now();
            let cwd = environments.single_local_environment_cwd();
            if parent_config.codex_home == config.codex_home
                && cwd
                    .as_ref()
                    .and_then(|cwd| crate::usage_identity::repository_id(cwd.as_path()))
                    == repository
            {
                parent
                    .session
                    .thread_account_assignment(&parent_config)
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            }
        } else {
            None
        };
        router.for_model(model).for_chat(
            self.thread_id(),
            parent_thread_id,
            repository,
            parent_assignment,
        )
    }

    pub(super) fn turn_account_penalized(&self, turn: &TurnContext, model: &str) -> Result<bool> {
        let Some(lease) = turn
            .extension_data
            .get::<AuthManagerLease>()
            .filter(|lease| lease.automatically_selected())
        else {
            return Ok(false);
        };
        let Some(id) = managed_chatgpt_profile_id(&lease) else {
            return Ok(false);
        };
        let Some(router) = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()
        else {
            return Ok(false);
        };
        router
            .for_model(model)
            .account_penalized(id)
            .map_err(|error| CodexErr::Fatal(error.safe_message()))
    }

    pub(super) async fn failover_turn_auth(
        &self,
        turn: &TurnContext,
        model: &str,
    ) -> Option<TurnContext> {
        let lease = turn.extension_data.get::<AuthManagerLease>()?;
        let account_id = managed_chatgpt_profile_id(lease.as_ref())?;
        let rejected = turn.extension_data.get_or_init(RejectedProfiles::default);
        if rejected.replacing.swap(true, Ordering::Acquire) {
            return None;
        }
        let _reservation = Replacement(&rejected.replacing);
        let mut excluded = rejected.profiles.lock().ok()?.clone();
        if excluded.contains(account_id) {
            return None;
        }
        let router = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()?;
        let router = self
            .chat_router(&router, &turn.config, model, turn.parent_thread_id)
            .await;
        // A temporary penalty may be the only thing blocking a viable account. Let the router
        // retry after expiry, but never retry a genuine quota rejection in the same logical turn.
        if !router.account_penalized(account_id).ok()? {
            excluded.insert(account_id.clone());
        }
        let mut external = router_external_auth_state(&turn.config);
        external.header_or_host |= self.services.model_client.runtime_auth_is_owned();
        let base_url = turn.config.chatgpt_base_url.clone();
        let factory = turn.config.http_client_factory();
        loop {
            let candidate = router
                .replace_rejected_turn_with_external_auth_and_probe(
                    external,
                    lease.as_ref(),
                    &excluded,
                    |lease| {
                        codex_backend_client::fetch_profile_rate_limits(
                            lease,
                            base_url.clone(),
                            factory.clone(),
                        )
                    },
                )
                .await
                .ok()??;
            if !self
                .check_account_diagnostic(&turn.config, model, &candidate, AdmissionWait::Wait)
                .await
                .ok()?
            {
                return None;
            }
            if router.account_penalized(candidate.account_id()).ok()? {
                continue;
            }
            *rejected.profiles.lock().ok()? = excluded;
            lease.release_turn();
            return Some(turn.with_auth_lease(self, AuthManagerLease::profile(candidate)));
        }
    }

    pub(super) async fn publish_failover_turn_auth(
        &self,
        previous: &Arc<TurnContext>,
        next: &Arc<TurnContext>,
    ) -> Result<()> {
        {
            let mut active = self.active_turn.lock().await;
            let task = active
                .as_mut()
                .and_then(|turn| turn.task.as_mut())
                .ok_or(CodexErr::TurnAborted)?;
            if !Arc::ptr_eq(&task.turn_context, previous)
                || previous.sub_id != next.sub_id
                || task.cancellation_token.is_cancelled()
            {
                return Err(CodexErr::TurnAborted);
            }
            task.turn_context = Arc::clone(next);
        }
        previous.release_account_turn();
        if next.config.process_account.is_none()
            && let Some(lease) = next.extension_data.get::<AuthManagerLease>()
            && let Some(account_id) = lease.account_id()
        {
            let previous_lease = previous.extension_data.get::<AuthManagerLease>();
            self.save_thread_account_assignment(
                &next.config,
                previous_lease
                    .as_deref()
                    .and_then(AuthManagerLease::account_id),
                account_id,
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn select_turn_auth(
        &self,
        config: &Config,
        model: &str,
        mode: TurnContextBuildMode,
        parent_thread_id: Option<ThreadId>,
        wait: AdmissionWait,
    ) -> TurnAuth {
        let Some(router) = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()
        else {
            return TurnAuth::default();
        };
        if matches!(mode, TurnContextBuildMode::InjectItems) {
            return TurnAuth::default();
        }
        let base_url = config.chatgpt_base_url.clone();
        let factory = config.http_client_factory();
        let probe = move |lease| {
            codex_backend_client::fetch_profile_rate_limits(
                lease,
                base_url.clone(),
                factory.clone(),
            )
        };
        let mut external = router_external_auth_state(config);
        external.header_or_host |= self.services.model_client.runtime_auth_is_owned();
        let assigned_account_id = if config.process_account.is_some() || external.header_or_host {
            None
        } else {
            match self.thread_account_assignment(config).await {
                Ok(assignment) => assignment,
                Err(error) => {
                    if matches!(router.router_if_configured().await, Ok(None)) {
                        return TurnAuth::default();
                    }
                    return TurnAuth {
                        lease: None,
                        error: Some(error.to_string()),
                        pending: false,
                    };
                }
            }
        };
        let mut router = self
            .chat_router(&router, config, model, parent_thread_id)
            .await;
        if wait == AdmissionWait::Defer {
            router = router.defer_penalty_wait();
        }
        let failed = |message| TurnAuth {
            lease: None,
            error: Some(message),
            pending: false,
        };
        loop {
            let result = match mode {
                TurnContextBuildMode::StartupPrewarm
                | TurnContextBuildMode::ContextOnly
                | TurnContextBuildMode::RealtimeConnection => {
                    router
                        .lease_for_profile_preview(external, assigned_account_id.as_ref(), &probe)
                        .await
                }
                TurnContextBuildMode::Full | TurnContextBuildMode::InjectItems => {
                    router
                        .lease_for_turn_with_external_auth_and_probe_and_assignment(
                            external,
                            assigned_account_id.as_ref(),
                            &probe,
                        )
                        .await
                }
            };
            let lease = match result {
                Ok(Some(lease)) => lease,
                Ok(None) => return TurnAuth::default(),
                Err(error)
                    if matches!(mode, TurnContextBuildMode::Full)
                        && wait == AdmissionWait::Defer
                        && error.penalty_retry_at().is_some() =>
                {
                    return TurnAuth::awaiting_admission();
                }
                Err(error) => return failed(error.safe_message()),
            };
            if matches!(mode, TurnContextBuildMode::Full)
                && matches!(
                    lease.auth_manager().auth_cached(),
                    Some(CodexAuth::Chatgpt(_))
                )
            {
                let automatic = lease.automatically_selected();
                let fixed_penalty =
                    "The selected account is temporarily unavailable due to a penalty.";
                if !automatic {
                    match router.account_penalized(lease.account_id()) {
                        Ok(true) => return failed(fixed_penalty.to_string()),
                        Ok(false) => {}
                        Err(error) => return failed(error.safe_message()),
                    }
                }
                if automatic
                    || router
                        .has_available_quota(lease.account_id(), chrono::Utc::now().timestamp())
                {
                    match self
                        .check_account_diagnostic(config, model, &lease, wait)
                        .await
                    {
                        Ok(false) => return TurnAuth::awaiting_admission(),
                        Ok(true) => {}
                        Err(error) => return failed(error.to_string()),
                    }
                    match router.account_penalized(lease.account_id()) {
                        Ok(true) if automatic => continue,
                        Ok(true) => return failed(fixed_penalty.to_string()),
                        Ok(false) => {}
                        Err(error) => return failed(error.safe_message()),
                    }
                }
            }
            if matches!(
                mode,
                TurnContextBuildMode::Full | TurnContextBuildMode::RealtimeConnection
            ) && config.process_account.is_none()
                && assigned_account_id.as_ref() != Some(lease.account_id())
                && let Err(error) = self
                    .save_thread_account_assignment(
                        config,
                        assigned_account_id.as_ref(),
                        lease.account_id(),
                    )
                    .await
            {
                return failed(error.to_string());
            }
            return TurnAuth {
                lease: Some(AuthManagerLease::profile(lease)),
                error: None,
                pending: false,
            };
        }
    }
}

impl TurnContext {
    pub(crate) fn release_account_turn(&self) {
        if let Some(lease) = self.extension_data.get::<AuthManagerLease>() {
            lease.release_turn();
        }
    }

    pub(super) fn with_auth_lease(&self, session: &Session, lease: AuthManagerLease) -> Self {
        let turn = self.with_auth_manager(Arc::clone(lease.auth_manager()));
        turn.install_turn_auth(
            session,
            TurnAuth {
                lease: Some(lease),
                error: None,
                pending: false,
            },
        );
        turn.retarget_usage_capture(session);
        turn
    }

    pub(super) fn install_turn_auth(&self, session: &Session, mut auth: TurnAuth) {
        if let Some(lease) = auth.lease.as_ref() {
            let lease = Arc::new(lease.clone());
            match session.services.model_client.for_auth_lease(
                Arc::clone(&lease),
                session
                    .services
                    .thread_extension_data
                    .get::<SharedProfileAuthRouter>(),
            ) {
                Ok(client) => {
                    self.extension_data.insert(TurnModelClient {
                        client,
                        owner: lease.auth_manager().auth_owner(),
                        main_rate_limits: ArcSwapOption::empty(),
                    });
                    self.extension_data.insert_arc(lease);
                }
                Err(_) => auth.error = Some("account profile authentication is unavailable".into()),
            }
        }
        self.extension_data.insert(auth);
    }

    pub(crate) fn model_client(&self, session: &Session) -> Result<ModelClient> {
        if let Some(auth) = self.extension_data.get::<TurnAuth>()
            && let Some(error) = &auth.error
        {
            return Err(CodexErr::Fatal(error.clone()));
        }
        if let Some(client) = self
            .extension_data
            .get::<crate::usage_capture::CapturedModelClient>()
        {
            return Ok(client.0.clone());
        }
        Ok(self.extension_data.get::<TurnModelClient>().map_or_else(
            || session.services.model_client.clone(),
            |client| client.client.clone(),
        ))
    }

    pub(crate) fn local_profile_id(&self) -> Option<String> {
        self.auth_manager
            .as_ref()
            .and_then(|manager| manager.local_profile_id())
            .map(ToString::to_string)
    }
}

#[cfg(test)]
#[path = "account_routing_tests.rs"]
mod tests;
