use super::Session;
use super::turn_context::TurnContext;
use super::turn_context::TurnContextBuildMode;
use crate::client::ModelClient;
use crate::config::Config;
use codex_account_registry::AccountId;
use codex_login::AuthManagerLease;
use codex_login::CodexAuth;
use codex_login::RouterExternalAuthState;
use codex_login::SharedProfileAuthRouter;
use codex_protocol::error::ADD_CREDITS_LIMIT_PROMO;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result;
use codex_protocol::error::UsageLimitReachedError;
use codex_protocol::protocol::RateLimitReachedType;
use codex_protocol::protocol::RateLimitSnapshot;
use std::collections::HashSet;
use std::sync::Arc;

mod thread_assignment;

#[derive(Default)]
pub(super) struct TurnAuth {
    pub(super) lease: Option<AuthManagerLease>,
    error: Option<String>,
}

struct TurnModelClient(ModelClient);

#[derive(Default)]
struct RejectedProfiles(std::sync::Mutex<HashSet<AccountId>>);

enum ProfileUsageLimit {
    Codex,
    ReserveFallback,
}

/// Account switching is limited to the main Codex quota. Specific model limits,
/// workspace spend caps and credit depletion retain their normal recovery path.
pub(super) fn is_profile_usage_limit(error: &UsageLimitReachedError) -> bool {
    profile_usage_limit(error).is_some()
}

fn profile_usage_limit(error: &UsageLimitReachedError) -> Option<ProfileUsageLimit> {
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

fn managed_chatgpt_profile_id(lease: &AuthManagerLease) -> Option<&AccountId> {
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
        let has_capacity_observation = new_rate_limits.primary.is_some()
            || new_rate_limits.secondary.is_some()
            || new_rate_limits.credits.is_some()
            || new_rate_limits.individual_limit.is_some()
            || new_rate_limits.spend_control_reached.is_some()
            || new_rate_limits.rate_limit_reached_type.is_some();
        if has_capacity_observation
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
    ) {
        if let Some(limit) = error.rate_limits.as_deref() {
            self.record_rate_limits_info(limit.clone()).await;
            self.send_token_count_event(turn).await;
        }
        let Some(limit) = profile_usage_limit(error) else {
            return;
        };
        let Some(lease) = turn.extension_data.get::<AuthManagerLease>() else {
            return;
        };
        let Some(account_id) = managed_chatgpt_profile_id(lease.as_ref()) else {
            return;
        };
        let Some(router) = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()
        else {
            return;
        };
        let mut snapshot = match limit {
            ProfileUsageLimit::Codex => error.rate_limits.as_deref().cloned(),
            // Record the rejection against the main quota without copying reserve measurements.
            ProfileUsageLimit::ReserveFallback => None,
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
        let _ = router.record_usage_limit_rejection(
            account_id.clone(),
            chrono::Utc::now().timestamp(),
            snapshot,
        );
    }

    pub(super) async fn failover_turn_auth(&self, turn: &TurnContext) -> Option<TurnContext> {
        let lease = turn.extension_data.get::<AuthManagerLease>()?;
        let account_id = managed_chatgpt_profile_id(lease.as_ref())?;
        let rejected = {
            let rejected = turn.extension_data.get_or_init(RejectedProfiles::default);
            let mut rejected = rejected
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !rejected.insert(account_id.clone()) {
                return None;
            }
            rejected.clone()
        };
        let router = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()?;
        let mut external = router_external_auth_state(&turn.config);
        external.header_or_host |= self.services.model_client.runtime_auth_is_owned();
        let max_accounts = turn.config.account_routing.max_accounts.get();
        let usage_threshold_percent = turn.config.account_routing.usage_threshold_percent;
        let base_url = turn.config.chatgpt_base_url.clone();
        let factory = turn.config.http_client_factory();
        let lease = router
            .replace_rejected_turn_with_external_auth_and_probe(
                external,
                lease.as_ref(),
                &rejected,
                max_accounts,
                usage_threshold_percent,
                move |lease| {
                    codex_backend_client::fetch_profile_rate_limits(
                        lease,
                        base_url.clone(),
                        factory.clone(),
                    )
                },
            )
            .await
            .ok()??;
        Some(turn.with_auth_lease(self, AuthManagerLease::profile(lease)))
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
        if let Some(lease) = next.extension_data.get::<AuthManagerLease>()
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
        mode: TurnContextBuildMode,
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
                    };
                }
            }
        };
        let result = match mode {
            TurnContextBuildMode::StartupPrewarm
            | TurnContextBuildMode::ContextOnly
            | TurnContextBuildMode::RealtimeConnection => {
                router
                    .lease_for_profile_preview(external, assigned_account_id.as_ref(), probe)
                    .await
            }
            TurnContextBuildMode::Full | TurnContextBuildMode::InjectItems => {
                router
                    .lease_for_turn_with_external_auth_and_probe_and_assignment(
                        external,
                        assigned_account_id.as_ref(),
                        config.account_routing.max_accounts.get(),
                        config.account_routing.usage_threshold_percent,
                        probe,
                    )
                    .await
            }
        };
        match result {
            Ok(Some(lease)) => {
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
                    return TurnAuth {
                        lease: None,
                        error: Some(error.to_string()),
                    };
                }
                TurnAuth {
                    lease: Some(AuthManagerLease::profile(lease)),
                    error: None,
                }
            }
            Ok(None) => TurnAuth::default(),
            Err(error) => TurnAuth {
                lease: None,
                error: Some(error.safe_message()),
            },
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
                    self.extension_data.insert(TurnModelClient(client));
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
            |client| client.0.clone(),
        ))
    }

    pub(crate) fn auth_owner_generation(&self) -> Option<u64> {
        self.auth_manager.as_ref().map(|manager| {
            manager
                .auth_change_state_receiver()
                .borrow()
                .owner_generation
        })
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
