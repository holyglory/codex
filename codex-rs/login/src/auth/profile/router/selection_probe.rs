use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::AccountId;
use codex_account_registry::AccountRegistry;
use codex_account_selection::AutomaticCapacity;
use codex_account_selection::CacheUpdate;
use codex_account_selection::LimitCacheError;
use codex_account_selection::SelectionConstraints;
use codex_account_selection::SelectionError;
use codex_account_selection::SelectionRequest;
use codex_account_selection::next_probe_target;
use codex_account_selection::supports_automatic_selection;
use codex_protocol::ThreadId;
use codex_protocol::protocol::RateLimitSnapshot;

use super::AccountLease;
use super::AuthManagerLease;
use super::MAX_LIMIT_AGE_SECONDS;
use super::ProfileAuthRouter;
use super::ProfileAuthRouterError;
use super::RouterExternalAuthState;
use super::SharedProfileAuthRouter;
use super::router_state_error;
use super::turn_admission::ChatRouting;
use super::turn_admission::SharedTurnAdmission;
use super::turn_admission::TurnUsageObservation;

enum SelectionAttempt {
    Lease(Option<AccountLease>),
    Probe(AccountId),
}

#[derive(Clone, Copy)]
pub(super) enum SelectionStateDisposition {
    Register,
    Commit,
    Preview,
}

#[derive(Clone, Copy, Default)]
struct AccountRoutingConstraints<'a> {
    assigned_account_id: Option<&'a AccountId>,
    replacing_lease: Option<&'a AccountLease>,
}

impl SharedProfileAuthRouter {
    /// Rank automatic candidates for the exact model about to be requested.
    pub fn for_model(&self, model: &str) -> Self {
        Self {
            model: Some(Arc::from(model)),
            ..self.clone()
        }
    }

    /// Attach affinity only to this turn, keeping the shared router safe for concurrent chats.
    pub fn for_chat(
        &self,
        thread_id: ThreadId,
        parent: Option<ThreadId>,
        repository: Option<String>,
        parent_assignment: Option<AccountId>,
    ) -> Self {
        Self {
            chat: Some(Arc::new(ChatRouting {
                thread_id,
                parent,
                repository,
                parent_assignment,
            })),
            ..self.clone()
        }
    }

    /// The caller will resume selection from a cancellable task once admission is pending.
    pub fn defer_penalty_wait(mut self) -> Self {
        self.defer_penalty_wait = true;
        self
    }

    pub fn account_penalized(&self, id: &AccountId) -> Result<bool, ProfileAuthRouterError> {
        let exclusions = self
            .inner
            .capacity_penalties
            .exclusions(self.model.as_deref(), Utc::now().timestamp())
            .map_err(ProfileAuthRouterError::Authentication)?;
        Ok(exclusions.penalized_until.contains_key(id) || exclusions.incompatible.contains(id))
    }

    /// Exclude this account for one model without changing its quota or priority.
    pub fn record_model_access_rejection(
        &self,
        account_id: &AccountId,
        model: &str,
        observed_at: i64,
    ) -> Result<i64, ProfileAuthRouterError> {
        self.inner
            .capacity_penalties
            .record_model_access_rejection(account_id, model, observed_at)
            .map_err(ProfileAuthRouterError::Authentication)
    }

    /// Atomically replaces stale availability with an explicit provider usage rejection.
    /// A same-second preflight or concurrent observation cannot occupy a clear/write gap.
    pub fn record_usage_limit_rejection(
        &self,
        account_id: AccountId,
        observed_at: i64,
        snapshot: RateLimitSnapshot,
    ) -> Result<CacheUpdate, LimitCacheError> {
        let usage =
            TurnUsageObservation::from_snapshots(observed_at, std::slice::from_ref(&snapshot));
        let updated = {
            let mut cache = self
                .inner
                .limit_cache
                .lock()
                .map_err(|_| LimitCacheError::ConflictingObservation)?;
            cache.remove(&account_id);
            cache.update(account_id.clone(), observed_at, vec![snapshot])?
        };
        self.share_turn_usage(&account_id, usage);
        Ok(updated)
    }

    /// Acquires a turn lease after explicitly probing unknown automatic-selection candidates.
    ///
    /// The probe is opt-in so callers without a reviewed, read-only availability check retain the
    /// fail-closed behavior of [`Self::lease_for_turn_with_external_auth`]. Probe failures leave
    /// capacity unknown and never make an account eligible implicitly.
    pub async fn lease_for_turn_with_external_auth_and_probe<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        let excluded_account_ids = HashSet::new();
        self.lease_with_external_auth_and_probe(
            external_auth,
            SelectionStateDisposition::Commit,
            &excluded_account_ids,
            /*require_auto_selection*/ false,
            AccountRoutingConstraints::default(),
            probe,
        )
        .await
    }

    /// Acquires a turn lease after confirming availability of the saved assignment or a replacement.
    pub async fn lease_for_turn_with_external_auth_and_probe_and_assignment<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        assigned_account_id: Option<&AccountId>,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        let excluded_account_ids = HashSet::new();
        self.lease_with_external_auth_and_probe(
            external_auth,
            SelectionStateDisposition::Register,
            &excluded_account_ids,
            /*require_auto_selection*/ false,
            AccountRoutingConstraints {
                assigned_account_id,
                replacing_lease: None,
            },
            probe,
        )
        .await
    }

    /// Acquires a startup-prewarm lease without consuming the first real turn's switch state.
    ///
    /// Availability observations are shared normally, but the selected account remains unchanged
    /// until a real turn commits it and can surface the automatic-switch notice.
    pub async fn lease_for_startup_prewarm_with_external_auth_and_probe<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        self.lease_for_profile_preview(external_auth, /*assigned_account_id*/ None, probe)
            .await
    }

    /// Resolves authentication for context or prewarm work without occupying a running-turn slot.
    pub async fn lease_for_profile_preview<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        assigned_account_id: Option<&AccountId>,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        self.lease_with_external_auth_and_probe(
            external_auth,
            SelectionStateDisposition::Preview,
            &HashSet::new(),
            /*require_auto_selection*/ false,
            AccountRoutingConstraints {
                assigned_account_id,
                replacing_lease: None,
            },
            probe,
        )
        .await
    }

    /// Acquires a different automatically selected profile after a clean usage-limit rejection.
    ///
    /// Excluded profiles are never probed or selected. A process pin, disabled automatic
    /// selection, or a pool without another eligible profile returns `None` so the original
    /// provider error remains authoritative.
    pub async fn lease_for_usage_limit_failover_with_external_auth_and_probe<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        excluded_account_ids: &HashSet<AccountId>,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        if excluded_account_ids.is_empty() {
            return Ok(None);
        }
        self.lease_with_external_auth_and_probe(
            external_auth,
            SelectionStateDisposition::Commit,
            excluded_account_ids,
            /*require_auto_selection*/ true,
            AccountRoutingConstraints::default(),
            probe,
        )
        .await
    }

    /// Admit a running replacement with no previous admission marker.
    pub async fn lease_for_usage_limit_failover_with_external_auth_and_probe_and_assignment<
        Probe,
        ProbeFuture,
    >(
        &self,
        external_auth: RouterExternalAuthState,
        excluded_account_ids: &HashSet<AccountId>,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        if excluded_account_ids.is_empty() {
            return Ok(None);
        }
        self.lease_with_external_auth_and_probe(
            external_auth,
            SelectionStateDisposition::Register,
            excluded_account_ids,
            /*require_auto_selection*/ true,
            AccountRoutingConstraints {
                assigned_account_id: None,
                replacing_lease: None,
            },
            probe,
        )
        .await
    }

    /// The caller retains the old turn until the candidate passes any required diagnostic.
    /// Dropping or cancelling a provisional replacement leaves the original registration intact.
    pub async fn replace_rejected_turn_with_external_auth_and_probe<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        rejected_lease: &AuthManagerLease,
        excluded_account_ids: &HashSet<AccountId>,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        let Some(rejected_lease) = rejected_lease._account_lease.as_ref() else {
            return Ok(None);
        };
        self.lease_with_external_auth_and_probe(
            external_auth,
            SelectionStateDisposition::Register,
            excluded_account_ids,
            /*require_auto_selection*/ true,
            AccountRoutingConstraints {
                assigned_account_id: None,
                replacing_lease: Some(rejected_lease),
            },
            probe,
        )
        .await
    }

    pub(super) async fn lease_using_cached_capacity(
        &self,
        external_auth: RouterExternalAuthState,
        assigned_account_id: Option<&AccountId>,
        disposition: SelectionStateDisposition,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError> {
        let Some(router) = self
            .router_if_configured_with_external(external_auth)
            .await?
        else {
            return Ok(None);
        };
        match self
            .attempt_selection(
                &router,
                disposition,
                &HashSet::new(),
                /*require_auto_selection*/ false,
                AccountRoutingConstraints {
                    assigned_account_id,
                    replacing_lease: None,
                },
                /*attempted_probes*/ None,
            )
            .await?
        {
            SelectionAttempt::Lease(lease) => Ok(lease),
            SelectionAttempt::Probe(_) => unreachable!("cached selection cannot request a probe"),
        }
    }

    async fn lease_with_external_auth_and_probe<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        disposition: SelectionStateDisposition,
        excluded_account_ids: &HashSet<AccountId>,
        require_auto_selection: bool,
        routing: AccountRoutingConstraints<'_>,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        let Some(router) = self
            .router_if_configured_with_external(external_auth)
            .await?
        else {
            return Ok(None);
        };
        let mut attempted = HashSet::new();
        let mut probe_guard = None;
        loop {
            let account_id = match self
                .attempt_selection(
                    &router,
                    disposition,
                    excluded_account_ids,
                    require_auto_selection,
                    routing,
                    Some(&attempted),
                )
                .await
            {
                Ok(SelectionAttempt::Lease(lease)) => return Ok(lease),
                Ok(SelectionAttempt::Probe(account_id)) => account_id,
                Err(error) => {
                    let Some(retry_at) = error.penalty_retry_at().filter(|_| {
                        matches!(disposition, SelectionStateDisposition::Register)
                            && !self.defer_penalty_wait
                    }) else {
                        return Err(error);
                    };
                    // attempt_selection has dropped all cache and admission guards. Do not retain
                    // the coalesced probe permit while sleeping. Dropping this future cancels it.
                    drop(probe_guard.take());
                    attempted.clear();
                    // An account can be added, enabled or recover while we wait.
                    let delay = retry_at.saturating_sub(Utc::now().timestamp()).clamp(1, 60);
                    tokio::time::sleep(Duration::from_secs(delay as u64)).await;
                    continue;
                }
            };
            // Only callers needing fresh capacity wait here. After waiting, recheck both
            // capacity and admission because another caller may have refreshed or used a slot.
            if probe_guard.is_none() {
                probe_guard = Some(
                    self.inner
                        .selection_probe_lock
                        .acquire()
                        .await
                        .map_err(|_| router_state_error())?,
                );
                continue;
            }

            attempted.insert(account_id.clone());
            let lease = match router.lease_for_account(&account_id).await {
                Ok(lease) => lease,
                Err(
                    ProfileAuthRouterError::UnknownAccount
                    | ProfileAuthRouterError::DisabledAccount
                    | ProfileAuthRouterError::NotAuthenticated,
                ) => continue,
                Err(error) => return Err(error),
            };
            let Some(snapshots) = probe(AuthManagerLease::profile(lease))
                .await
                .filter(|items| !items.is_empty())
            else {
                continue;
            };
            let _ = self.record_rate_limits(account_id, Utc::now().timestamp(), snapshots);
        }
    }

    async fn attempt_selection(
        &self,
        router: &ProfileAuthRouter,
        disposition: SelectionStateDisposition,
        excluded_account_ids: &HashSet<AccountId>,
        require_auto_selection: bool,
        routing: AccountRoutingConstraints<'_>,
        attempted_probes: Option<&HashSet<AccountId>>,
    ) -> Result<SelectionAttempt, ProfileAuthRouterError> {
        router.reload_at_turn_boundary().await?;
        let registry = router.registry_snapshot()?;
        let process_pin = router.inner.process_pin.as_ref();
        if require_auto_selection && (process_pin.is_some() || !registry.auto_selection.enabled) {
            return Ok(SelectionAttempt::Lease(None));
        }
        let replacing_turn = if let Some(lease) = routing.replacing_lease {
            if !Arc::ptr_eq(&lease._registration.router, &router.inner) {
                return Ok(SelectionAttempt::Lease(None));
            }
            lease.turn_registration.as_deref()
        } else {
            None
        };
        let now = Utc::now().timestamp();
        let exclusions = self
            .inner
            .capacity_penalties
            .exclusions(self.model.as_deref(), now)
            .map_err(ProfileAuthRouterError::Authentication)?;
        let authenticated_accounts: HashSet<_> = router
            .manager_snapshot()?
            .into_iter()
            .filter(|(_, manager)| manager.auth_cached().is_some())
            .map(|(account_id, _)| account_id)
            .filter(|account_id| {
                !excluded_account_ids.contains(account_id)
                    && !exclusions.incompatible.contains(account_id)
            })
            .collect();
        let current_account_id = {
            let selected = self
                .inner
                .selected_account
                .lock()
                .map_err(|_| router_state_error())?;
            if self.chat.is_some()
                || selected.observed_default_account_id != registry.default_account_id
            {
                registry.default_account_id.clone()
            } else {
                selected
                    .account_id
                    .clone()
                    .or_else(|| registry.default_account_id.clone())
            }
        };
        let store = AccountHealthStore::new(&router.inner.root_home);
        let weekly_usage: HashMap<_, _> = authenticated_accounts
            .iter()
            .filter_map(|id| match store.usage(id, now) {
                Ok(usage) => Some((id.clone(), usage)),
                Err(error) => {
                    tracing::warn!(%error, "weekly consumption unavailable for account ranking");
                    None
                }
            })
            .collect();
        let cache = self
            .inner
            .limit_cache
            .lock()
            .map_err(|_| router_state_error())?;
        // Never hold the decision lock across a probe or a wait.
        let admission = matches!(disposition, SelectionStateDisposition::Register)
            .then(|| SharedTurnAdmission::lock(&router.inner.root_home))
            .transpose()?;
        let chat = self.chat.as_deref();
        let activity = admission
            .as_ref()
            .map(|admission| admission.activity(&registry, now, chat, replacing_turn))
            .transpose()?
            .unwrap_or_default();
        let register = |lease| match &admission {
            Some(admission) => admission.register_turn(lease, chat),
            None => Ok(lease),
        };
        let fixed_account_id = process_pin.or_else(|| {
            (!registry.auto_selection.enabled)
                .then_some(registry.default_account_id.as_ref())
                .flatten()
        });
        if let Some(account_id) = fixed_account_id {
            let lease = register(router.lease(&registry, account_id)?)?;
            if process_pin.is_none()
                && routing.assigned_account_id.is_none()
                && !matches!(disposition, SelectionStateDisposition::Preview)
            {
                self.update_selected_account(&registry, lease.account_id())?;
            }
            return Ok(SelectionAttempt::Lease(Some(lease)));
        } else if !registry.auto_selection.enabled {
            return Err(ProfileAuthRouterError::UnknownAccount);
        }

        // A running turn may establish exhaustion but cannot stand in for a fresh quota probe.
        let cache = cache.with_active_usage(activity.usage);
        let request = SelectionRequest {
            current_account_id: routing
                .assigned_account_id
                .or_else(|| routing.replacing_lease.map(AccountLease::account_id))
                .or(current_account_id.as_ref()),
            pinned_account_id: None,
            authenticated_accounts: &authenticated_accounts,
            relevant_limit_id: None,
            now,
            max_limit_age_seconds: MAX_LIMIT_AGE_SECONDS,
        };
        let constraints = SelectionConstraints {
            assigned_account_id: routing.assigned_account_id,
            running_turns: Some(&activity.running),
            repository_accounts: Some(&activity.repository_accounts),
            parent_account_id: activity
                .parent_account_id
                .as_ref()
                .or_else(|| chat.and_then(|chat| chat.parent_assignment.as_ref())),
            weekly_usage: Some(&weekly_usage),
            penalized_until: Some(&exclusions.penalized_until),
        };
        if let Some(attempted) = attempted_probes
            && let Some(account_id) =
                next_probe_target(&registry, &cache, &request, constraints, attempted)
        {
            return Ok(SelectionAttempt::Probe(account_id));
        }
        let result = router.lease_for_turn_with_authenticated_accounts_and_constraints(
            &cache,
            request,
            constraints,
        );
        let lease = match result {
            Err(
                error @ ProfileAuthRouterError::Selection(SelectionError::NoEligibleAccount {
                    ..
                }),
            ) => {
                // Quota reads are allowed for a blocked account only when no healthy choice
                // remains. Exhaustion, unknown capacity or model rejection never causes a wait.
                let mut earliest = None;
                for account in &registry.accounts {
                    let Some(&until) = exclusions.penalized_until.get(&account.id) else {
                        continue;
                    };
                    if !account.enabled
                        || !authenticated_accounts.contains(&account.id)
                        || !supports_automatic_selection(account.auth_mode)
                    {
                        continue;
                    }
                    match cache.automatic_capacity(account, None, now, MAX_LIMIT_AGE_SECONDS) {
                        AutomaticCapacity::Included | AutomaticCapacity::Credits => {
                            earliest =
                                Some(earliest.map_or(until, |previous: i64| previous.min(until)));
                        }
                        AutomaticCapacity::Unknown(_)
                            if attempted_probes
                                .is_some_and(|attempted| !attempted.contains(&account.id)) =>
                        {
                            return Ok(SelectionAttempt::Probe(account.id.clone()));
                        }
                        AutomaticCapacity::Reached(_) | AutomaticCapacity::Unknown(_) => {}
                    }
                }
                if let Some(retry_at) = earliest {
                    return Err(ProfileAuthRouterError::Selection(
                        SelectionError::AllPenalized { retry_at },
                    ));
                }
                if require_auto_selection {
                    return Ok(SelectionAttempt::Lease(None));
                }
                return Err(error);
            }
            result => result?,
        };
        let lease = register(lease)?;
        if !matches!(disposition, SelectionStateDisposition::Preview) {
            self.update_selected_account(&registry, lease.account_id())?;
        }
        Ok(SelectionAttempt::Lease(Some(lease)))
    }

    fn update_selected_account(
        &self,
        registry: &AccountRegistry,
        account_id: &AccountId,
    ) -> Result<(), ProfileAuthRouterError> {
        let mut selected = self
            .inner
            .selected_account
            .lock()
            .map_err(|_| router_state_error())?;
        selected.account_id = Some(account_id.clone());
        selected.observed_default_account_id = registry.default_account_id.clone();
        Ok(())
    }
}
