use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;

use chrono::Utc;
use codex_account_registry::AccountId;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;
use codex_account_selection::AccountLimitCache;
use codex_account_selection::AutomaticCapacity;
use codex_account_selection::CacheUpdate;
use codex_account_selection::Eligibility;
use codex_account_selection::LimitCacheError;
use codex_account_selection::SelectionConstraints;
use codex_account_selection::SelectionError;
use codex_account_selection::SelectionRequest;
use codex_account_selection::supports_automatic_selection;
use codex_protocol::protocol::RateLimitSnapshot;

use super::AccountLease;
use super::AuthManagerLease;
use super::MAX_LIMIT_AGE_SECONDS;
use super::ProfileAuthRouter;
use super::ProfileAuthRouterError;
use super::RouterExternalAuthState;
use super::SharedProfileAuthRouter;
use super::router_state_error;
use super::turn_admission::SharedTurnAdmission;
use super::turn_admission::TurnActivity;
use super::turn_admission::TurnRoutingLimits;
use super::turn_admission::TurnUsageObservation;

struct ProbeSelectionState {
    registry: AccountRegistry,
    current_account_id: Option<AccountId>,
    authenticated_accounts: HashSet<AccountId>,
    activity: TurnActivity,
    cache: AccountLimitCache,
    penalty_counts: HashMap<AccountId, usize>,
    now: i64,
}

#[derive(Clone, Copy)]
enum SelectionStateDisposition {
    Commit,
    Preview,
}

#[derive(Clone, Copy, Default)]
struct AccountRoutingConstraints<'a> {
    assigned_account_id: Option<&'a AccountId>,
    limits: Option<TurnRoutingLimits>,
}

impl SharedProfileAuthRouter {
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

    /// Acquires a turn lease, retaining automatic chat assignments and applying account
    /// pool constraints after probing. Manual default changes apply to the next unpinned turn.
    pub async fn lease_for_turn_with_external_auth_and_probe_and_assignment<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        assigned_account_id: Option<&AccountId>,
        max_accounts: usize,
        usage_threshold_percent: u8,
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
            AccountRoutingConstraints {
                assigned_account_id,
                limits: Some(TurnRoutingLimits {
                    max_accounts,
                    usage_threshold_percent,
                }),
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
                limits: None,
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

    /// Acquires a different automatically selected profile after a usage-limit rejection while
    /// applying the configured account-pool and usage-threshold limits.
    pub async fn lease_for_usage_limit_failover_with_external_auth_and_probe_and_assignment<
        Probe,
        ProbeFuture,
    >(
        &self,
        external_auth: RouterExternalAuthState,
        excluded_account_ids: &HashSet<AccountId>,
        max_accounts: usize,
        usage_threshold_percent: u8,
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
            AccountRoutingConstraints {
                assigned_account_id: None,
                limits: Some(TurnRoutingLimits {
                    max_accounts,
                    usage_threshold_percent,
                }),
            },
            probe,
        )
        .await
    }

    pub(super) async fn lease_using_cached_capacity(
        &self,
        external_auth: RouterExternalAuthState,
        assigned_account_id: Option<&AccountId>,
        limits: Option<TurnRoutingLimits>,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError> {
        let Some(router) = self
            .router_if_configured_with_external(external_auth)
            .await?
        else {
            return Ok(None);
        };
        let state = self
            .probe_selection_state(&router, &HashSet::new(), limits)
            .await?;
        self.finish_selection(
            &router,
            state,
            SelectionStateDisposition::Commit,
            /*require_auto_selection*/ false,
            AccountRoutingConstraints {
                assigned_account_id,
                limits,
            },
        )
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
        if require_auto_selection && router.inner.process_pin.is_some() {
            return Ok(None);
        }
        let mut attempted = excluded_account_ids.clone();
        let initial = self
            .probe_selection_state(&router, excluded_account_ids, routing.limits)
            .await?;
        if next_probe_target(
            &router,
            &initial,
            &attempted,
            routing,
            require_auto_selection,
        )
        .is_none()
        {
            return self.finish_selection(
                &router,
                initial,
                disposition,
                require_auto_selection,
                routing,
            );
        }

        // A probe never holds the turn admission lock. Only callers needing fresh capacity
        // wait here, and they recheck the observations after another caller refreshes them.
        let _probe_guard = self
            .inner
            .selection_probe_lock
            .acquire()
            .await
            .map_err(|_| router_state_error())?;
        loop {
            let state = self
                .probe_selection_state(&router, excluded_account_ids, routing.limits)
                .await?;
            let Some(account_id) =
                next_probe_target(&router, &state, &attempted, routing, require_auto_selection)
            else {
                return self.finish_selection(
                    &router,
                    state,
                    disposition,
                    require_auto_selection,
                    routing,
                );
            };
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

    async fn probe_selection_state(
        &self,
        router: &ProfileAuthRouter,
        excluded_account_ids: &HashSet<AccountId>,
        limits: Option<TurnRoutingLimits>,
    ) -> Result<ProbeSelectionState, ProfileAuthRouterError> {
        router.reload_at_turn_boundary().await?;
        let registry = router.registry_snapshot()?;
        let authenticated_accounts = router
            .manager_snapshot()?
            .into_iter()
            .filter(|(_, manager)| manager.auth_cached().is_some())
            .map(|(account_id, _)| account_id)
            .filter(|account_id| !excluded_account_ids.contains(account_id))
            .collect();
        let current_account_id = {
            let selected = self
                .inner
                .selected_account
                .lock()
                .map_err(|_| router_state_error())?;
            if selected.observed_default_account_id != registry.default_account_id {
                registry.default_account_id.clone()
            } else {
                selected
                    .account_id
                    .clone()
                    .or_else(|| registry.default_account_id.clone())
            }
        };
        let cache = self
            .inner
            .limit_cache
            .lock()
            .map_err(|_| router_state_error())?
            .clone();
        let now = Utc::now().timestamp();
        let penalty_counts = self
            .inner
            .capacity_penalties
            .active_penalty_counts(now)
            .map_err(ProfileAuthRouterError::Authentication)?;
        let activity = limits
            .map(|limits| {
                SharedTurnAdmission::lock(&router.inner.root_home)?.activity(
                    &registry,
                    now,
                    limits.usage_threshold_percent,
                )
            })
            .transpose()?
            .unwrap_or_default();
        Ok(ProbeSelectionState {
            registry,
            current_account_id,
            authenticated_accounts,
            activity,
            cache,
            penalty_counts,
            now,
        })
    }

    fn finish_selection(
        &self,
        router: &ProfileAuthRouter,
        state: ProbeSelectionState,
        disposition: SelectionStateDisposition,
        require_auto_selection: bool,
        routing: AccountRoutingConstraints<'_>,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError> {
        let mut pool = self
            .inner
            .assigned_accounts
            .lock()
            .map_err(|_| router_state_error())?;
        let cache = self
            .inner
            .limit_cache
            .lock()
            .map_err(|_| router_state_error())?;
        let now = Utc::now().timestamp();
        let registry = &state.registry;
        let process_pin = router.inner.process_pin.as_ref();
        if require_auto_selection && (process_pin.is_some() || !registry.auto_selection.enabled) {
            return Ok(None);
        }
        let admission = routing
            .limits
            .map(|_| SharedTurnAdmission::lock(&router.inner.root_home))
            .transpose()?;
        let mut activity = admission
            .as_ref()
            .zip(routing.limits)
            .map(|(admission, limits)| {
                admission.activity(registry, now, limits.usage_threshold_percent)
            })
            .transpose()?
            .unwrap_or_default();
        let mut assigned = HashSet::new();
        if let Some(limits) = routing.limits {
            activity.limited.extend(
                activity
                    .running
                    .keys()
                    .filter(|account_id| {
                        cache.usage_above_threshold(
                            account_id,
                            None,
                            now,
                            MAX_LIMIT_AGE_SECONDS,
                            limits.usage_threshold_percent,
                        )
                    })
                    .cloned(),
            );
            if process_pin.is_none() && registry.auto_selection.enabled {
                let mut candidates = registry.enabled_by_priority();
                candidates.sort_by_key(|account| !activity.running.contains_key(&account.id));
                assigned.extend(
                    candidates
                        .into_iter()
                        .filter(|account| {
                            state.authenticated_accounts.contains(&account.id)
                                && supports_automatic_selection(account.auth_mode)
                                && match cache.automatic_capacity(
                                    account,
                                    None,
                                    now,
                                    MAX_LIMIT_AGE_SECONDS,
                                ) {
                                    AutomaticCapacity::Included | AutomaticCapacity::Credits => {
                                        pool.contains(&account.id)
                                            || activity.running.contains_key(&account.id)
                                    }
                                    AutomaticCapacity::Unknown(_) => {
                                        activity.running.contains_key(&account.id)
                                    }
                                    AutomaticCapacity::Reached(_) => false,
                                }
                        })
                        .take(limits.max_accounts)
                        .map(|account| account.id.clone()),
                );
            }
        }
        let assigned_account_id = routing.assigned_account_id.filter(|account_id| {
            registry.auto_selection.enabled && !state.penalty_counts.contains_key(*account_id)
        });
        let fixed_account_id = process_pin.or(assigned_account_id).or_else(|| {
            (!registry.auto_selection.enabled)
                .then_some(registry.default_account_id.as_ref())
                .flatten()
        });
        if let Some(account_id) = fixed_account_id {
            let lease = router.lease(registry, account_id)?;
            let automatic_capacity = registry
                .accounts
                .iter()
                .find(|account| {
                    process_pin.is_none()
                        && registry.auto_selection.enabled
                        && routing.limits.is_some()
                        && &account.id == account_id
                        && supports_automatic_selection(account.auth_mode)
                })
                .map(|account| cache.automatic_capacity(account, None, now, MAX_LIMIT_AGE_SECONDS));
            if !matches!(automatic_capacity, Some(AutomaticCapacity::Reached(_))) {
                let lease = match admission.as_ref().zip(routing.limits) {
                    Some((admission, limits)) => {
                        if activity.limited.contains(account_id) {
                            return Err(ProfileAuthRouterError::Selection(
                                SelectionError::TurnCapacityInUse,
                            ));
                        }
                        let lease = admission.register_turn(lease)?;
                        if matches!(
                            automatic_capacity,
                            Some(AutomaticCapacity::Included | AutomaticCapacity::Credits)
                        ) && assigned.len() < limits.max_accounts
                        {
                            assigned.insert(account_id.clone());
                            *pool = assigned;
                        }
                        lease
                    }
                    None => lease,
                };
                if process_pin.is_none()
                    && routing.assigned_account_id.is_none()
                    && matches!(disposition, SelectionStateDisposition::Commit)
                {
                    self.update_selected_account(registry, lease.account_id())?;
                }
                return Ok(Some(lease));
            }
        } else if !registry.auto_selection.enabled {
            return Err(ProfileAuthRouterError::UnknownAccount);
        }

        let available_accounts = state
            .authenticated_accounts
            .difference(&activity.limited)
            .cloned()
            .collect();
        let request = SelectionRequest {
            current_account_id: routing
                .assigned_account_id
                .or(state.current_account_id.as_ref()),
            pinned_account_id: None,
            authenticated_accounts: &available_accounts,
            relevant_limit_id: None,
            now,
            max_limit_age_seconds: MAX_LIMIT_AGE_SECONDS,
        };
        let constraints = match routing.limits {
            Some(limits) => SelectionConstraints {
                assigned_account_ids: Some(&assigned),
                running_turns: Some(&activity.running),
                penalty_counts: Some(&state.penalty_counts),
                max_accounts: Some(limits.max_accounts),
                usage_threshold_percent: None,
            },
            None => SelectionConstraints::default(),
        };
        let result = router.lease_for_turn_with_authenticated_accounts_and_constraints(
            &cache,
            request.clone(),
            constraints,
        );
        let mut lease = match result {
            Err(ProfileAuthRouterError::Selection(SelectionError::NoEligibleAccount {
                ..
            })) if require_auto_selection => return Ok(None),
            Err(
                error @ ProfileAuthRouterError::Selection(SelectionError::NoEligibleAccount {
                    ..
                }),
            ) if routing.limits.is_some() => {
                if routing
                    .limits
                    .is_some_and(|limits| assigned.len() == limits.max_accounts)
                    && !assigned.is_empty()
                    && assigned.is_subset(&activity.limited)
                {
                    return Err(ProfileAuthRouterError::Selection(
                        SelectionError::TurnCapacityInUse,
                    ));
                }
                let without_usage_cap = SelectionRequest {
                    authenticated_accounts: &state.authenticated_accounts,
                    ..request
                };
                if codex_account_selection::select_account_with_constraints(
                    registry,
                    &cache,
                    without_usage_cap,
                    constraints,
                )
                .is_ok()
                {
                    return Err(ProfileAuthRouterError::Selection(
                        SelectionError::TurnCapacityInUse,
                    ));
                }
                return Err(error);
            }
            result => result?,
        };
        if let Some(admission) = admission {
            lease = admission.register_turn(lease)?;
            assigned.insert(lease.account_id().clone());
            *pool = assigned;
        }
        if matches!(disposition, SelectionStateDisposition::Commit) {
            self.update_selected_account(registry, lease.account_id())?;
        }
        Ok(Some(lease))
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

fn next_probe_target(
    router: &ProfileAuthRouter,
    state: &ProbeSelectionState,
    attempted: &HashSet<AccountId>,
    routing: AccountRoutingConstraints<'_>,
    require_auto_selection: bool,
) -> Option<AccountId> {
    let process_pin = router.inner.process_pin.as_ref();
    if require_auto_selection && (process_pin.is_some() || !state.registry.auto_selection.enabled) {
        return None;
    }
    let assigned_account_id = routing.assigned_account_id.filter(|account_id| {
        state.registry.auto_selection.enabled && !state.penalty_counts.contains_key(*account_id)
    });
    let fixed_account_id = process_pin.or(assigned_account_id).or_else(|| {
        (!state.registry.auto_selection.enabled)
            .then_some(state.registry.default_account_id.as_ref())
            .flatten()
    });
    if let Some(account_id) = fixed_account_id
        && let Some(account) = state
            .registry
            .accounts
            .iter()
            .find(|account| &account.id == account_id)
    {
        let capacity =
            state
                .cache
                .automatic_capacity(account, None, state.now, MAX_LIMIT_AGE_SECONDS);
        if process_pin.is_some()
            || !state.registry.auto_selection.enabled
            || routing.limits.is_none()
            || !matches!(capacity, AutomaticCapacity::Reached(_))
        {
            return (routing.limits.is_some()
                && account.enabled
                && state.authenticated_accounts.contains(account_id)
                && supports_automatic_selection(account.auth_mode)
                && !attempted.contains(account_id)
                && !state.activity.limited.contains(account_id)
                && (state.activity.running.contains_key(account_id)
                    || (process_pin.is_none() && state.registry.auto_selection.enabled))
                && matches!(capacity, AutomaticCapacity::Unknown(_)))
            .then(|| account_id.clone());
        }
    }
    if !state.registry.auto_selection.enabled || process_pin.is_some() {
        return None;
    }

    let can_start = |account_id: &AccountId| {
        !state.activity.limited.contains(account_id)
            && !routing.limits.is_some_and(|limits| {
                state.activity.running.contains_key(account_id)
                    && state.cache.usage_above_threshold(
                        account_id,
                        None,
                        state.now,
                        MAX_LIMIT_AGE_SECONDS,
                        limits.usage_threshold_percent,
                    )
            })
    };
    let rank = |account: &AccountMetadata| {
        let penalty = if routing.limits.is_some() {
            state
                .penalty_counts
                .get(&account.id)
                .copied()
                .unwrap_or_default()
        } else {
            0
        };
        (std::cmp::Reverse(penalty), account.priority)
    };
    let mut highest_eligible_rank = None;
    if let Some(current_id) = state.current_account_id.as_ref()
        && let Some(current) = state
            .registry
            .accounts
            .iter()
            .find(|account| &account.id == current_id)
        && current.enabled
        && state.authenticated_accounts.contains(current_id)
        && supports_automatic_selection(current.auth_mode)
        && can_start(current_id)
    {
        match state.cache.eligibility(
            current_id,
            /*relevant_limit_id*/ None,
            state.now,
            MAX_LIMIT_AGE_SECONDS,
        ) {
            Eligibility::Eligible => highest_eligible_rank = Some(rank(current)),
            Eligibility::Unknown(_) if !attempted.contains(current_id) => {
                return Some(current_id.clone());
            }
            Eligibility::Reached(_) | Eligibility::Unknown(_) => {}
        }
    }

    for account in state.registry.enabled_by_priority() {
        if Some(&account.id) == state.current_account_id.as_ref()
            || !state.authenticated_accounts.contains(&account.id)
            || !supports_automatic_selection(account.auth_mode)
            || !can_start(&account.id)
        {
            continue;
        }
        // Probing must follow the selector's penalty rank too: an unpenalized
        // lower-priority account can displace a penalized current account. The
        // registry is sorted only by ordinary priority, so keep scanning peers.
        let account_rank = rank(account);
        if highest_eligible_rank.is_some_and(|best| account_rank < best) {
            continue;
        }
        match state.cache.eligibility(
            &account.id,
            /*relevant_limit_id*/ None,
            state.now,
            MAX_LIMIT_AGE_SECONDS,
        ) {
            Eligibility::Eligible => highest_eligible_rank = Some(account_rank),
            Eligibility::Unknown(_) if !attempted.contains(&account.id) => {
                return Some(account.id.clone());
            }
            Eligibility::Reached(_) | Eligibility::Unknown(_) => {}
        }
    }
    None
}
