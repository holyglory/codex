use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

use chrono::Utc;
use codex_account_registry::AccountId;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;
use codex_account_selection::AccountLimitCache;
use codex_account_selection::AutomaticCapacity;
use codex_account_selection::CacheUpdate;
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
use super::ProfileSelection;
use super::RouterExternalAuthState;
use super::SharedProfileAuthRouter;
use super::router_state_error;
use super::turn_admission::SharedTurnAdmission;
use super::turn_admission::TurnRoutingLimits;
use super::turn_admission::TurnUsageObservation;

enum SelectionAttempt {
    Lease(Option<AccountLease>),
    Probe(AccountId),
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
    replacing_lease: Option<&'a AccountLease>,
}

impl SharedProfileAuthRouter {
    /// Rank automatic candidates for the exact model about to be requested.
    pub fn for_model(&self, model: &str) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            model: Some(Arc::from(model)),
        }
    }

    /// Deprioritize this account for one model without changing its quota or priority.
    pub fn record_model_access_rejection(
        &self,
        account_id: &AccountId,
        model: &str,
        observed_at: i64,
    ) -> Result<i64, ProfileAuthRouterError> {
        self.inner.capacity_penalties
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

    /// Acquires a turn lease, preferring automatic chat assignments and applying account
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
                limits: None,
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
                replacing_lease: None,
            },
            probe,
        )
        .await
    }

    /// Replaces the rejected turn's admission marker only after an eligible backup starts.
    pub async fn replace_rejected_turn_with_external_auth_and_probe<Probe, ProbeFuture>(
        &self,
        external_auth: RouterExternalAuthState,
        rejected_lease: &AuthManagerLease,
        excluded_account_ids: &HashSet<AccountId>,
        max_accounts: usize,
        usage_threshold_percent: u8,
        probe: Probe,
    ) -> Result<Option<AccountLease>, ProfileAuthRouterError>
    where
        Probe: Fn(AuthManagerLease) -> ProbeFuture + Send + Sync,
        ProbeFuture: Future<Output = Option<Vec<RateLimitSnapshot>>> + Send,
    {
        let Some(rejected_lease) = rejected_lease
            ._account_lease
            .as_ref()
            .filter(|lease| excluded_account_ids.contains(lease.account_id()))
        else {
            return Ok(None);
        };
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
        limits: Option<TurnRoutingLimits>,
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
                SelectionStateDisposition::Commit,
                &HashSet::new(),
                /*require_auto_selection*/ false,
                AccountRoutingConstraints {
                    assigned_account_id,
                    limits,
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
                .await?
            {
                SelectionAttempt::Lease(lease) => return Ok(lease),
                SelectionAttempt::Probe(account_id) => account_id,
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
            if !lease
                ._registration
                .router
                .ptr_eq(&Arc::downgrade(&router.inner))
            {
                return Ok(SelectionAttempt::Lease(None));
            }
            lease.turn_registration.as_deref()
        } else {
            None
        };
        let authenticated_accounts: HashSet<_> = router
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
        let penalty_counts = self
            .inner
            .capacity_penalties
            .active_penalty_counts(self.model.as_deref(), Utc::now().timestamp())
            .map_err(ProfileAuthRouterError::Authentication)?;
        let cache = self
            .inner
            .limit_cache
            .lock()
            .map_err(|_| router_state_error())?;
        // Decide whether to probe or admit from the same activity snapshot. The lock also
        // covers registration, including the transfer of a rejected turn's existing slot.
        let admission = routing
            .limits
            .map(|_| SharedTurnAdmission::lock(&router.inner.root_home))
            .transpose()?;
        let now = Utc::now().timestamp();
        let mut activity = admission
            .as_ref()
            .zip(routing.limits)
            .map(|(admission, limits)| {
                admission.activity(
                    &registry,
                    now,
                    limits.usage_threshold_percent,
                    replacing_turn,
                )
            })
            .transpose()?
            .unwrap_or_default();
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
        }

        let register = |lease| match &admission {
            Some(admission) => admission.register_turn(lease),
            None => Ok(lease),
        };
        let fixed_account_id = process_pin.or_else(|| {
            (!registry.auto_selection.enabled)
                .then_some(registry.default_account_id.as_ref())
                .flatten()
        });
        if let Some(account_id) = fixed_account_id {
            if let Some(attempted) = attempted_probes
                && activity.running.contains_key(account_id)
                && !activity.limited.contains(account_id)
                && authenticated_accounts.contains(account_id)
                && !attempted.contains(account_id)
                && let Some(account) = registry
                    .accounts
                    .iter()
                    .find(|account| &account.id == account_id)
                && account.enabled
                && supports_automatic_selection(account.auth_mode)
                && matches!(
                    cache.automatic_capacity(account, None, now, MAX_LIMIT_AGE_SECONDS),
                    AutomaticCapacity::Unknown(_)
                )
            {
                return Ok(SelectionAttempt::Probe(account_id.clone()));
            }
            let lease = router.lease(&registry, account_id)?;
            if activity.limited.contains(account_id) {
                return Err(ProfileAuthRouterError::Selection(
                    SelectionError::TurnCapacityInUse,
                ));
            }
            let lease = register(lease)?;
            if process_pin.is_none()
                && routing.assigned_account_id.is_none()
                && matches!(disposition, SelectionStateDisposition::Commit)
            {
                self.update_selected_account(&registry, lease.account_id())?;
            }
            return Ok(SelectionAttempt::Lease(Some(lease)));
        } else if !registry.auto_selection.enabled {
            return Err(ProfileAuthRouterError::UnknownAccount);
        }

        let pool_is_full = routing.limits.is_some_and(|limits| {
            limits.max_accounts > 0 && activity.running.len() >= limits.max_accounts
        });
        let available_accounts: HashSet<_> = authenticated_accounts
            .difference(&activity.limited)
            .filter(|account_id| !pool_is_full || activity.running.contains_key(*account_id))
            .cloned()
            .collect();
        if let Some(account_id) = routing.assigned_account_id
            && available_accounts.contains(account_id)
            && !penalty_counts.contains_key(account_id)
            && let Some(account) = registry
                .accounts
                .iter()
                .find(|account| &account.id == account_id)
            && account.enabled
            && supports_automatic_selection(account.auth_mode)
            && (routing.limits.is_none()
                || cache.automatic_capacity(account, None, now, MAX_LIMIT_AGE_SECONDS)
                    == AutomaticCapacity::Included)
        {
            let mut lease = register(router.lease(&registry, account_id)?)?;
            lease.selection = ProfileSelection::Automatic { switched: false };
            return Ok(SelectionAttempt::Lease(Some(lease)));
        }

        let request = SelectionRequest {
            current_account_id: routing
                .assigned_account_id
                .or_else(|| routing.replacing_lease.map(AccountLease::account_id))
                .or(current_account_id.as_ref()),
            pinned_account_id: None,
            authenticated_accounts: &available_accounts,
            relevant_limit_id: None,
            now,
            max_limit_age_seconds: MAX_LIMIT_AGE_SECONDS,
        };
        let constraints = match routing.limits {
            Some(_) => SelectionConstraints {
                running_turns: Some(&activity.running),
                penalty_counts: Some(&penalty_counts),
                ..SelectionConstraints::default()
            },
            None => SelectionConstraints {
                penalty_counts: self.model.as_ref().map(|_| &penalty_counts),
                ..SelectionConstraints::default()
            },
        };
        if let Some(attempted) = attempted_probes
            && let Some(account_id) =
                next_probe_target(&registry, &cache, &request, constraints, attempted)
        {
            return Ok(SelectionAttempt::Probe(account_id));
        }
        let result = router.lease_for_turn_with_authenticated_accounts_and_constraints(
            &cache,
            request.clone(),
            constraints,
        );
        let lease = match result {
            Err(ProfileAuthRouterError::Selection(SelectionError::NoEligibleAccount {
                ..
            })) if require_auto_selection => return Ok(SelectionAttempt::Lease(None)),
            Err(
                error @ ProfileAuthRouterError::Selection(SelectionError::NoEligibleAccount {
                    ..
                }),
            ) if routing.limits.is_some() => {
                let without_admission = SelectionRequest {
                    authenticated_accounts: &authenticated_accounts,
                    ..request
                };
                if (pool_is_full
                    && activity
                        .running
                        .keys()
                        .all(|account_id| activity.limited.contains(account_id)))
                    || codex_account_selection::select_account_with_constraints(
                        &registry,
                        &cache,
                        without_admission,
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
        let lease = register(lease)?;
        if matches!(disposition, SelectionStateDisposition::Commit) {
            self.update_selected_account(&registry, lease.account_id())?;
        }
        if let Some(replacing_turn) = replacing_turn {
            replacing_turn.release();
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

fn next_probe_target(
    registry: &AccountRegistry,
    cache: &AccountLimitCache,
    request: &SelectionRequest<'_>,
    constraints: SelectionConstraints<'_>,
    attempted: &HashSet<AccountId>,
) -> Option<AccountId> {
    let capacity = |account: &AccountMetadata| {
        cache.automatic_capacity(
            account,
            request.relevant_limit_id,
            request.now,
            request.max_limit_age_seconds,
        )
    };
    let rank = |account: &AccountMetadata| {
        let penalty = constraints
            .penalty_counts
            .and_then(|counts| counts.get(&account.id).copied())
            .unwrap_or_default();
        (std::cmp::Reverse(penalty), account.priority)
    };
    let mut highest_eligible_rank = None;
    if let Some(current_id) = request.current_account_id
        && let Some(current) = registry
            .accounts
            .iter()
            .find(|account| &account.id == current_id)
        && current.enabled
        && request.authenticated_accounts.contains(current_id)
        && supports_automatic_selection(current.auth_mode)
    {
        match capacity(current) {
            AutomaticCapacity::Included => highest_eligible_rank = Some(rank(current)),
            AutomaticCapacity::Unknown(_) if !attempted.contains(current_id) => {
                return Some(current_id.clone());
            }
            AutomaticCapacity::Credits
            | AutomaticCapacity::Reached(_)
            | AutomaticCapacity::Unknown(_) => {}
        }
    }

    for account in registry.enabled_by_priority() {
        if Some(&account.id) == request.current_account_id
            || !request.authenticated_accounts.contains(&account.id)
            || !supports_automatic_selection(account.auth_mode)
        {
            continue;
        }
        // The registry is sorted by ordinary priority. A lower-priority account may still
        // outrank a penalized account. Keep checking while an unknown tier can beat the best
        // included capacity, including peers that could otherwise trigger credit spending.
        let account_rank = rank(account);
        if highest_eligible_rank.is_some_and(|best| account_rank < best) {
            continue;
        }
        match capacity(account) {
            AutomaticCapacity::Included => highest_eligible_rank = Some(account_rank),
            AutomaticCapacity::Unknown(_) if !attempted.contains(&account.id) => {
                return Some(account.id.clone());
            }
            AutomaticCapacity::Credits
            | AutomaticCapacity::Reached(_)
            | AutomaticCapacity::Unknown(_) => {}
        }
    }
    None
}
