use super::*;
use pretty_assertions::assert_eq;

#[test]
fn equal_priority_prefers_even_a_small_reset_advantage() {
    let current = account("current", /*priority*/ 1_000);
    let peer = account("peer", /*priority*/ 1_000);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.add_account(current.clone()).expect("add current");
    registry.add_account(peer.clone()).expect("add peer");
    let authenticated = HashSet::from([current.id.clone(), peer.id.clone()]);

    for (current_reset, peer_reset, expected) in [
        (Some(2_000), Some(3_000), &peer.id),
        (Some(3_000), Some(2_000), &current.id),
        (Some(2_000), Some(2_000), &current.id),
        (Some(2_000), Some(2_001), &peer.id),
        (Some(2_000), Some(2_060), &peer.id),
        (Some(2_000), Some(2_599), &peer.id),
        (None, Some(3_000), &peer.id),
        (Some(2_000), None, &current.id),
        (None, None, &current.id),
        (Some(2_000), Some(i64::MAX), &peer.id),
    ] {
        let mut cache = AccountLimitCache::default();
        for (account, reset) in [(&current, current_reset), (&peer, peer_reset)] {
            let mut limits = snapshot("codex", /*used_percent*/ 10.0);
            limits.primary.as_mut().expect("primary").resets_at = reset;
            cache
                .update(account.id.clone(), /*observed_at*/ 1_000, vec![limits])
                .expect("cache limits");
        }
        assert_eq!(
            select_account(
                &registry,
                &cache,
                request(Some(&current.id), /*pinned*/ None, &authenticated),
            ),
            Ok(SelectionDecision {
                account_id: expected.clone(),
                switched: expected != &current.id,
                reason: SelectionReason::CurrentEligible,
            }),
            "current reset {current_reset:?}, peer reset {peer_reset:?}"
        );
    }
}

#[test]
fn same_second_stream_replaces_the_probe_reset_before_the_next_chat_turn() {
    let alpha = account("alpha", /*priority*/ 1_000);
    let gamma = account("gamma", /*priority*/ 1_000);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.accounts = vec![alpha.clone(), gamma.clone()];
    let authenticated = HashSet::from([alpha.id.clone(), gamma.id.clone()]);
    let running = HashMap::from([(alpha.id.clone(), 1)]);
    let choose = |cache: &AccountLimitCache| {
        select_account_with_constraints(
            &registry,
            cache,
            request(Some(&alpha.id), /*pinned*/ None, &authenticated),
            SelectionConstraints {
                assigned_account_id: Some(&alpha.id),
                running_turns: Some(&running),
                max_accounts: Some(1),
                ..SelectionConstraints::default()
            },
        )
        .expect("rank the saved chat")
        .account_id
    };
    let weekly = |seconds: i64| {
        let mut limits = snapshot("codex", /*used_percent*/ 5.0);
        let window = limits.primary.as_mut().expect("weekly");
        window.window_minutes = Some(10_080);
        window.resets_at = Some(1_000 + seconds);
        limits
    };
    let mut cache = AccountLimitCache::default();
    let auxiliary = snapshot("spark", /*used_percent*/ 99.0);
    cache
        .update(
            alpha.id.clone(),
            /*observed_at*/ 1_000,
            vec![weekly(518_400), auxiliary.clone()],
        )
        .expect("probe alpha");
    cache
        .update(
            gamma.id.clone(),
            /*observed_at*/ 1_000,
            vec![weekly(432_000)],
        )
        .expect("probe gamma");
    assert_eq!(choose(&cache), alpha.id);
    let mut stream = weekly(3_600);
    stream.spend_control_reached = None;
    assert_eq!(
        cache.observe(
            alpha.id.clone(),
            /*observed_at*/ 999,
            vec![stream.clone()]
        ),
        Err(LimitCacheError::OlderObservation)
    );
    assert_eq!(
        cache.observe(alpha.id.clone(), /*observed_at*/ 1_000, vec![stream]),
        Ok(CacheUpdate::Updated)
    );
    assert_eq!(choose(&cache), gamma.id);
    assert_eq!(
        cache.fresh_snapshot(
            &alpha.id,
            Some("spark"),
            /*now*/ 1_100,
            /*max_age_seconds*/ 300
        ),
        Ok(&auxiliary)
    );
    assert_eq!(
        cache.observe(
            alpha.id.clone(),
            /*observed_at*/ 1_000,
            vec![weekly(518_400)]
        ),
        Err(LimitCacheError::ConflictingObservation)
    );
    assert_eq!(choose(&cache), gamma.id);
}

#[test]
fn reset_ranking_uses_the_next_used_main_quota_window() {
    let current = account("current", /*priority*/ 1_000);
    let peer = account("peer", /*priority*/ 1_000);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.add_account(current.clone()).expect("add current");
    registry.add_account(peer.clone()).expect("add peer");
    let authenticated = HashSet::from([current.id.clone(), peer.id.clone()]);

    for (primary_used, primary_reset, expected) in [
        (0.0, Some(1_500), &peer.id),
        (10.0, Some(1_500), &current.id),
        (10.0, None, &peer.id),
    ] {
        let mut main = snapshot("codex", primary_used);
        main.primary.as_mut().expect("primary").resets_at = primary_reset;
        main.secondary = Some(RateLimitWindow {
            used_percent: 20.0,
            window_minutes: Some(10_080),
            resets_at: Some(3_000),
        });
        let mut auxiliary = snapshot("spark", /*used_percent*/ 25.0);
        auxiliary.primary.as_mut().expect("primary").resets_at = Some(605_900);
        let mut cache = AccountLimitCache::default();
        cache
            .update(
                current.id.clone(),
                /*observed_at*/ 1_000,
                vec![snapshot("codex", /*used_percent*/ 10.0), auxiliary],
            )
            .expect("cache current");
        cache
            .update(peer.id.clone(), /*observed_at*/ 1_000, vec![main])
            .expect("cache peer");
        let mut selection = request(Some(&current.id), /*pinned*/ None, &authenticated);
        selection.relevant_limit_id = None;
        assert_eq!(
            select_account(&registry, &cache, selection),
            Ok(SelectionDecision {
                account_id: expected.clone(),
                switched: expected != &current.id,
                reason: SelectionReason::CurrentEligible,
            })
        );
    }
}

#[test]
fn later_resets_do_not_override_priority_eligibility_or_pins() {
    let current = account("current", /*priority*/ 2_000);
    let peer = account("peer", /*priority*/ 1_000);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.add_account(current.clone()).expect("add current");
    registry.add_account(peer.clone()).expect("add peer");
    let authenticated = HashSet::from([current.id.clone(), peer.id.clone()]);
    let mut cache = AccountLimitCache::default();
    let mut peer_limits = snapshot("codex", /*used_percent*/ 10.0);
    peer_limits.primary.as_mut().expect("primary").resets_at = Some(3_000);
    cache
        .update(
            current.id.clone(),
            /*observed_at*/ 1_000,
            vec![snapshot("codex", /*used_percent*/ 10.0)],
        )
        .expect("cache current");
    cache
        .update(
            peer.id.clone(),
            /*observed_at*/ 1_000,
            vec![peer_limits],
        )
        .expect("cache peer");
    let selection = request(Some(&current.id), /*pinned*/ None, &authenticated);
    assert_eq!(
        select_account(&registry, &cache, selection),
        Ok(SelectionDecision {
            account_id: current.id.clone(),
            switched: false,
            reason: SelectionReason::CurrentEligible,
        })
    );
    registry.accounts[1].priority = current.priority;
    let mut higher = registry.clone();
    higher.accounts[1].priority += 1;
    cache.remove(&peer.id);
    let mut peer_limits = snapshot("codex", /*used_percent*/ 10.0);
    peer_limits.primary.as_mut().expect("primary").resets_at = Some(2_599);
    cache
        .update(
            peer.id.clone(),
            /*observed_at*/ 1_000,
            vec![peer_limits],
        )
        .expect("cache higher-priority peer");
    assert_eq!(
        select_account(
            &higher,
            &cache,
            request(Some(&current.id), /*pinned*/ None, &authenticated),
        ),
        Ok(SelectionDecision {
            account_id: peer.id.clone(),
            switched: true,
            reason: SelectionReason::CurrentEligible,
        })
    );
    assert_eq!(
        select_account(
            &registry,
            &cache,
            request(Some(&current.id), Some(&current.id), &authenticated),
        ),
        Ok(SelectionDecision {
            account_id: current.id.clone(),
            switched: false,
            reason: SelectionReason::Pinned,
        })
    );
    for observed_at in [700, 1_000] {
        cache.remove(&peer.id);
        let mut limits = snapshot("codex", /*used_percent*/ 100.0);
        limits.primary.as_mut().expect("primary").resets_at = Some(3_000);
        cache
            .update(peer.id.clone(), observed_at, vec![limits])
            .expect("cache unavailable peer");
        assert_eq!(
            select_account(
                &registry,
                &cache,
                request(Some(&current.id), /*pinned*/ None, &authenticated),
            ),
            Ok(SelectionDecision {
                account_id: current.id.clone(),
                switched: false,
                reason: SelectionReason::CurrentEligible,
            })
        );
    }
}

#[test]
fn full_week_precedes_a_higher_priority_saved_assignment_only_while_fresh() {
    let high = account("high", /*priority*/ 1_000);
    let low = account("ja-vr-ae", /*priority*/ 1);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.accounts = vec![high.clone(), low.clone()];
    let authenticated = HashSet::from([high.id.clone(), low.id.clone()]);
    let running = HashMap::from([(low.id.clone(), 2)]);
    for (used, observed_at, advertised, expected) in [
        (10.0, 1_100, 604_739, &high.id),
        (10.0, 1_100, 604_740, &low.id),
        (10.0, 1_100, 604_741, &low.id),
        (10.0, 1_100, 604_900, &low.id),
        (10.0, 1_000, 604_800, &high.id),
        (0.0, 1_000, 604_799, &high.id),
        (0.0, 800, 604_800, &low.id),
        (0.0, 799, 604_800, &high.id),
        (100.0, 1_100, 604_800, &high.id),
    ] {
        let mut cache = AccountLimitCache::default();
        cache
            .update(
                high.id.clone(),
                /*observed_at*/ 1_000,
                vec![snapshot("codex", 10.0)],
            )
            .expect("cache high");
        let mut weekly = snapshot("codex", used);
        let window = weekly.primary.as_mut().expect("primary");
        window.window_minutes = Some(10_080);
        window.resets_at = Some(observed_at + advertised);
        cache
            .update(low.id.clone(), observed_at, vec![weekly])
            .expect("cache low");
        for max_accounts in [1, 5] {
            let selection = select_account_with_constraints(
                &registry,
                &cache,
                request(Some(&high.id), /*pinned*/ None, &authenticated),
                SelectionConstraints {
                    assigned_account_id: Some(&high.id),
                    max_accounts: Some(max_accounts),
                    running_turns: Some(&running),
                    ..SelectionConstraints::default()
                },
            )
            .expect("selection");
            assert_eq!(
                &selection.account_id, expected,
                "usage {used}, observation {observed_at}, reset {advertised}, cap {max_accounts}"
            );
        }
    }
}

#[test]
fn pool_membership_precedes_load_and_is_independent_of_weekly_probe_order() {
    let mut accounts =
        ["a", "b", "c", "d", "e", "f"].map(|alias| account(alias, /*priority*/ 1_000));
    accounts.sort_by(|left, right| left.id.cmp(&right.id));
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.accounts = accounts.iter().rev().cloned().collect();
    let authenticated = accounts.iter().map(|account| account.id.clone()).collect();
    let mut running = HashMap::new();
    let mut weekly = AccountLimitCache::default();
    let mut ordinary = AccountLimitCache::default();
    for (index, account) in accounts.iter().enumerate() {
        running.insert(account.id.clone(), 5 - index);
        let offset = i64::try_from(index).expect("index");
        let observed_at = 1_000 + offset;
        let mut limits = snapshot("codex", /*used_percent*/ 0.0);
        let window = limits.primary.as_mut().expect("primary");
        window.window_minutes = Some(10_080);
        window.resets_at = Some(observed_at + 604_800);
        weekly
            .update(account.id.clone(), observed_at, vec![limits])
            .expect("cache weekly");
        let mut limits = snapshot("codex", /*used_percent*/ 10.0);
        limits.primary.as_mut().expect("primary").resets_at = Some(3_000 - offset);
        ordinary
            .update(account.id.clone(), observed_at, vec![limits])
            .expect("cache ordinary");
    }
    for cache in [&weekly, &ordinary] {
        for (limit, assigned, expected) in [(1, 5, 0), (5, 5, 4), (5, 1, 1)] {
            let saved = &accounts[assigned].id;
            let selection = select_account_with_constraints(
                &registry,
                cache,
                request(Some(saved), /*pinned*/ None, &authenticated),
                SelectionConstraints {
                    assigned_account_id: Some(saved),
                    running_turns: Some(&running),
                    max_accounts: Some(limit),
                    ..SelectionConstraints::default()
                },
            )
            .expect("selection");
            assert_eq!(selection.account_id, accounts[expected].id);
        }
    }
}

#[test]
fn thresholded_account_with_running_turn_is_skipped() {
    let busy = account("busy", /*priority*/ 1_000);
    let available = account("available", /*priority*/ 1_000);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.add_account(busy.clone()).expect("add busy");
    registry
        .add_account(available.clone())
        .expect("add available");
    let authenticated = HashSet::from([busy.id.clone(), available.id.clone()]);
    let mut cache = AccountLimitCache::default();
    cache
        .update(busy.id.clone(), 1_000, vec![snapshot("codex", 95.0)])
        .expect("cache busy");
    cache
        .update(available.id.clone(), 1_000, vec![snapshot("codex", 95.0)])
        .expect("cache available");
    let running = HashMap::from([(busy.id, 1), (available.id.clone(), 0)]);
    let selection = select_account_with_constraints(
        &registry,
        &cache,
        request(None, None, &authenticated),
        SelectionConstraints {
            assigned_account_id: None,
            running_turns: Some(&running),
            penalty_counts: None,
            max_accounts: None,
            usage_threshold_percent: Some(90),
        },
    )
    .expect("selection");
    assert_eq!(selection.account_id, available.id);
}

#[test]
fn a_busy_current_account_does_not_override_a_less_busy_peer() {
    let current = account("current", /*priority*/ 1_000);
    let peer = account("peer", /*priority*/ 1_000);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.add_account(current.clone()).expect("add current");
    registry.add_account(peer.clone()).expect("add peer");
    let authenticated = HashSet::from([current.id.clone(), peer.id.clone()]);
    let mut cache = AccountLimitCache::default();
    for candidate in [&current, &peer] {
        cache
            .update(candidate.id.clone(), 1_000, vec![snapshot("codex", 10.0)])
            .expect("cache limits");
    }
    let running = HashMap::from([(current.id.clone(), 2), (peer.id.clone(), 0)]);
    let selection = select_account_with_constraints(
        &registry,
        &cache,
        request(Some(&current.id), None, &authenticated),
        SelectionConstraints {
            assigned_account_id: None,
            running_turns: Some(&running),
            penalty_counts: None,
            max_accounts: None,
            usage_threshold_percent: None,
        },
    )
    .expect("selection");
    assert_eq!(selection.account_id, peer.id);
}

#[test]
fn lower_penalty_precedes_priority() {
    let current = account("current", /*priority*/ 1_000);
    let peer = account("peer", /*priority*/ 1);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.add_account(current.clone()).expect("add current");
    registry.add_account(peer.clone()).expect("add peer");
    let authenticated = HashSet::from([current.id.clone(), peer.id.clone()]);
    let mut cache = AccountLimitCache::default();
    for candidate in [&current, &peer] {
        cache
            .update(candidate.id.clone(), 1_000, vec![snapshot("codex", 10.0)])
            .expect("cache limits");
    }
    let penalties = HashMap::from([(current.id.clone(), 1)]);
    let selection = select_account_with_constraints(
        &registry,
        &cache,
        request(Some(&current.id), None, &authenticated),
        SelectionConstraints {
            assigned_account_id: None,
            running_turns: None,
            penalty_counts: Some(&penalties),
            max_accounts: None,
            usage_threshold_percent: None,
        },
    )
    .expect("selection");
    assert_eq!(selection.account_id, peer.id);
}
