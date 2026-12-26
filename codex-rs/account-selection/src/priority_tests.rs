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
    let choose = |cache: &AccountLimitCache| {
        select_account(
            &registry,
            cache,
            request(Some(&alpha.id), /*pinned*/ None, &authenticated),
        )
        .expect("rank a new chat")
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
                vec![snapshot("codex", /*used_percent*/ 20.0), auxiliary],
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
fn assignment_then_parent_then_repository_precede_general_ranking() {
    let parent = account("parent", /*priority*/ 1);
    let first = account("first", /*priority*/ 20);
    let second = account("second", /*priority*/ 20);
    let outside = account("outside", /*priority*/ 500);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.accounts = vec![
        parent.clone(),
        first.clone(),
        second.clone(),
        outside.clone(),
    ];
    let authenticated = registry
        .accounts
        .iter()
        .map(|account| account.id.clone())
        .collect();
    let repository = HashSet::from([parent.id.clone(), first.id.clone(), second.id.clone()]);
    let mut cache = AccountLimitCache::default();
    for account in &registry.accounts {
        let mut limits = snapshot("codex", /*used_percent*/ 99.5);
        if account.id == outside.id {
            limits.primary.as_mut().expect("weekly").resets_at = Some(605_900);
        }
        cache
            .update(account.id.clone(), /*observed_at*/ 1_000, vec![limits])
            .expect("cache limits");
    }
    for (saved, parent_hour, first_hour, second_hour, expected) in [
        (
            Some(&second.id),
            Some(0.0),
            Some(0.1),
            Some(5.0),
            &second.id,
        ),
        (None, Some(0.549_999), Some(0.1), Some(0.3), &parent.id),
        (None, Some(0.55), Some(0.1), Some(0.3), &first.id),
        (None, None, Some(0.54), Some(0.01), &second.id),
        (None, Some(0.8), Some(0.55), None, &outside.id),
        (None, None, None, None, &outside.id),
    ] {
        let usage = [
            (&parent.id, parent_hour),
            (&first.id, first_hour),
            (&second.id, second_hour),
        ]
        .map(|(id, last_hour_percent)| {
            (
                id.clone(),
                codex_account_registry::WeeklyUsage {
                    last_hour_percent,
                    ..Default::default()
                },
            )
        })
        .into_iter()
        .collect();
        let selection = select_account_with_constraints(
            &registry,
            &cache,
            request(saved, /*pinned*/ None, &authenticated),
            SelectionConstraints {
                assigned_account_id: saved,
                parent_account_id: Some(&parent.id),
                repository_accounts: Some(&repository),
                weekly_usage: Some(&usage),
                ..Default::default()
            },
        )
        .expect("choose an account");
        assert_eq!(&selection.account_id, expected);
    }
}

#[test]
fn general_ranking_respects_priority_then_rates_load_and_remaining_quota() {
    let a = account("a", /*priority*/ 1_000);
    let b = account("b", /*priority*/ 1_000);
    let mut registry = AccountRegistry::default();
    registry.auto_selection.enabled = true;
    registry.accounts = vec![a.clone(), b.clone()];
    let authenticated = HashSet::from([a.id.clone(), b.id.clone()]);
    let mut cache = AccountLimitCache::default();
    for (account, used) in [(&a, 99.99), (&b, 91.25)] {
        cache
            .update(
                account.id.clone(),
                /*observed_at*/ 1_000,
                vec![snapshot("codex", used)],
            )
            .expect("capacity below actual exhaustion");
    }
    for (priority, hour, average, turns, expected) in [
        (1_001, None, None, 3, &a.id),
        (1_000, Some(0.55), Some(0.0), 0, &b.id),
        (1_000, None, Some(0.0), 0, &b.id),
        (1_000, Some(0.54), None, 0, &b.id),
        (1_000, Some(0.54), Some(0.1), 3, &a.id),
        (1_000, Some(0.01), Some(0.2), 0, &a.id),
        (1_000, Some(0.01), Some(0.2), 1, &b.id),
    ] {
        registry.accounts[0].priority = priority;
        let usage = HashMap::from([
            (
                a.id.clone(),
                codex_account_registry::WeeklyUsage {
                    last_hour_percent: hour,
                    average_hour_percent: average,
                    ..Default::default()
                },
            ),
            (
                b.id.clone(),
                codex_account_registry::WeeklyUsage {
                    last_hour_percent: Some(0.1),
                    average_hour_percent: Some(0.2),
                    ..Default::default()
                },
            ),
        ]);
        let running = HashMap::from([(a.id.clone(), turns), (b.id.clone(), 1)]);
        let result = select_account_with_constraints(
            &registry,
            &cache,
            request(Some(&a.id), /*pinned*/ None, &authenticated),
            SelectionConstraints {
                weekly_usage: Some(&usage),
                running_turns: Some(&running),
                ..Default::default()
            },
        )
        .expect("select a new chat");
        assert_eq!(&result.account_id, expected);
    }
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
            ..Default::default()
        },
    )
    .expect("selection");
    assert_eq!(selection.account_id, peer.id);
}

#[test]
fn an_active_penalty_excludes_even_a_saved_high_priority_account() {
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
    let penalties = HashMap::from([(current.id.clone(), 1_101)]);
    let selection = select_account_with_constraints(
        &registry,
        &cache,
        request(Some(&current.id), None, &authenticated),
        SelectionConstraints {
            assigned_account_id: Some(&current.id),
            penalized_until: Some(&penalties),
            ..Default::default()
        },
    )
    .expect("selection");
    assert_eq!(selection.account_id, peer.id);
}
