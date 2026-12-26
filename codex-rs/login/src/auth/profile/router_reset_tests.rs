use super::*;
use pretty_assertions::assert_eq;

#[cfg(unix)]
#[tokio::test]
#[serial(codex_auth_env)]
async fn fresh_saved_chats_keep_their_own_account_as_new_capacity_appears() {
    let home = tempdir().expect("home");
    let mut accounts = ["a", "b", "c", "d", "e", "ja-vr-ae", "peer", "backup"]
        .map(|alias| seed_chatgpt_account(home.path(), alias));
    accounts[5].priority = 2;
    accounts[6].priority = 2;
    accounts[7].priority = 1;
    seed_registry(home.path(), accounts.to_vec(), /*default*/ 0);
    RegistryStore::new(home.path())
        .compare_and_swap(/*expected_generation*/ 0, |registry| {
            registry.auto_selection.enabled = true;
        })
        .expect("enable auto selection");
    let shared = SharedProfileAuthRouter::new(config(home.path()));
    let now = Utc::now().timestamp();
    let mut turns = Vec::new();
    for account in &accounts[..5] {
        shared
            .record_rate_limits(account.id.clone(), now, vec![limits(10.0)])
            .expect("cache high priority");
    }
    for account in &accounts[..5] {
        let turn = shared
            .lease_for_turn_with_external_auth_and_assignment(
                RouterExternalAuthState::default(),
                Some(&account.id),
            )
            .await
            .expect("admit initial turn")
            .expect("lease");
        assert_eq!(turn.account_id(), &account.id);
        turns.push(turn);
    }
    for account in &accounts[5..] {
        let mut weekly = limits(0.0);
        let window = weekly.primary.as_mut().expect("primary");
        window.window_minutes = Some(10_080);
        window.resets_at = Some(now + 604_800);
        shared
            .record_rate_limits(account.id.clone(), now, vec![weekly])
            .expect("full week");
    }
    for account in &accounts[..2] {
        let next = shared
            .lease_for_turn_with_external_auth_and_probe_and_assignment(
                RouterExternalAuthState::default(),
                Some(&account.id),
                |_| async { panic!("saved account has confirmed capacity") },
            )
            .await
            .expect("select saved profile")
            .expect("lease");
        assert!(!next.automatic_switched());
        assert_eq!(next.account_id(), &account.id);
        turns.push(next);
    }
    let router = shared.require_router().await.expect("router");
    assert_eq!(router.running_turn_counts().expect("counts").len(), 5);
}

#[cfg(unix)]
#[tokio::test]
#[serial(codex_auth_env)]
async fn selection_probe_compares_all_peers_then_rechecks_resets_on_the_next_turn() {
    let home = tempdir().expect("home");
    let current = seed_chatgpt_account(home.path(), "current");
    let mut peers = [
        seed_chatgpt_account(home.path(), "peer-a"),
        seed_chatgpt_account(home.path(), "peer-b"),
    ];
    peers.sort_by(|left, right| left.id.cmp(&right.id));
    let [earlier, later] = peers;
    let mut lower = seed_chatgpt_account(home.path(), "lower");
    lower.priority = 1;
    seed_registry(
        home.path(),
        vec![
            current.clone(),
            earlier.clone(),
            later.clone(),
            lower.clone(),
        ],
        /*default*/ 0,
    );
    RegistryStore::new(home.path())
        .compare_and_swap(
            /*expected_generation*/ 0,
            |registry| registry.auto_selection.enabled = true,
        )
        .expect("enable auto selection");
    let shared = SharedProfileAuthRouter::new_with_external_auth(
        config(home.path()),
        RouterExternalAuthState::default(),
        AuthManager::from_auth_for_testing(CodexAuth::from_api_key("upstream")),
    );
    shared
        .record_rate_limits(
            current.id.clone(),
            Utc::now().timestamp(),
            vec![limits(/*used_percent*/ 10.0)],
        )
        .expect("cache current");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let calls_for_probe = Arc::clone(&calls);
    let later_id = later.id.clone();
    let first = shared
        .lease_for_turn_with_external_auth_and_probe(
            RouterExternalAuthState::default(),
            move |lease| {
                let id = lease.account_id().expect("profile lease").clone();
                calls_for_probe.lock().expect("calls").push(id.clone());
                let mut snapshot = limits(/*used_percent*/ 10.0);
                snapshot.primary.as_mut().expect("primary").resets_at =
                    Some(Utc::now().timestamp() + if id == later_id { 3_600 } else { 1_800 });
                async move { Some(vec![snapshot]) }
            },
        )
        .await
        .expect("selection")
        .expect("first lease");
    assert_eq!(first.account_id(), &later.id);
    assert!(first.automatic_switched());
    assert_eq!(
        *calls.lock().expect("calls"),
        vec![earlier.id, later.id.clone()]
    );

    shared.remove_rate_limits(&current.id);
    let mut updated = limits(/*used_percent*/ 10.0);
    updated.primary.as_mut().expect("primary").resets_at = Some(Utc::now().timestamp() + 7_200);
    shared
        .record_rate_limits(current.id.clone(), Utc::now().timestamp(), vec![updated])
        .expect("cache updated reset");
    let second = shared
        .lease_for_turn_with_external_auth_and_probe(
            RouterExternalAuthState::default(),
            |_lease| async { panic!("fresh winning-tier peers do not need probes") },
        )
        .await
        .expect("next selection")
        .expect("second lease");
    assert_eq!(second.account_id(), &current.id);
    assert!(second.automatic_switched());
    assert_eq!(first.account_id(), &later.id);
}

#[cfg(unix)]
#[tokio::test]
#[serial(codex_auth_env)]
async fn shared_usage_without_a_reset_expires_at_the_probe_horizon() {
    let home = tempdir().expect("home");
    let account = seed_chatgpt_account(home.path(), "unknown-reset");
    seed_registry(home.path(), vec![account.clone()], /*default*/ 0);
    let first = SharedProfileAuthRouter::new(config(home.path()));
    let second = SharedProfileAuthRouter::new(config(home.path()));
    let mut snapshot = limits(90.0);
    snapshot.primary.as_mut().expect("usage window").resets_at = None;
    first
        .record_rate_limits(
            account.id.clone(),
            Utc::now().timestamp() - MAX_LIMIT_AGE_SECONDS - 1,
            vec![snapshot],
        )
        .expect("record stale usage");
    let first = first
        .lease_for_turn_with_external_auth_and_assignment(
            RouterExternalAuthState::default(),
            /*assigned_account_id*/ None,
        )
        .await
        .expect("first turn can start")
        .expect("first lease");
    let second = second
        .lease_for_turn_with_external_auth_and_assignment(
            RouterExternalAuthState::default(),
            /*assigned_account_id*/ None,
        )
        .await
        .expect("stale usage with no reset permits a second turn")
        .expect("second lease");
    assert_eq!(
        (first.account_id(), second.account_id()),
        (&account.id, &account.id)
    );
}

#[cfg(unix)]
#[tokio::test]
#[serial(codex_auth_env)]
async fn actual_exhaustion_refreshes_the_next_tier_without_displacing_a_healthy_sibling() {
    let home = tempdir().expect("home");
    let mut busy = seed_chatgpt_account(home.path(), "busy");
    let next = seed_chatgpt_account(home.path(), "next");
    let mut lower = seed_chatgpt_account(home.path(), "lower");
    busy.priority += 1;
    lower.priority -= 1;
    seed_registry(
        home.path(),
        vec![busy.clone(), next.clone(), lower.clone()],
        /*default*/ 0,
    );
    RegistryStore::new(home.path())
        .compare_and_swap(/*expected_generation*/ 0, |registry| {
            registry.auto_selection.enabled = true;
        })
        .expect("enable auto selection");
    let shared = SharedProfileAuthRouter::new(config(home.path()));
    let observed_at = Utc::now().timestamp();
    shared
        .record_rate_limits(busy.id.clone(), observed_at, vec![limits(90.0)])
        .expect("record busy account usage");
    shared
        .record_rate_limits(
            next.id.clone(),
            observed_at - MAX_LIMIT_AGE_SECONDS - 1,
            vec![limits(10.0)],
        )
        .expect("record stale lower tier usage");
    shared
        .record_rate_limits(lower.id.clone(), observed_at, vec![limits(10.0)])
        .expect("record the lower priority account's fresh capacity");
    let first = shared
        .lease_for_turn_with_external_auth_and_assignment(
            RouterExternalAuthState::default(),
            /*assigned_account_id*/ None,
        )
        .await
        .expect("select highest priority")
        .expect("first lease");
    let historical = shared
        .lease_for_turn_with_external_auth_and_assignment(
            RouterExternalAuthState::default(),
            Some(&lower.id),
        )
        .await
        .expect("select the assigned lower priority account")
        .expect("historical lease");
    assert_eq!(historical.account_id(), &lower.id);
    drop(historical);

    let retained = shared
        .lease_for_turn_with_external_auth_and_probe_and_assignment(
            RouterExternalAuthState::default(),
            Some(&busy.id),
            |_| async { panic!("a healthy saved assignment needs no other probe") },
        )
        .await
        .expect("retain busy")
        .expect("busy lease");
    assert_eq!(retained.account_id(), first.account_id());
    shared
        .record_usage_limit_rejection(busy.id.clone(), observed_at, limits(100.0))
        .expect("exhaust busy account");
    let next_id = next.id.clone();
    let second = shared
        .lease_for_turn_with_external_auth_and_probe_and_assignment(
            RouterExternalAuthState::default(),
            Some(&busy.id),
            move |lease| {
                assert_eq!(lease.account_id(), Some(&next_id));
                async { Some(vec![limits(10.0)]) }
            },
        )
        .await
        .expect("select next available priority")
        .expect("second lease");
    assert_eq!(
        (first.account_id(), second.account_id()),
        (&busy.id, &next.id)
    );
    let third = shared
        .lease_for_turn_with_external_auth_and_probe_and_assignment(
            RouterExternalAuthState::default(),
            Some(&lower.id),
            |_| async { panic!("both allowed profiles have fresh capacity observations") },
        )
        .await
        .expect("retain the healthy lower priority assignment")
        .expect("third lease");
    assert_eq!(third.account_id(), &lower.id);
}
