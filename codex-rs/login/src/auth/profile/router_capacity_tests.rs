//! Exercise admission through real profile leases, live markers and persisted penalties.

#![cfg(unix)]

use super::*;
use codex_protocol::ThreadId;
use pretty_assertions::assert_eq;
use std::time::Duration;

#[tokio::test]
#[serial(codex_auth_env)]
async fn unpenalized_backup_is_probed_and_exhaustion_does_not_wait() {
    let home = tempdir().expect("home");
    let mut current = seed_chatgpt_account(home.path(), "current");
    let backup = seed_chatgpt_account(home.path(), "backup");
    current.priority += 1;
    seed_registry(
        home.path(),
        vec![current.clone(), backup.clone()],
        /*default*/ 0,
    );
    RegistryStore::new(home.path())
        .compare_and_swap(
            /*expected_generation*/ 0,
            |registry| registry.auto_selection.enabled = true,
        )
        .expect("enable auto selection");
    let shared = SharedProfileAuthRouter::new(config(home.path()));
    let now = Utc::now().timestamp();
    shared
        .record_rate_limits(current.id.clone(), now, vec![limits(10.0)])
        .expect("current limits");
    shared
        .record_model_capacity_outcome(&current.id, ModelCapacityOutcome::AudioProbeRejected, now)
        .expect("penalize current");
    let lease = shared
        .lease_for_turn_with_external_auth_and_probe_and_assignment(
            RouterExternalAuthState::default(),
            Some(&current.id),
            |lease| {
                assert_eq!(lease.account_id(), Some(&backup.id));
                async { Some(vec![limits(10.0)]) }
            },
        )
        .await
        .expect("select backup")
        .expect("profile");
    assert_eq!(lease.account_id(), &backup.id);
    drop(lease);
    for account in [&current, &backup] {
        shared
            .record_usage_limit_rejection(account.id.clone(), Utc::now().timestamp(), limits(100.0))
            .expect("reject quota");
        assert!(!shared.has_available_quota(&account.id, Utc::now().timestamp()));
    }
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        shared.lease_for_turn_with_external_auth_and_probe_and_assignment(
            RouterExternalAuthState::default(),
            Some(&current.id),
            |_| async { panic!("fresh limits") },
        ),
    )
    .await
    .expect("exhausted pool returns promptly");
    assert!(matches!(
        result,
        Err(ProfileAuthRouterError::Selection(
            SelectionError::NoEligibleAccount { .. }
        ))
    ));
}

#[tokio::test]
#[serial(codex_auth_env)]
async fn all_penalized_defers_until_first_fully_available_expiry_and_releases_guards() {
    let home = tempdir().expect("home");
    let current = seed_chatgpt_account(home.path(), "current");
    let backup = seed_chatgpt_account(home.path(), "backup");
    seed_registry(
        home.path(),
        vec![current.clone(), backup.clone()],
        /*default*/ 0,
    );
    RegistryStore::new(home.path())
        .compare_and_swap(
            /*expected_generation*/ 0,
            |registry| registry.auto_selection.enabled = true,
        )
        .expect("enable auto selection");
    let shared = SharedProfileAuthRouter::new(config(home.path()));
    let now = Utc::now().timestamp();
    for (account, seconds) in [(&current, 60), (&current, 120), (&backup, 90)] {
        shared
            .record_model_capacity_outcome(
                &account.id,
                ModelCapacityOutcome::LongOverload {
                    penalty_seconds: seconds,
                },
                now,
            )
            .expect("record penalty");
    }
    let probe = |_| async { Some(vec![limits(10.0)]) };
    let blocked = shared
        .clone()
        .defer_penalty_wait()
        .lease_for_turn_with_external_auth_and_probe_and_assignment(
            RouterExternalAuthState::default(),
            Some(&current.id),
            probe,
        )
        .await
        .expect_err("defer waiting to a cancellable task");
    assert_eq!(blocked.penalty_retry_at(), Some(now + 90));
    shared.remove_rate_limits(&backup.id);
    let refreshed = Notify::new();
    let waiting = shared.lease_for_turn_with_external_auth_and_probe_and_assignment(
        RouterExternalAuthState::default(),
        Some(&current.id),
        |_| async {
            refreshed.notify_one();
            Some(vec![limits(10.0)])
        },
    );
    tokio::pin!(waiting);
    // Exercise contention after the probe has acquired the permit. Sampling
    // the lock a fixed time after startup can catch a slow credential reload.
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = &mut waiting => panic!("unexpected admission: {result:?}"),
            _ = async {
                refreshed.notified().await;
                let _guard = shared.inner.selection_probe_lock.acquire().await.expect("permit");
            } => {}
        }
    })
    .await
    .expect("another selector can proceed while the first awaits penalty expiry");
    assert!(
        active_account_turns(home.path())
            .expect("no leases while waiting")
            .is_empty()
    );
    let preview = shared
        .lease_for_profile_preview(RouterExternalAuthState::default(), Some(&current.id), probe)
        .await
        .expect_err("preview never sleeps or uses a penalized lease");
    assert_eq!(preview.penalty_retry_at(), Some(now + 90));
}

#[tokio::test]
#[serial(codex_auth_env)]
async fn active_parent_and_repository_follow_measured_quota_across_routers() {
    let home = tempdir().expect("home");
    let mut parent = seed_chatgpt_account(home.path(), "parent");
    let mut peer = seed_chatgpt_account(home.path(), "peer");
    let outside = seed_chatgpt_account(home.path(), "outside");
    parent.priority = 1;
    peer.priority = 2;
    seed_registry(
        home.path(),
        vec![parent.clone(), peer.clone(), outside.clone()],
        /*default*/ 2,
    );
    RegistryStore::new(home.path())
        .compare_and_swap(
            /*expected_generation*/ 0,
            |registry| registry.auto_selection.enabled = true,
        )
        .expect("enable auto selection");
    let owner = SharedProfileAuthRouter::new(config(home.path()));
    let worker = SharedProfileAuthRouter::new(config(home.path()));
    let now = Utc::now().timestamp();
    for account in [&parent, &peer, &outside] {
        for (router, at, percent) in [(&owner, now - 60, 90.0), (&worker, now, 90.1)] {
            let mut snapshot = limits(percent);
            snapshot.primary.as_mut().expect("main").window_minutes = Some(10_080);
            router
                .record_rate_limits(account.id.clone(), at, vec![snapshot])
                .expect("weekly usage");
        }
    }
    let parent_id = ThreadId::new();
    let peer_id = ThreadId::new();
    let repo = Some("repo_shared".to_string());
    let external = RouterExternalAuthState::default();
    let parent_turn = owner
        .for_chat(parent_id, None, repo.clone(), None)
        .lease_for_turn_with_external_auth_and_assignment(external, Some(&parent.id))
        .await
        .expect("select parent")
        .expect("parent lease");
    let peer_turn = owner
        .for_chat(peer_id, None, repo.clone(), None)
        .lease_for_turn_with_external_auth_and_assignment(external, Some(&peer.id))
        .await
        .expect("select peer")
        .expect("peer lease");
    assert_eq!(
        active_account_turns(home.path()).expect("live threads"),
        HashMap::from([
            (parent.id.clone(), vec![Some(parent_id)]),
            (peer.id.clone(), vec![Some(peer_id)]),
        ])
    );
    for (parent_hint, repository, expected) in [
        (Some(parent_id), repo.clone(), &parent.id),
        (None, repo.clone(), &peer.id),
        (Some(parent_id), Some("repo_other".to_string()), &outside.id),
        (Some(parent_id), None, &outside.id),
    ] {
        let turn = worker
            .for_chat(ThreadId::new(), parent_hint, repository, None)
            .lease_for_turn_with_external_auth_and_assignment(external, None)
            .await
            .expect("select new chat")
            .expect("lease");
        assert_eq!(turn.account_id(), expected);
    }
    drop((parent_turn, peer_turn));
    assert!(
        active_account_turns(home.path())
            .expect("released turns")
            .is_empty()
    );
}
