use pretty_assertions::assert_eq;
use std::ops::ControlFlow;

use super::*;
use crate::AccountManagementError;
use crate::ManagedAccountUpdate;
use crate::ProfileAuthCommitError;
use crate::update_managed_account;

#[tokio::test]
#[serial(codex_auth_env)]
async fn persistent_removal_rejects_reactivation_and_routes_assigned_threads_to_fallback() {
    let home = tempdir().expect("home");
    let a = seed_chatgpt_account(home.path(), "a");
    let b = seed_chatgpt_account(home.path(), "b");
    seed_registry(home.path(), vec![a.clone(), b.clone()], /*default*/ 0);
    let store = RegistryStore::new(home.path());
    store
        .compare_and_swap(/*expected_generation*/ 0, |registry| {
            registry.auto_selection.enabled = true;
        })
        .expect("enable auto selection");
    let config = config(home.path());
    let shared = SharedProfileAuthRouter::new_with_external_auth(
        config.clone(),
        RouterExternalAuthState::default(),
        AuthManager::from_auth_for_testing(CodexAuth::from_api_key("upstream")),
    );
    for account in [&a, &b] {
        shared
            .record_rate_limits(
                account.id.clone(),
                Utc::now().timestamp(),
                vec![limits(10.0)],
            )
            .expect("record capacity");
    }
    let turn = shared
        .lease_for_turn_with_external_auth_and_assignment(
            RouterExternalAuthState::default(),
            Some(&a.id),
            /*max_accounts*/ 1,
            /*usage_threshold_percent*/ 90,
        )
        .await
        .expect("route first turn")
        .expect("lease first account");
    assert_eq!(turn.account_id(), &a.id);
    assert_eq!(
        ProfileAuthRouter::remove_persistent_account_when_idle(&config, &a, Some(1), || {
            ControlFlow::Break(())
        },)
        .expect("queue removal"),
        None
    );
    assert_eq!(
        update_managed_account(
            &config,
            ManagedAccountUpdate::Enable {
                account: a.alias.to_string()
            },
            /*expected_generation*/ 2,
        ),
        Err(AccountManagementError::AccountUnavailable),
    );
    assert!(matches!(
        ProfileAuthRouter::open_persistent(config, Some(a.id.clone())).await,
        Err(ProfileAuthRouterError::DisabledAccount)
    ));
    // Disabling alpha for new turns must not free its running slot early.
    assert!(matches!(
        shared
            .lease_for_turn_with_external_auth_and_assignment(
                RouterExternalAuthState::default(),
                Some(&a.id),
                /*max_accounts*/ 1,
                /*usage_threshold_percent*/ 90,
            )
            .await,
        Err(ProfileAuthRouterError::Selection(
            SelectionError::TurnCapacityInUse
        ))
    ));
    let next = shared
        .lease_for_turn_with_external_auth_and_assignment(
            RouterExternalAuthState::default(),
            Some(&a.id),
            /*max_accounts*/ 2,
            /*usage_threshold_percent*/ 90,
        )
        .await
        .expect("route assigned thread")
        .expect("fallback lease");
    assert_eq!(next.account_id(), &b.id);
    drop(turn);
    assert_eq!(store.read().expect("read registry").accounts, vec![b]);
}

#[tokio::test]
async fn persistent_removal_recovers_after_exit_without_deleting_a_replacement() {
    enum Recovery {
        Reopen,
        StaleAdmission,
        Replacement,
    }
    for recovery in [
        Recovery::Reopen,
        Recovery::StaleAdmission,
        Recovery::Replacement,
    ] {
        let replaced = matches!(recovery, Recovery::Replacement);
        let home = tempdir().expect("home");
        let (account, _) = seed_account(home.path(), "a", "a");
        seed_registry(home.path(), vec![account.clone()], /*default*/ 0);
        let config = config(home.path());
        let profile = ProfileAuthStorage::new(
            home.path(),
            account.id.clone(),
            AuthCredentialsStoreMode::File,
            AuthKeyringBackendKind::Direct,
        )
        .expect("profile");
        let selecting = ProfileAuthRouter::open_persistent(config.clone(), None)
            .await
            .expect("capture earlier registry");
        let before = selecting.registry_snapshot().expect("earlier registry");
        // Simulate process exit: the OS releases this lock without running a lease destructor.
        let holder = acquire_profile_use(profile.profile_home()).expect("hold profile");
        let queued = ProfileAuthRouter::remove_persistent_account_when_idle(
            &config,
            &account,
            Some(0),
            || ControlFlow::Break(()),
        )
        .expect("queue removal");
        assert_eq!(queued, None);
        drop(holder);
        assert!(matches!(
            profile.replace_auth_and_metadata(&auth("replacement")),
            Err(ProfileAuthCommitError::AccountInUse)
        ));
        assert!(profile.save(&auth("replacement")).is_err());
        let store = RegistryStore::new(home.path());
        if replaced {
            store
                .compare_and_swap(/*expected_generation*/ 1, |registry| {
                    registry.accounts[0].created_at += chrono::Duration::seconds(1);
                })
                .expect("replace identity");
            let guard = profile.acquire_lock().expect("lock external replacement");
            profile
                .save_with_guard(&guard, &auth("replacement"))
                .expect("new credentials");
        }
        if matches!(recovery, Recovery::StaleAdmission) {
            assert!(matches!(
                selecting.lease(&before, &account.id),
                Err(ProfileAuthRouterError::DisabledAccount)
            ));
        } else {
            ProfileAuthRouter::open_for_management(config)
                .await
                .expect("recover");
        }
        if replaced {
            assert_eq!(
                profile.load().expect("stored auth"),
                Some(auth("replacement"))
            );
            assert_eq!(store.read().expect("registry").accounts.len(), 1);
        } else {
            assert_eq!(profile.load().expect("stored auth"), None);
            assert!(store.read().expect("registry").accounts.is_empty());
            assert!(!profile.removal_pending().expect("intent removed"));
        }
    }
}
