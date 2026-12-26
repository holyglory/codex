use super::*;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;
use codex_account_registry::RegistryStore;
use codex_account_registry::RegistryStoreError;
use codex_config::types::AuthCredentialsStoreMode;
use codex_login::AuthDotJson;
use codex_login::AuthKeyringBackendKind;
use codex_login::CodexAuth;
use codex_login::ProfileAuthRouterError;
use codex_login::ProfileAuthStorage;
use codex_protocol::auth::AuthMode;
use pretty_assertions::assert_eq;
use serde_json::json;

/// The public chat fixture does not expose RegularTask's boundary after a sampling loop returns.
/// Exercise its repeated auth-selection boundary using real leases and retained turn contexts.
#[tokio::test]
#[serial_test::serial(codex_auth_env)]
async fn rejected_profiles_survive_same_turn_reentry_and_authentication_forks() -> anyhow::Result<()>
{
    let home = tempfile::tempdir()?;
    let mut accounts = Vec::new();
    for alias in ["a", "b"] {
        let account = AccountMetadata::new(alias.parse()?, AuthMode::Chatgpt, chrono::Utc::now());
        let auth: AuthDotJson = serde_json::from_value(json!({
            "auth_mode": "chatgpt", "tokens": {"id_token":"e30.e30.signature",
                "access_token":format!("{alias}-access"), "refresh_token":"refresh",
                "account_id":format!("{alias}-workspace")},
            "last_refresh":chrono::Utc::now()
        }))?;
        ProfileAuthStorage::new(
            home.path(),
            account.id.clone(),
            AuthCredentialsStoreMode::File,
            AuthKeyringBackendKind::Direct,
        )?
        .save(&auth)?;
        accounts.push(account);
    }
    let mut registry = AccountRegistry {
        accounts: accounts.clone(),
        default_account_id: Some(accounts[0].id.clone()),
        ..AccountRegistry::default()
    };
    registry.auto_selection.enabled = true;
    let store = RegistryStore::new(home.path());
    store.create(&registry)?;
    let (session, turn, _) =
        crate::session::tests::make_session_and_context_with_auth_config_home_and_rx(
            CodexAuth::from_api_key("upstream"),
            Vec::new(),
            home.path(),
            |config| config.cli_auth_credentials_store_mode = AuthCredentialsStoreMode::File,
        )
        .await;
    let router = SharedProfileAuthRouter::new_with_external_auth(
        turn.config.auth_config(),
        RouterExternalAuthState::default(),
        Arc::clone(&session.services.auth_manager),
    );
    let snapshot: RateLimitSnapshot = serde_json::from_value(json!({"primary":{
        "used_percent":10, "window_minutes":300, "resets_at":chrono::Utc::now().timestamp()+3600
    }}))?;
    let observed_at = chrono::Utc::now().timestamp() - 1;
    for account in &accounts {
        router.record_rate_limits(account.id.clone(), observed_at, vec![snapshot.clone()])?;
    }
    let lease = router
        .lease_for_turn_with_external_auth(RouterExternalAuthState::default())
        .await?
        .expect("initial managed lease");
    assert_eq!(lease.account_id(), &accounts[0].id);
    let mut initial = turn.with_auth_manager(Arc::clone(lease.auth_manager()));
    initial.client_turn_id = Some("client-turn".to_string());
    initial.history_sequence_at_start = 37;
    initial.install_turn_auth(
        &session,
        TurnAuth {
            lease: Some(AuthManagerLease::profile(lease)),
            error: None,
            pending: false,
        },
    );
    session
        .services
        .thread_extension_data
        .insert(router.clone());
    // A headerless response is emitted as an empty snapshot. Use a newer timestamp
    // than the probe so this also catches overwrites outside the same-second conflict.
    session
        .record_rate_limits_for_turn(&initial, serde_json::from_value(json!({}))?)
        .await;
    assert_eq!(
        router
            .lease_for_turn_with_external_auth(RouterExternalAuthState::default())
            .await?
            .expect("headerless response preserves observed capacity")
            .account_id(),
        &accounts[0].id
    );

    // CLI inspection uses the actual saved assignment, ignoring transient files and links.
    let mut persistent = (*initial.config).clone();
    persistent.ephemeral = false;
    session
        .save_thread_account_assignment(&persistent, /*previous*/ None, &accounts[0].id)
        .await?;
    let assignments = home.path().join("thread-account-assignments");
    std::fs::write(
        assignments.join(ThreadId::new().to_string()),
        b"not an account",
    )?;
    std::fs::write(assignments.join(".temporary"), accounts[0].id.as_str())?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        assignments.join(session.thread_id().to_string()),
        assignments.join(ThreadId::new().to_string()),
    )?;
    assert_eq!(
        assigned_account_threads(home.path())?,
        std::collections::HashMap::from([(accounts[0].id.clone(), vec![session.thread_id()])])
    );
    let loaded_router = router.require_router().await?;
    let unavailable = store.registry_path().with_extension("unavailable");
    std::fs::rename(store.registry_path(), &unavailable)?;
    assert!(matches!(
        loaded_router.reload_at_turn_boundary().await,
        Err(ProfileAuthRouterError::Registry(
            RegistryStoreError::NotFound
        ))
    ));
    let model = &initial.model_info().slug;
    assert!(session.failover_turn_auth(&initial, model).await.is_none());
    std::fs::rename(unavailable, store.registry_path())?;

    let backup = session
        .failover_turn_auth(&initial, model)
        .await
        .expect("eligible backup");
    assert_eq!(backup.local_profile_id(), Some(accounts[1].id.to_string()));
    assert_eq!(
        (
            backup.client_turn_id.as_deref(),
            backup.history_sequence_at_start,
        ),
        (
            initial.client_turn_id.as_deref(),
            initial.history_sequence_at_start,
        )
    );
    session
        .save_thread_account_assignment(&persistent, Some(&accounts[0].id), &accounts[1].id)
        .await?;
    // A deferred admission and the subsequent publication can both save the same assignment.
    session
        .save_thread_account_assignment(&persistent, /*previous*/ None, &accounts[1].id)
        .await?;
    assert_eq!(
        assigned_account_threads(home.path())?,
        std::collections::HashMap::from([(accounts[1].id.clone(), vec![session.thread_id()])])
    );
    // Both profiles still have available cached capacity. Only this logical turn's rejection
    // history prevents returning to A when B rejects after the sampling loop is entered again.
    assert!(session.failover_turn_auth(&backup, model).await.is_none());
    assert!(session.failover_turn_auth(&initial, model).await.is_none());
    Ok(())
}
