//! A confirmed removal disables admission before waiting for outstanding profile users.
//! The journal is an authorization for a single immutable identity and credential backend.
//! The last user, a waiting CLI or restart recovery can all finish the same request.
use std::io;
use std::ops::ControlFlow;

use codex_account_registry::RegistryLockGuard;
use codex_private_storage::AtomicWriteMode;
use codex_private_storage::ensure_private_file;
use codex_private_storage::sync_parent_directory;
use codex_private_storage::write_file_atomically;
use serde::Deserialize;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;

use super::super::ACCOUNTS_DIRECTORY;
use super::super::PENDING_REMOVAL_FILE;
use super::super::use_lock::wait_for_profile_idle;
use super::ProfileAuthRouterError::Authentication;
use super::*;

#[derive(Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PendingRemoval {
    identity: String,
    had_credentials: bool,
}

fn identity(
    config: &AuthConfig,
    account: &AccountMetadata,
) -> Result<String, ProfileAuthRouterError> {
    let encoded = serde_json::to_vec(&(
        &account.id,
        account.created_at,
        account.auth_mode,
        &account.service_account_id,
        &account.service_workspace_id,
        config.auth_credentials_store_mode,
        config.keyring_backend_kind,
    ))
    .map_err(|error| Authentication(io::Error::other(error)))?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

#[derive(Clone, Copy)]
enum Request<'a> {
    Immediate(u64),
    Confirmed(&'a AccountMetadata, Option<u64>),
    Waiting(&'a PendingRemoval),
    Recover,
}

enum Removal {
    Complete(ProfileRemovalOutcome),
    Pending(PendingRemoval, ProfileAuthStorage),
    AlreadyFinished,
}

impl ProfileAuthRouter {
    /// A pending removal overrides explicit activation as well as automatic selection.
    pub fn check_profile_enable_allowed(
        home: &std::path::Path,
        id: &AccountId,
    ) -> Result<(), ProfileAuthRouterError> {
        let marker = home
            .join(ACCOUNTS_DIRECTORY)
            .join(id.as_str())
            .join(PENDING_REMOVAL_FILE);
        if marker.try_exists().map_err(Authentication)? {
            return Err(ProfileAuthRouterError::DisabledAccount);
        }
        Ok(())
    }

    /// Immediate management operations keep their nonblocking profile-use semantics.
    pub fn remove_persistent_account(
        auth_config: &AuthConfig,
        account_id: &AccountId,
        expected_generation: u64,
    ) -> Result<ProfileRemovalOutcome, ProfileAuthRouterError> {
        match attempt(
            auth_config,
            account_id,
            Request::Immediate(expected_generation),
        )? {
            Removal::Complete(outcome) => Ok(outcome),
            Removal::Pending(..) => Err(ProfileAuthRouterError::AccountInUse),
            Removal::AlreadyFinished => Err(ProfileAuthRouterError::UnknownAccount),
        }
    }

    /// Confirm under the registry lock once, then wait using only the profile-use lock.
    /// A caller running inside the affected turn must break at the callback to let that
    /// turn finish. In that case None means the removal is durably queued.
    pub fn remove_persistent_account_when_idle(
        config: &AuthConfig,
        account: &AccountMetadata,
        expected_generation: Option<u64>,
        on_wait: impl FnOnce() -> ControlFlow<()>,
    ) -> Result<Option<ProfileRemovalOutcome>, ProfileAuthRouterError> {
        let mut state = attempt(
            config,
            &account.id,
            Request::Confirmed(account, expected_generation),
        )?;
        let mut on_wait = Some(on_wait);
        loop {
            match state {
                Removal::Complete(outcome) => return Ok(Some(outcome)),
                Removal::AlreadyFinished => return Err(ProfileAuthRouterError::UnknownAccount),
                Removal::Pending(intent, profile) => {
                    if on_wait.take().is_some_and(|callback| callback().is_break()) {
                        return Ok(None);
                    }
                    wait_for_profile_idle(profile.profile_home()).map_err(Authentication)?;
                    state = attempt(config, &account.id, Request::Waiting(&intent))?;
                }
            }
        }
    }

    /// Recover requests left by a process that exited before its leases could be dropped.
    pub fn recover_pending_removals(config: &AuthConfig) -> Result<(), ProfileAuthRouterError> {
        let registry = match RegistryStore::new(&config.codex_home).read() {
            Ok(registry) => registry,
            Err(RegistryStoreError::NotFound) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for account in registry.accounts {
            finish_if_pending(config, &account.id);
        }
        Ok(())
    }
}

pub(super) fn finish_if_pending(config: &AuthConfig, id: &AccountId) {
    let marker = config
        .codex_home
        .join(ACCOUNTS_DIRECTORY)
        .join(id.as_str())
        .join(PENDING_REMOVAL_FILE);
    if marker.exists()
        && let Err(error) = attempt(config, id, Request::Recover)
    {
        tracing::warn!(%error, "pending profile removal could not be completed");
    }
}

fn commit(
    store: &RegistryStore,
    guard: &RegistryLockGuard,
    planned: AccountRegistry,
) -> Result<AccountRegistry, ProfileAuthRouterError> {
    match store.compare_and_swap_with_guard(guard, planned.generation, |registry| {
        *registry = planned.clone()
    }) {
        Ok(updated) => Ok(updated),
        Err(RegistryStoreError::CommittedDurabilityUncertain { .. }) => {
            store.repair_committed_durability_with_guard(guard)?;
            Ok(store.read()?)
        }
        Err(error) => Err(error.into()),
    }
}

fn attempt(
    config: &AuthConfig,
    id: &AccountId,
    request: Request<'_>,
) -> Result<Removal, ProfileAuthRouterError> {
    let store = RegistryStore::new(&config.codex_home);
    let guard = store.acquire_lock()?;
    let mut planned = store.read()?;
    if let Request::Immediate(expected) | Request::Confirmed(_, Some(expected)) = request
        && planned.generation != expected
    {
        return Err(RegistryStoreError::GenerationConflict {
            expected,
            actual: planned.generation,
        }
        .into());
    }
    let Some(account) = planned
        .accounts
        .iter_mut()
        .find(|account| &account.id == id)
    else {
        if let Request::Waiting(intent) = request {
            // The final lease release or another waiting command won the race.
            let profile = ProfileAuthStorage::new(
                &config.codex_home,
                id.clone(),
                config.auth_credentials_store_mode,
                config.keyring_backend_kind,
            )
            .map_err(Authentication)?;
            if profile.load().map_err(Authentication)?.is_some() {
                return Err(ProfileAuthRouterError::RegistryChanged);
            }
            return Ok(Removal::Complete(ProfileRemovalOutcome {
                generation: planned.generation,
                default_account_id: planned.default_account_id,
                credentials_removed: intent.had_credentials,
            }));
        }
        return Ok(Removal::AlreadyFinished);
    };
    let fingerprint = identity(config, account)?;
    if let Request::Confirmed(confirmed, _) = request
        && identity(config, confirmed)? != fingerprint
    {
        return Err(ProfileAuthRouterError::RegistryChanged);
    }
    let profile = ProfileAuthStorage::new(
        &config.codex_home,
        id.clone(),
        config.auth_credentials_store_mode,
        config.keyring_backend_kind,
    )
    .map_err(Authentication)?;
    let path = profile.profile_home().join(PENDING_REMOVAL_FILE);
    let pending = if profile.removal_pending().map_err(Authentication)? {
        ensure_private_file(&path).map_err(|error| Authentication(io::Error::other(error)))?;
        let intent: PendingRemoval =
            serde_json::from_slice(&std::fs::read(&path).map_err(Authentication)?)
                .map_err(|error| Authentication(io::Error::other(error)))?;
        if intent.identity != fingerprint {
            return Err(ProfileAuthRouterError::RegistryChanged);
        }
        Some(intent)
    } else {
        None
    };
    if matches!(request, Request::Recover) && pending.is_none() {
        return Ok(Removal::AlreadyFinished);
    }
    if let Request::Waiting(intent) = request
        && pending.as_ref() != Some(intent)
    {
        return Err(ProfileAuthRouterError::RegistryChanged);
    }

    let mut exclusive =
        try_acquire_profile_removal(profile.profile_home()).map_err(Authentication)?;
    if exclusive.is_none() && matches!(request, Request::Immediate(_)) {
        return Err(ProfileAuthRouterError::AccountInUse);
    }
    let mut changed = account.enabled;
    account.enabled = false;
    if planned.default_account_id.as_ref() == Some(id) {
        planned.default_account_id = authenticated_fallback(config, &planned)?;
        changed = true;
    }
    let mut intent = pending;
    if exclusive.is_none() && intent.is_none() {
        let credential_guard = profile.acquire_lock().map_err(Authentication)?;
        let marker = PendingRemoval {
            identity: fingerprint,
            had_credentials: profile
                .load_with_guard(&credential_guard)
                .map_err(Authentication)?
                .is_some(),
        };
        let encoded =
            serde_json::to_vec(&marker).map_err(|error| Authentication(io::Error::other(error)))?;
        write_file_atomically(&path, &encoded, AtomicWriteMode::NoClobber)
            .map_err(|error| Authentication(io::Error::other(error)))?;
        drop(credential_guard);
        // Even a previously disabled account needs a generation bump to invalidate
        // concurrent enable operations planned before the marker was published.
        changed = true;
        intent = Some(marker);
        // A final user that left before publication could not have seen the marker.
        exclusive = try_acquire_profile_removal(profile.profile_home()).map_err(Authentication)?;
    }
    let Some(_exclusive) = exclusive else {
        if changed {
            commit(&store, &guard, planned)?;
        }
        return Ok(Removal::Pending(
            intent.ok_or_else(router_state_error)?,
            profile,
        ));
    };

    planned.accounts.retain(|account| &account.id != id);
    planned.validate().map_err(RegistryStoreError::Validation)?;
    let credential_guard = profile.acquire_lock().map_err(Authentication)?;
    let credentials_removed = profile
        .delete_with_guard(&credential_guard)
        .map_err(Authentication)?;
    let updated = commit(&store, &guard, planned)?;
    if intent.is_some() {
        std::fs::remove_file(&path).map_err(Authentication)?;
        sync_parent_directory(&path).map_err(|error| Authentication(io::Error::other(error)))?;
    }
    Ok(Removal::Complete(ProfileRemovalOutcome {
        generation: updated.generation,
        default_account_id: updated.default_account_id,
        credentials_removed: credentials_removed
            || intent.is_some_and(|intent| intent.had_credentials),
    }))
}
