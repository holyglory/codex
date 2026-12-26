use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use codex_account_registry::AccountId;
use serde::Deserialize;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;

const STATE_FILE: &str = ".model-capacity-v1.json";
const LOCK_FILE: &str = ".model-capacity-v1.lock";
const MODEL_ACCESS_SECONDS: i64 = 4 * 60 * 60;
const COMPATIBILITY_SECONDS: i64 = 12 * 60 * 60;
const MAX_REJECTED_MODELS: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelCapacityOutcome {
    /// Short overloads follow the provider retry advice without excluding a profile.
    AtCapacity,
    /// The provider advised a delay longer than the configured maximum.
    LongOverload {
        penalty_seconds: u64,
    },
    /// The independent compatibility request failed.
    AudioProbeRejected,
    /// The provider rejected disabled reasoning on an Astra generation.
    ReasoningEffortDisabledRejected,
    /// An Astra generation lost the chat's previously confirmed buffering marker.
    AstraBufferingMarkerMissing,
    Other,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelCapacityObservation {
    pub consecutive: u8,
    pub penalty_count: usize,
    pub penalty_applied: bool,
    pub next_expiry_at: Option<i64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct CapacityState {
    accounts: HashMap<AccountId, AccountCapacityState>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct AccountCapacityState {
    // Retain the existing on-disk expiry array for in-place upgrades and rollbacks.
    // Old entries had no recorded reason. Old chat streaks are no longer relevant.
    #[serde(skip_deserializing)]
    chats: HashMap<String, ()>,
    penalties: Vec<i64>,
    #[serde(default)]
    reasons: Vec<String>,
    // Model-specific rejection must never block use of a different model.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    rejected_models: HashMap<String, i64>,
}

/// An active account-wide exclusion, with a Unix timestamp in seconds.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPenalty {
    pub reason: String,
    pub expires_at: i64,
}

/// Read the same account-wide exclusions used at admission, without exposing model names.
pub fn account_penalties(
    codex_home: &Path,
    now: i64,
) -> io::Result<HashMap<AccountId, Vec<AccountPenalty>>> {
    let store = CapacityPenaltyStore::new(codex_home);
    let mut state = store.load()?;
    prune_expired(&mut state, now);
    Ok(state
        .accounts
        .into_iter()
        .filter_map(|(id, account)| {
            let penalties: Vec<_> = account
                .penalties
                .into_iter()
                .zip(account.reasons)
                .map(|(expires_at, reason)| AccountPenalty { reason, expires_at })
                .collect();
            (!penalties.is_empty()).then_some((id, penalties))
        })
        .collect())
}

#[derive(Default)]
pub(super) struct Exclusions {
    pub(super) penalized_until: HashMap<AccountId, i64>,
    pub(super) incompatible: HashSet<AccountId>,
}

#[derive(Clone)]
pub(super) struct CapacityPenaltyStore {
    home: PathBuf,
}

impl CapacityPenaltyStore {
    pub(super) fn new(home: &Path) -> Self {
        Self {
            home: home.to_path_buf(),
        }
    }

    pub(super) fn exclusions(&self, model: Option<&str>, now: i64) -> io::Result<Exclusions> {
        // Writers replace the complete file atomically. No reader holds a lock across a wait.
        let state = self.load()?;
        let key = model.map(model_key);
        let mut exclusions = Exclusions::default();
        for (id, account) in state.accounts {
            if key
                .as_ref()
                .and_then(|key| account.rejected_models.get(key))
                .is_some_and(|expiry| *expiry > now)
            {
                exclusions.incompatible.insert(id);
            } else if let Some(expiry) = account
                .penalties
                .into_iter()
                .filter(|expiry| *expiry > now)
                .max()
            {
                exclusions.penalized_until.insert(id, expiry);
            }
        }
        Ok(exclusions)
    }

    pub(super) fn record_model_access_rejection(
        &self,
        account_id: &AccountId,
        model: &str,
        now: i64,
    ) -> io::Result<i64> {
        let _lock = self.lock()?;
        let mut state = self.load()?;
        prune_expired(&mut state, now);
        let account = state.accounts.entry(account_id.clone()).or_default();
        let key = model_key(model);
        if let Some(expiry) = account.rejected_models.get(&key) {
            return Ok(*expiry);
        }
        if account.rejected_models.len() >= MAX_REJECTED_MODELS
            && let Some(oldest) = account
                .rejected_models
                .iter()
                .min_by_key(|(_, expiry)| **expiry)
                .map(|(key, _)| key.clone())
        {
            account.rejected_models.remove(&oldest);
        }
        let expiry = now.saturating_add(MODEL_ACCESS_SECONDS);
        account.rejected_models.insert(key, expiry);
        self.save(&state)?;
        Ok(expiry)
    }

    pub(super) fn record(
        &self,
        account_id: &AccountId,
        outcome: ModelCapacityOutcome,
        now: i64,
    ) -> io::Result<ModelCapacityObservation> {
        let penalty = match outcome {
            ModelCapacityOutcome::AtCapacity | ModelCapacityOutcome::Other => None,
            ModelCapacityOutcome::LongOverload { penalty_seconds } => {
                let seconds = i64::try_from(penalty_seconds).unwrap_or(i64::MAX);
                (seconds > 0).then_some(("long_overload", seconds))
            }
            ModelCapacityOutcome::AudioProbeRejected => {
                Some(("audio_probe_failed", COMPATIBILITY_SECONDS))
            }
            ModelCapacityOutcome::ReasoningEffortDisabledRejected => {
                Some(("disabled_reasoning_rejected", COMPATIBILITY_SECONDS))
            }
            ModelCapacityOutcome::AstraBufferingMarkerMissing => {
                Some(("safety_buffering_missing", COMPATIBILITY_SECONDS))
            }
        };
        let _lock = penalty.map(|_| self.lock()).transpose()?;
        let mut state = self.load()?;
        prune_expired(&mut state, now);
        let account = state.accounts.entry(account_id.clone()).or_default();
        if let Some((reason, seconds)) = penalty {
            account.penalties.push(now.saturating_add(seconds));
            account.reasons.push(reason.to_owned());
        }
        let observation = ModelCapacityObservation {
            consecutive: 0,
            penalty_count: account.penalties.len(),
            penalty_applied: penalty.is_some(),
            next_expiry_at: account.penalties.iter().copied().min(),
        };
        if penalty.is_some() {
            self.save(&state)?;
        }
        Ok(observation)
    }

    fn lock(&self) -> io::Result<File> {
        std::fs::create_dir_all(&self.home)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.home.join(LOCK_FILE))?;
        file.lock()?;
        Ok(file)
    }

    fn load(&self) -> io::Result<CapacityState> {
        let path = self.home.join(STATE_FILE);
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(CapacityState::default());
            }
            Err(error) => return Err(error),
        };
        serde_json::from_reader(file).map_err(io::Error::other)
    }

    fn save(&self, state: &CapacityState) -> io::Result<()> {
        let bytes = serde_json::to_vec(state).map_err(io::Error::other)?;
        codex_private_storage::write_file_atomically(
            &self.home.join(STATE_FILE),
            &bytes,
            codex_private_storage::AtomicWriteMode::Replace,
        )
        .map_err(io::Error::other)
    }
}

// Keep arbitrary caller-supplied model names out of the private, bounded routing state.
fn model_key(model: &str) -> String {
    let digest = Sha256::digest(model.as_bytes());
    format!("{digest:x}")
}

fn prune_expired(state: &mut CapacityState, now: i64) {
    state.accounts.retain(|_, account| {
        let mut reasons = std::mem::take(&mut account.reasons).into_iter();
        account.penalties.retain(|expiry| {
            let reason = reasons.next();
            if *expiry <= now {
                return false;
            }
            account
                .reasons
                .push(reason.unwrap_or_else(|| "legacy_penalty".to_string()));
            true
        });
        account.rejected_models.retain(|_, expiry| *expiry > now);
        !account.penalties.is_empty() || !account.rejected_models.is_empty()
    });
}

#[cfg(test)]
#[path = "capacity_penalty_tests.rs"]
mod tests;
