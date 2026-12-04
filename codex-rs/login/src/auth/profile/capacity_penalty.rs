use std::collections::HashMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use codex_account_registry::AccountId;
use codex_protocol::ThreadId;
use serde::Deserialize;
use serde::Serialize;

const STATE_FILE: &str = ".model-capacity-v1.json";
const LOCK_FILE: &str = ".model-capacity-v1.lock";
const PENALTY_DURATION_SECONDS: i64 = 4 * 60 * 60;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelCapacityOutcome {
    AtCapacity,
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
    chats: HashMap<String, ChatCapacityState>,
    penalties: Vec<i64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
struct ChatCapacityState {
    consecutive: u8,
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

    pub(super) fn active_penalty_counts(&self, now: i64) -> io::Result<HashMap<AccountId, usize>> {
        let _lock = self.lock()?;
        let mut state = self.load()?;
        let changed = prune_expired(&mut state, now);
        if changed {
            self.save(&state)?;
        }
        Ok(state
            .accounts
            .into_iter()
            .filter_map(|(account_id, account)| {
                (!account.penalties.is_empty()).then_some((account_id, account.penalties.len()))
            })
            .collect())
    }

    pub(super) fn record(
        &self,
        thread_id: ThreadId,
        account_id: &AccountId,
        outcome: ModelCapacityOutcome,
        now: i64,
    ) -> io::Result<ModelCapacityObservation> {
        let _lock = self.lock()?;
        let mut state = self.load()?;
        let _ = prune_expired(&mut state, now);
        let account = state.accounts.entry(account_id.clone()).or_default();
        let chat_key = thread_id.to_string();
        let previous_streak = account
            .chats
            .get(&chat_key)
            .map(|chat| chat.consecutive)
            .unwrap_or_default();
        let mut consecutive = 0;
        let mut penalty_applied = false;
        match outcome {
            ModelCapacityOutcome::AtCapacity => {
                consecutive = previous_streak.saturating_add(1).min(3);
                if consecutive == 3 {
                    account
                        .penalties
                        .push(now.saturating_add(PENALTY_DURATION_SECONDS));
                    account.chats.remove(&chat_key);
                    penalty_applied = true;
                } else {
                    account
                        .chats
                        .insert(chat_key, ChatCapacityState { consecutive });
                }
            }
            ModelCapacityOutcome::Other => {
                if previous_streak > 0 {
                    account.chats.remove(&chat_key);
                } else {
                    return Ok(observation(account, consecutive, false));
                }
            }
        }
        let observation = observation(account, consecutive, penalty_applied);
        if account.chats.is_empty() && account.penalties.is_empty() {
            state.accounts.remove(account_id);
        }
        self.save(&state)?;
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

fn observation(
    account: &AccountCapacityState,
    consecutive: u8,
    penalty_applied: bool,
) -> ModelCapacityObservation {
    ModelCapacityObservation {
        consecutive,
        penalty_count: account.penalties.len(),
        penalty_applied,
        next_expiry_at: account.penalties.iter().copied().min(),
    }
}

fn prune_expired(state: &mut CapacityState, now: i64) -> bool {
    let mut changed = false;
    state.accounts.retain(|_, account| {
        let old_len = account.penalties.len();
        account.penalties.retain(|expiry| *expiry > now);
        changed |= old_len != account.penalties.len();
        account.chats.retain(|_, chat| chat.consecutive > 0);
        !account.chats.is_empty() || !account.penalties.is_empty()
    });
    changed
}

#[cfg(test)]
#[path = "capacity_penalty_tests.rs"]
mod tests;
