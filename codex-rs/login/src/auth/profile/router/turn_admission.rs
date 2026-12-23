use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use codex_account_registry::AccountId;
use codex_account_registry::AccountRegistry;
use codex_account_selection::ActiveUsage;
use codex_account_selection::ReachedReason;
use codex_protocol::protocol::RateLimitSnapshot;
use serde::Deserialize;
use serde::Serialize;

use super::AccountLease;
use super::ProfileAuthRouterError;

const ACTIVITY_DIRECTORY: &str = "account-turn-activity-v1";
const TURN_FILE_PREFIX: &str = "turn-";
const USAGE_FILE: &str = "usage.json";

#[derive(Clone, Copy)]
pub(super) struct TurnRoutingLimits {
    pub(super) max_accounts: usize,
    pub(super) usage_threshold_percent: u8,
}

#[derive(Default)]
pub(super) struct TurnActivity {
    pub(super) running: HashMap<AccountId, usize>,
    pub(super) limited: HashSet<AccountId>,
    pub(super) usage: HashMap<AccountId, ActiveUsage>,
}

pub(super) struct TurnRegistration(Mutex<Option<tempfile::NamedTempFile>>);

impl TurnRegistration {
    pub(super) fn release(&self) {
        if let Ok(mut marker) = self.0.lock() {
            drop(marker.take());
        }
    }
}

/// Serializes routing decisions and usage observations across processes using the same Codex home.
/// The lock is short-lived. Individual turn markers keep their own OS locks until the turn ends.
pub(super) struct SharedTurnAdmission {
    directory: PathBuf,
    _decision_lock: File,
}

impl SharedTurnAdmission {
    pub(super) fn lock(home: &Path) -> Result<Self, ProfileAuthRouterError> {
        let directory = home.join(ACTIVITY_DIRECTORY);
        codex_private_storage::ensure_private_directory(&directory)
            .map_err(io::Error::other)
            .map_err(ProfileAuthRouterError::Authentication)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join(".lock"))
            .map_err(ProfileAuthRouterError::Authentication)?;
        lock.lock()
            .map_err(ProfileAuthRouterError::Authentication)?;
        Ok(Self {
            directory,
            _decision_lock: lock,
        })
    }

    pub(super) fn activity(
        &self,
        registry: &AccountRegistry,
        now: i64,
        threshold: u8,
        replacing_turn: Option<&TurnRegistration>,
    ) -> Result<TurnActivity, ProfileAuthRouterError> {
        let replacing_marker = replacing_turn.and_then(|turn| {
            turn.0
                .lock()
                .ok()?
                .as_ref()
                .map(|marker| marker.path().to_owned())
        });
        let mut activity = TurnActivity::default();
        for account in &registry.accounts {
            let directory = self.directory.join(account.id.as_str());
            let running = count_live_turns(&directory, replacing_marker.as_deref())
                .map_err(ProfileAuthRouterError::Authentication)?;
            if running > 0 {
                activity.running.insert(account.id.clone(), running);
                if let Some(usage) = read_usage(&directory)
                    .map_err(ProfileAuthRouterError::Authentication)?
                    .and_then(|usage| usage.active_usage(now))
                {
                    if usage.used_percent >= f64::from(threshold) {
                        activity.limited.insert(account.id.clone());
                    }
                    activity.usage.insert(account.id.clone(), usage);
                }
            }
        }
        Ok(activity)
    }

    pub(super) fn register_turn(
        &self,
        mut lease: AccountLease,
    ) -> Result<AccountLease, ProfileAuthRouterError> {
        let directory = self.directory.join(lease.account_id.as_str());
        std::fs::create_dir_all(&directory).map_err(ProfileAuthRouterError::Authentication)?;
        let marker = tempfile::Builder::new()
            .prefix(TURN_FILE_PREFIX)
            .tempfile_in(directory)
            .map_err(ProfileAuthRouterError::Authentication)?;
        marker
            .as_file()
            .try_lock()
            .map_err(io::Error::from)
            .map_err(ProfileAuthRouterError::Authentication)?;
        lease.turn_registration = Some(Arc::new(TurnRegistration(Mutex::new(Some(marker)))));
        Ok(lease)
    }

    pub(super) fn record_usage(
        &self,
        account_id: &AccountId,
        usage: TurnUsageObservation,
    ) -> io::Result<()> {
        let directory = self.directory.join(account_id.as_str());
        if let Some(previous) = read_usage(&directory)?
            && (previous.observed_at > usage.observed_at
                || (previous.observed_at == usage.observed_at
                    && previous.severity() >= usage.severity()))
        {
            return Ok(());
        }
        std::fs::create_dir_all(&directory)?;
        let mut file = tempfile::Builder::new()
            .prefix("usage-")
            .tempfile_in(&directory)?;
        serde_json::to_writer(&mut file, &usage)?;
        file.persist(directory.join(USAGE_FILE))
            .map_err(|error| error.error)?;
        Ok(())
    }
}

fn count_live_turns(directory: &Path, replacing_marker: Option<&Path>) -> io::Result<usize> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut running = 0;
    for entry in entries {
        let entry = entry?;
        if !entry
            .file_name()
            .to_string_lossy()
            .starts_with(TURN_FILE_PREFIX)
        {
            continue;
        }
        let path = entry.path();
        if Some(path.as_path()) == replacing_marker {
            continue;
        }
        let marker = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(marker) => marker,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        match marker.try_lock() {
            // An unlocked marker was abandoned when its process exited.
            Ok(()) => match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            },
            Err(std::fs::TryLockError::WouldBlock) => running += 1,
            Err(std::fs::TryLockError::Error(error)) => return Err(error),
        }
    }
    Ok(running)
}

fn read_usage(directory: &Path) -> io::Result<Option<TurnUsageObservation>> {
    match File::open(directory.join(USAGE_FILE)) {
        Ok(file) => serde_json::from_reader(file.take(/*limit*/ 4096))
            .map(Some)
            .map_err(io::Error::from),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct TurnUsageObservation {
    observed_at: i64,
    windows: [Option<TurnUsageWindow>; 3],
    limit_reached: bool,
}

#[derive(Deserialize, Serialize)]
struct TurnUsageWindow {
    used_percent: f64,
    resets_at: Option<i64>,
}

impl TurnUsageObservation {
    pub(super) fn from_snapshots(
        observed_at: i64,
        snapshots: &[RateLimitSnapshot],
    ) -> Option<Self> {
        let snapshot = snapshots
            .iter()
            .find(|snapshot| snapshot.limit_id.as_deref().is_none_or(|id| id == "codex"))?;
        let windows = [
            snapshot.primary.as_ref().map(|window| TurnUsageWindow {
                used_percent: window.used_percent,
                resets_at: window.resets_at,
            }),
            snapshot.secondary.as_ref().map(|window| TurnUsageWindow {
                used_percent: window.used_percent,
                resets_at: window.resets_at,
            }),
            snapshot
                .individual_limit
                .as_ref()
                .map(|window| TurnUsageWindow {
                    used_percent: f64::from(100_i32.saturating_sub(window.remaining_percent)),
                    resets_at: Some(window.resets_at),
                }),
        ];
        let limit_reached = snapshot.rate_limit_reached_type.is_some()
            || snapshot.spend_control_reached == Some(true);
        (limit_reached || windows.iter().any(Option::is_some)).then_some(Self {
            observed_at,
            windows,
            limit_reached,
        })
    }

    fn severity(&self) -> Option<(bool, f64)> {
        self.active_usage(self.observed_at)
            .map(|usage| (usage.reached.is_some(), usage.used_percent))
    }

    fn active_usage(&self, now: i64) -> Option<ActiveUsage> {
        if self.observed_at > now {
            return None;
        }
        // Explicit rejections without a window remain useful until the normal probe interval.
        let fresh = now.saturating_sub(self.observed_at) <= super::MAX_LIMIT_AGE_SECONDS;
        let current =
            |window: &TurnUsageWindow| window.resets_at.map_or(fresh, |reset| reset > now);
        let reached = if self.limit_reached && fresh {
            Some(ReachedReason::RateLimit)
        } else if self.windows[2]
            .as_ref()
            .is_some_and(|window| current(window) && window.used_percent >= 100.0)
        {
            Some(ReachedReason::SpendControl)
        } else {
            None
        };
        let used_percent = if reached.is_some() {
            100.0
        } else {
            self.windows
                .iter()
                .flatten()
                .filter(|window| current(window))
                .map(|window| window.used_percent)
                .reduce(f64::max)?
        };
        Some(ActiveUsage {
            observed_at: self.observed_at,
            used_percent,
            reached,
        })
    }
}
