//! Local, content-free health counters. Each series has a separate lock and is
//! replaced atomically. No request waits for the registry or another profile.
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use codex_private_storage::AtomicWriteMode;
use codex_private_storage::open_private_read_write;
use codex_private_storage::verify_private_file;
use codex_private_storage::write_file_atomically;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::AccountId;

mod requests;
mod weekly;

pub use requests::BufferingResult;
pub use requests::RetryAfterStats;
pub use weekly::WeeklyUsage;

const DAY_MINUTES: i64 = 24 * 60;
const CLAIM_SECONDS: i64 = 120;
const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Clone)]
pub struct AccountHealthStore {
    root: PathBuf,
    owner: [u8; 16],
    overload_threshold: Duration,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum WavResult {
    Passed,
    Failed,
    Inconclusive,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticState {
    pub last_diagnostic_at: Option<i64>,
    pub last_diagnostic: Option<WavResult>,
    pub next_diagnostic_at_ms: Option<i64>,
    pub initial_check_completed: bool,
    pub diagnostic_in_flight: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountHealthCounts {
    pub wav_passed: u64,
    pub wav_failed: u64,
    pub wav_inconclusive: u64,
    pub buffering_true: u64,
    /// All applicable responses lacking confirmation, including rejections.
    pub buffering_missing: u64,
    pub buffering_rejected: u64,
    /// Dispatched model requests, including isolated WAV diagnostics.
    pub requests: u64,
    pub wav_requests: u64,
    pub wav_overloads: u64,
    pub overloads: u64,
    pub retry_after: RetryAfterStats,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountHealthSummary {
    pub weekly: WeeklyUsage,
    /// Current UTC minute and the 1,439 preceding minutes.
    pub last_24h: AccountHealthCounts,
    pub lifetime: AccountHealthCounts,
    pub last_diagnostic_at: Option<i64>,
    pub last_diagnostic: Option<WavResult>,
    pub next_diagnostic_at: Option<i64>,
    pub diagnostic_in_flight: bool,
}

#[derive(Default, Deserialize, Serialize)]
struct Diagnostics {
    lease: Option<([u8; 16], i64)>,
    latest: Option<(i64, WavResult, i64)>,
    lifetime: WavCounts,
    minutes: BTreeMap<i64, WavCounts>,
}

#[derive(Default, Deserialize, Serialize)]
struct WavCounts {
    passed: u64,
    failed: u64,
    inconclusive: u64,
}

impl WavCounts {
    fn add_to(&self, counts: &mut AccountHealthCounts) {
        counts.wav_passed += self.passed;
        counts.wav_failed += self.failed;
        counts.wav_inconclusive += self.inconclusive;
    }
}

impl Diagnostics {
    fn state(&self, now: i64) -> DiagnosticState {
        DiagnosticState {
            last_diagnostic_at: self.latest.map(|(at, _, _)| at),
            last_diagnostic: self.latest.map(|(_, result, _)| result),
            next_diagnostic_at_ms: self.latest.map(|(_, _, next)| next),
            initial_check_completed: self.lifetime.passed != 0 || self.lifetime.failed != 0,
            diagnostic_in_flight: self.lease.is_some_and(|(_, until)| until > now),
        }
    }
}

impl AccountHealthStore {
    pub fn new(codex_home: &Path) -> Self {
        Self {
            root: codex_home.join("accounts/health"),
            owner: Uuid::now_v7().into_bytes(),
            overload_threshold: Duration::from_secs(100),
        }
    }

    pub fn with_overload_threshold(mut self, threshold: Duration) -> Self {
        self.overload_threshold = threshold;
        self
    }

    fn path(&self, account: &AccountId, file: &str) -> PathBuf {
        self.root.join(account.as_str()).join(file)
    }

    /// Only one process should sample this account. A process pinned to another
    /// profile can run at the same time. Drop the file to relinquish ownership.
    pub fn try_claim_sampler(&self, account: &AccountId) -> io::Result<Option<File>> {
        let lock = open_private_read_write(&self.path(account, "sampler.lock"))
            .map_err(io::Error::other)?;
        match lock.try_lock() {
            Ok(()) => Ok(Some(lock)),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(err)) => Err(err),
        }
    }

    pub fn diagnostic_state(&self, account: &AccountId, now: i64) -> io::Result<DiagnosticState> {
        Ok(read::<Diagnostics>(&self.path(account, "wav.json"))?.state(now))
    }

    /// The caller must finish on this store (or a clone). A crashed owner
    /// releases the file lock immediately and the reservation after two minutes.
    pub fn claim_diagnostic(
        &self,
        account: &AccountId,
        now_ms: i64,
        active: bool,
    ) -> io::Result<bool> {
        let now = now_ms.div_euclid(1000);
        update(
            &self.path(account, "wav.json"),
            |history: &mut Diagnostics| {
                let state = history.state(now);
                if state.diagnostic_in_flight
                    || state
                        .next_diagnostic_at_ms
                        .is_some_and(|next| next > now_ms)
                    || (state.initial_check_completed && !active)
                {
                    return Ok(false);
                }
                history.lease = Some((self.owner, now.saturating_add(CLAIM_SECONDS)));
                Ok(true)
            },
        )
    }

    /// A cancelled probe has no outcome and must not clear a successor's lease.
    pub fn cancel_diagnostic(&self, account: &AccountId) -> io::Result<()> {
        update(
            &self.path(account, "wav.json"),
            |history: &mut Diagnostics| {
                if history.lease.is_none_or(|(owner, _)| owner != self.owner) {
                    return Ok(false);
                }
                history.lease = None;
                Ok(true)
            },
        )?;
        Ok(())
    }

    pub fn finish_diagnostic(
        &self,
        account: &AccountId,
        now: i64,
        result: WavResult,
        next_at_ms: i64,
    ) -> io::Result<()> {
        update(
            &self.path(account, "wav.json"),
            |history: &mut Diagnostics| {
                if history.lease.is_none_or(|(owner, _)| owner != self.owner) {
                    return Err(io::Error::other("diagnostic reservation lost"));
                }
                history.lease = None;
                history.latest = Some((now, result, next_at_ms));
                let minute = now.div_euclid(60);
                history.minutes.retain(|at, _| *at > minute - DAY_MINUTES);
                for counts in [
                    &mut history.lifetime,
                    history.minutes.entry(minute).or_default(),
                ] {
                    match result {
                        WavResult::Passed => counts.passed += 1,
                        WavResult::Failed => counts.failed += 1,
                        WavResult::Inconclusive => counts.inconclusive += 1,
                    }
                }
                Ok(true)
            },
        )?;
        Ok(())
    }

    pub fn summary(&self, account: &AccountId, now: i64) -> io::Result<AccountHealthSummary> {
        let history: Diagnostics = read(&self.path(account, "wav.json"))?;
        let state = history.state(now);
        let minute = now.div_euclid(60);
        let (mut last_24h, mut lifetime) = self.request_counts(account, minute)?;
        history.lifetime.add_to(&mut lifetime);
        for (_, counts) in history.minutes.range((minute - DAY_MINUTES + 1)..=minute) {
            counts.add_to(&mut last_24h);
        }
        Ok(AccountHealthSummary {
            weekly: self.usage(account, now)?,
            last_24h,
            lifetime,
            last_diagnostic_at: state.last_diagnostic_at,
            last_diagnostic: state.last_diagnostic,
            next_diagnostic_at: state
                .next_diagnostic_at_ms
                .map(|next| next.div_euclid(1000)),
            diagnostic_in_flight: state.diagnostic_in_flight,
        })
    }
}

// Readers only open immutable generations. A malformed generation must never
// be mistaken for an empty one and overwritten on the next observation.
fn read<T: DeserializeOwned + Default>(path: &Path) -> io::Result<T> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(T::default()),
        Err(err) => return Err(err),
    };
    verify_private_file(path).map_err(io::Error::other)?;
    if file.metadata()?.len() > MAX_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "health record too large",
        ));
    }
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    Ok(serde_json::from_slice(&data)?)
}

fn update<T: Default + DeserializeOwned + Serialize>(
    path: &Path,
    change: impl FnOnce(&mut T) -> io::Result<bool>,
) -> io::Result<bool> {
    let lock = open_private_read_write(&path.with_extension("lock")).map_err(io::Error::other)?;
    lock.lock()?;
    let mut record = read(path)?;
    if !change(&mut record)? {
        return Ok(false);
    }
    let bytes = serde_json::to_vec(&record)?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(io::Error::other("health record too large"));
    }
    write_file_atomically(path, &bytes, AtomicWriteMode::Replace).map_err(io::Error::other)?;
    Ok(true)
}
