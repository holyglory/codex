use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use super::AccountHealthCounts;
use super::AccountHealthStore;
use super::DAY_MINUTES;
use super::read;
use super::update;
use crate::AccountId;

// Twenty-five UTC hours cover every rolling day, including both partial
// hours. A request updates just one slot, keeping that slot's lifetime totals
// and its current hour of minute counters in the same atomic replacement.
const SLOTS: i64 = 25;
const DELAY_BOUNDS_SECONDS: [u64; 7] = [1, 5, 10, 30, 60, 100, 300];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BufferingResult {
    Present,
    Missing,
    Rejected,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryAfterStats {
    pub count: u64,
    pub total_ms: u64,
    pub min_ms: Option<u64>,
    pub max_ms: Option<u64>,
    pub median_ms: Option<u64>,
    pub p95_ms: Option<u64>,
    pub percentiles_approximate: bool,
    /// Compared against the configured threshold at observation time.
    pub above_threshold: u64,
    /// Disjoint buckets ending at 1, 5, 10, 30, 60, 100, 300 seconds inclusive,
    /// followed by the number over 300 seconds.
    pub buckets: [u64; 8],
}

#[derive(Default, Deserialize, Serialize)]
struct RequestHistory {
    lifetime: Requests,
    minutes: BTreeMap<i64, Requests>,
}

#[derive(Default, Deserialize, Serialize)]
struct Requests {
    requests: u64,
    wav_requests: u64,
    wav_overloads: u64,
    overloads: u64,
    present: u64,
    missing: u64,
    rejected: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    delays: Option<Delays>,
}

#[derive(Default, Deserialize, Serialize)]
struct Delays {
    total_ms: u64,
    min_ms: u64,
    max_ms: u64,
    above_threshold: u64,
    buckets: [u64; 8],
    bins: BTreeMap<u64, u64>,
    approximate: bool,
}

impl Requests {
    fn include(&mut self, other: &Self) {
        self.requests += other.requests;
        self.wav_requests += other.wav_requests;
        self.wav_overloads += other.wav_overloads;
        self.overloads += other.overloads;
        self.present += other.present;
        self.missing += other.missing;
        self.rejected += other.rejected;
        let Some(hints) = &other.delays else {
            return;
        };
        let delays = self.delays.get_or_insert_with(|| Delays {
            min_ms: hints.min_ms,
            ..Delays::default()
        });
        delays.min_ms = delays.min_ms.min(hints.min_ms);
        delays.max_ms = delays.max_ms.max(hints.max_ms);
        delays.total_ms = delays.total_ms.saturating_add(hints.total_ms);
        delays.above_threshold += hints.above_threshold;
        for (total, count) in delays.buckets.iter_mut().zip(hints.buckets) {
            *total += count;
        }
        delays.approximate |= hints.approximate;
        for (&ms, &count) in &hints.bins {
            *delays.bins.entry(ms).or_default() += count;
        }
        // Keep exact millisecond ranks for ordinary advice. For high-cardinality
        // providers, retaining four significant bits bounds the histogram to
        // at most 496 keys. Totals, extrema and threshold counts stay separate.
        if delays.bins.len() > 512 {
            delays.approximate = true;
            for (ms, count) in std::mem::take(&mut delays.bins) {
                let shift = ms.max(1).ilog2().saturating_sub(3);
                *delays.bins.entry(ms >> shift << shift).or_default() += count;
            }
        }
    }

    fn summary(&self) -> AccountHealthCounts {
        let mut counts = AccountHealthCounts {
            requests: self.requests,
            wav_requests: self.wav_requests,
            wav_overloads: self.wav_overloads,
            overloads: self.overloads,
            buffering_true: self.present,
            buffering_missing: self.missing,
            buffering_rejected: self.rejected,
            ..AccountHealthCounts::default()
        };
        if let Some(delays) = &self.delays {
            let count = delays.buckets.iter().sum::<u64>();
            let rank = |mut index: u64| {
                for (&ms, &n) in &delays.bins {
                    if index <= n {
                        return ms.clamp(delays.min_ms, delays.max_ms);
                    }
                    index -= n;
                }
                delays.max_ms
            };
            counts.retry_after = RetryAfterStats {
                count,
                total_ms: delays.total_ms,
                min_ms: Some(delays.min_ms),
                max_ms: Some(delays.max_ms),
                median_ms: Some(rank(count.div_ceil(2)).midpoint(rank(count / 2 + 1))),
                p95_ms: Some(rank(count - count / 20)),
                percentiles_approximate: delays.approximate,
                above_threshold: delays.above_threshold,
                buckets: delays.buckets,
            };
        }
        counts
    }
}

impl AccountHealthStore {
    /// Record one provider attempt. An outer Some means overloaded, an inner
    /// None means no retry advice. Buffering is None when inapplicable.
    pub fn record_request(
        &self,
        account: &AccountId,
        now: i64,
        overload: Option<Option<Duration>>,
        buffering: Option<BufferingResult>,
    ) -> io::Result<()> {
        let observation = Requests {
            present: u64::from(buffering == Some(BufferingResult::Present)),
            missing: u64::from(matches!(
                buffering,
                Some(BufferingResult::Missing | BufferingResult::Rejected)
            )),
            rejected: u64::from(buffering == Some(BufferingResult::Rejected)),
            ..Requests::default()
        };
        self.record_dispatch(account, now, overload, observation)
    }

    /// Count only sent diagnostic requests. A local validation or credentials
    /// failure can make a check inconclusive without reaching the provider.
    pub fn record_diagnostic_request(
        &self,
        account: &AccountId,
        now: i64,
        overload: Option<Option<Duration>>,
    ) -> io::Result<()> {
        self.record_dispatch(
            account,
            now,
            overload,
            Requests {
                wav_requests: 1,
                wav_overloads: u64::from(overload.is_some()),
                ..Requests::default()
            },
        )
    }

    fn record_dispatch(
        &self,
        account: &AccountId,
        now: i64,
        overload: Option<Option<Duration>>,
        observation: Requests,
    ) -> io::Result<()> {
        let observation = Requests {
            requests: 1,
            overloads: u64::from(overload.is_some()),
            delays: overload.flatten().map(|delay| {
                let ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
                let mut buckets = [0; 8];
                let bucket =
                    DELAY_BOUNDS_SECONDS.partition_point(|&end| delay > Duration::from_secs(end));
                buckets[bucket] = 1;
                Delays {
                    total_ms: ms,
                    min_ms: ms,
                    max_ms: ms,
                    above_threshold: u64::from(delay > self.overload_threshold),
                    buckets,
                    bins: BTreeMap::from([(ms, 1)]),
                    approximate: false,
                }
            }),
            ..observation
        };
        let minute = now.div_euclid(60);
        let slot = minute.div_euclid(60).rem_euclid(SLOTS);
        let path = self.path(account, &format!("requests-{slot}.json"));
        update(&path, |history: &mut RequestHistory| {
            history.lifetime.include(&observation);
            let newest = history
                .minutes
                .keys()
                .next_back()
                .copied()
                .unwrap_or(minute)
                .max(minute);
            history.minutes.retain(|at, _| *at > newest - DAY_MINUTES);
            if minute > newest - DAY_MINUTES {
                history
                    .minutes
                    .entry(minute)
                    .or_default()
                    .include(&observation);
            }
            Ok(true)
        })?;
        Ok(())
    }

    pub(super) fn request_counts(
        &self,
        account: &AccountId,
        minute: i64,
    ) -> io::Result<(AccountHealthCounts, AccountHealthCounts)> {
        let mut recent = Requests::default();
        let mut lifetime = Requests::default();
        for slot in 0..SLOTS {
            let history: RequestHistory =
                read(&self.path(account, &format!("requests-{slot}.json")))?;
            lifetime.include(&history.lifetime);
            for (_, counts) in history.minutes.range((minute - DAY_MINUTES + 1)..=minute) {
                recent.include(counts);
            }
        }
        Ok((recent.summary(), lifetime.summary()))
    }
}
