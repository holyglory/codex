use std::collections::VecDeque;
use std::io;

use serde::Deserialize;
use serde::Serialize;

use super::AccountHealthStore;
use super::DAY_MINUTES;
use super::read;
use super::update;
use crate::AccountId;

const WEEK_SECONDS: i64 = 7 * DAY_MINUTES * 60;

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WeeklyUsage {
    pub last_hour_percent: Option<f64>,
    pub average_hour_percent: Option<f64>,
    pub day_percent: Option<f64>,
    pub hour_samples: u16,
    pub day_samples: u16,
    pub hour_covered_minutes: u16,
    pub day_covered_minutes: u16,
}

#[derive(Default, Deserialize, Serialize)]
struct WeeklyHistory {
    latest: Option<Reading>,
    // Newest first. Each value is the change since the preceding *observation*.
    // None marks an unsampled minute, distinct from a measured zero.
    changes: VecDeque<Option<f64>>,
}

#[derive(Deserialize, Serialize)]
struct Reading {
    at: i64,
    high_water: f64,
    resets_at: Option<i64>,
}

impl AccountHealthStore {
    /// Record the weekly allowance only. Shorter windows and credit balances
    /// are not interchangeable with weekly percentage points.
    pub fn record_weekly(
        &self,
        account: &AccountId,
        now: i64,
        used_percent: f64,
        resets_at: Option<i64>,
    ) -> io::Result<()> {
        if !used_percent.is_finite() || used_percent < 0.0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid weekly usage",
            ));
        }
        let path = self.path(account, "weekly.json");
        update(&path, |history: &mut WeeklyHistory| {
            let mut current = Reading {
                at: now,
                high_water: used_percent,
                resets_at: resets_at.filter(|reset| *reset > now),
            };
            let mut change = 0.0;
            if let Some(previous) = &history.latest {
                let elapsed = now.div_euclid(60) - previous.at.div_euclid(60);
                if elapsed <= 0 {
                    return Ok(false);
                }
                if elapsed > DAY_MINUTES {
                    history.changes.clear();
                } else {
                    history
                        .changes
                        .truncate((DAY_MINUTES + 1 - elapsed) as usize);
                    for _ in 1..elapsed {
                        history.changes.push_front(None);
                    }
                    // A banked reset can replace a still-open week. Require both a
                    // counter drop and a newly reported week starting between samples.
                    // Ordinary downward corrections must not be charged twice.
                    let early_reset = used_percent < previous.high_water
                        && current.resets_at.is_some_and(|reset| {
                            previous.resets_at.is_none_or(|old| reset > old)
                                && (previous.at..=now).contains(&reset.saturating_sub(WEEK_SECONDS))
                        });
                    if early_reset || previous.resets_at.is_some_and(|reset| reset <= now) {
                        change = used_percent;
                    } else {
                        current.resets_at = current.resets_at.or(previous.resets_at);
                        current.high_water = used_percent.max(previous.high_water);
                        change = current.high_water - previous.high_water;
                    }
                }
            }
            history.latest = Some(current);
            history.changes.push_front(Some(change));
            Ok(true)
        })?;
        Ok(())
    }

    pub fn usage(&self, account: &AccountId, now: i64) -> io::Result<WeeklyUsage> {
        let history: WeeklyHistory = read(&self.path(account, "weekly.json"))?;
        let Some(latest) = history.latest else {
            return Ok(WeeklyUsage::default());
        };
        let age = now.div_euclid(60) - latest.at.div_euclid(60);
        let window = |minutes: i64| {
            let mut samples = 0_u16;
            let mut covered = 0_u16;
            let mut sum = 0.0;
            let mut previous = None;
            // Do not apportion a delta that straddles the window boundary.
            for (offset, delta) in history.changes.iter().enumerate() {
                let age = age + offset as i64;
                if age > minutes {
                    break;
                }
                if age >= 0
                    && let Some(delta) = delta
                {
                    samples += 1;
                    if let Some((newer, value)) = previous {
                        covered += (offset - newer) as u16;
                        sum += value;
                    }
                    previous = Some((offset, *delta));
                }
            }
            // Avoid subtraction noise at strict routing boundaries (e.g. 70.55 - 70).
            let percent = (covered != 0).then(|| (sum * 1e9_f64).round() / 1e9);
            (percent, samples, covered)
        };
        let (last_hour_percent, hour_samples, hour_covered_minutes) = window(/*minutes*/ 60);
        let (day_percent, day_samples, day_covered_minutes) = window(DAY_MINUTES);
        Ok(WeeklyUsage {
            last_hour_percent,
            average_hour_percent: day_percent
                .map(|day| day * 60.0 / f64::from(day_covered_minutes)),
            day_percent,
            hour_samples,
            day_samples,
            hour_covered_minutes,
            day_covered_minutes,
        })
    }
}
