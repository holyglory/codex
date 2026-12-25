//! Read-only account telemetry. Counts refer to attempts, never synthesized
//! from a final turn status. The list omits the lifetime history and thread IDs.
use super::AccountCommandError;
use super::AccountView;
use super::JSON_SCHEMA_VERSION;
use super::TurnSuccessRate;
use super::credits;
use super::limits;
use super::print_json;
use super::read_or_empty;
use super::resolve_account;
use super::table;
use codex_account_registry::AccountHealthCounts;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::AccountHealthSummary;
use codex_account_registry::RegistryStore;
use codex_account_registry::WavResult;
use codex_account_registry::WeeklyUsage;
use codex_core::config::Config;
use codex_login::AccountPenalty;
use codex_protocol::ThreadId;
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RollingHealth {
    weekly: WeeklyUsage,
    last_24h: AccountHealthCounts,
}

impl From<AccountHealthSummary> for RollingHealth {
    fn from(summary: AccountHealthSummary) -> Self {
        Self {
            weekly: summary.weekly,
            last_24h: summary.last_24h,
        }
    }
}

fn percent(value: Option<f64>) -> String {
    value.map_or_else(
        || "n/a".into(),
        |n| {
            let rounded = (n * 100.0).round() / 100.0;
            format!("{rounded}%")
        },
    )
}

fn rate(count: u64, total: u64) -> String {
    let fraction = (total > 0).then(|| count as f64 * 100.0 / total as f64);
    format!("{count}/{total},{}", percent(fraction))
}

pub(super) fn columns(health: Option<&RollingHealth>) -> [String; 4] {
    let Some(health) = health else {
        return std::array::from_fn(|_| "unavailable".into());
    };
    let counts = &health.last_24h;
    let weekly = &health.weekly;
    [
        format!(
            "{}({})",
            percent(weekly.average_hour_percent),
            percent(weekly.day_percent)
        ),
        rate(counts.wav_passed, counts.wav_passed + counts.wav_failed),
        rate(
            counts.buffering_true,
            counts.buffering_true + counts.buffering_missing,
        ),
        rate(counts.overloads, counts.requests),
    ]
}

fn reason(penalty: &AccountPenalty) -> &'static str {
    match penalty.reason.as_str() {
        "audio_probe_failed" => "WAV",
        "safety_buffering_missing" => "safety",
        "disabled_reasoning_rejected" => "reasoning",
        "long_overload" => "overload",
        _ => "capacity",
    }
}

pub(super) fn penalty_label(penalties: Option<&[AccountPenalty]>, now: i64) -> String {
    match penalties {
        None => "unavailable".into(),
        Some([]) => "none".into(),
        Some(active) => active
            .iter()
            .map(|penalty| {
                let time = limits::reset_countdown(Some(penalty.expires_at), now).replace(' ', "");
                format!("{} {time}", reason(penalty))
            })
            .collect::<Vec<_>>()
            .join(", "),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report<'a> {
    schema_version: u32,
    observed_at: i64,
    wav_diagnostic: bool,
    overload_retry_threshold_seconds: u64,
    overload_penalty_seconds: u64,
    accounts: Vec<Details<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Details<'a> {
    alias: &'a str,
    enabled: bool,
    authenticated: bool,
    priority: u32,
    plan: String,
    credit_usage_enabled: bool,
    limits: limits::AccountLimitsJson,
    turn_success_rate: Option<TurnSuccessRate>,
    health: Option<AccountHealthSummary>,
    penalties: Option<Vec<AccountPenalty>>,
    assigned_threads: Option<Vec<ThreadId>>,
    running_turns: Option<Vec<Option<ThreadId>>>,
}

pub(in crate::account_cmd) async fn info(
    config: &Config,
    store: &RegistryStore,
    reference: Option<&str>,
    json: bool,
) -> Result<(), AccountCommandError> {
    let registry = read_or_empty(store)?;
    let selected = match reference {
        Some(reference) => std::slice::from_ref(resolve_account(&registry, reference)?),
        None => registry.accounts.as_slice(),
    };
    let (fresh, turns) = tokio::join!(
        limits::fetch_all(config, selected),
        store.turn_outcome_counts(&config.sqlite),
    );
    let fresh = fresh.unwrap_or_else(|_| {
        selected
            .iter()
            .map(|account| limits::unknown(account, "credentialUnavailable"))
            .collect()
    });
    let home = config.codex_home.as_path();
    let now = chrono::Utc::now().timestamp();
    let health = AccountHealthStore::new(home);
    let mut penalties = codex_login::account_penalties(home, now).ok();
    let mut assigned = codex_core::assigned_account_threads(home).ok();
    let mut active = codex_login::active_account_turns(home).ok();
    let mut accounts = Vec::new();
    for (profile, limits) in selected.iter().zip(fresh) {
        let view = AccountView::load(config, &registry, profile)?;
        let id = &profile.id;
        accounts.push(Details {
            alias: profile.alias.as_str(),
            enabled: profile.enabled,
            authenticated: view.authenticated,
            priority: profile.priority,
            plan: table::plan_label(&view, Some(&limits)),
            credit_usage_enabled: profile.credit_usage_enabled,
            limits,
            turn_success_rate: turns
                .as_ref()
                .ok()
                .map(|turns| turns.get(id).copied().unwrap_or_default().into()),
            health: health.summary(id, now).ok(),
            penalties: penalties
                .as_mut()
                .map(|map| map.remove(id).unwrap_or_default()),
            assigned_threads: assigned
                .as_mut()
                .map(|map| map.remove(id).unwrap_or_default()),
            running_turns: active
                .as_mut()
                .map(|map| map.remove(id).unwrap_or_default()),
        });
    }
    let report = Report {
        schema_version: JSON_SCHEMA_VERSION,
        observed_at: now,
        wav_diagnostic: config.account_routing.wav_diagnostic,
        overload_retry_threshold_seconds: config.account_routing.overload_retry_threshold_seconds,
        overload_penalty_seconds: config.account_routing.overload_penalty_seconds,
        accounts,
    };
    if json {
        print_json(&report)
    } else {
        print_report(&report);
        Ok(())
    }
}

fn print_report(report: &Report<'_>) {
    if report.accounts.is_empty() {
        println!("No account profiles configured.");
        return;
    }
    let wav = if report.wav_diagnostic {
        "enabled"
    } else {
        "disabled"
    };
    println!(
        "WAV diagnostic {wav}   Overload penalty {}s for advice above {}s",
        report.overload_penalty_seconds, report.overload_retry_threshold_seconds
    );
    for entry in &report.accounts {
        let status = if !entry.enabled {
            "disabled"
        } else if entry.authenticated {
            "enabled"
        } else {
            "signed out"
        };
        println!(
            "\n{}   {}   Priority {}   {status}",
            entry.alias, entry.plan, entry.priority
        );
        let limits = &entry.limits;
        let usage = if entry.credit_usage_enabled {
            "enabled"
        } else {
            "disabled"
        };
        let resets = limits.banked_resets.as_ref().map_or_else(
            || "unknown".to_string(),
            |resets| {
                if resets.available_count == 0 {
                    return "none".to_string();
                }
                format!(
                    "{} (first expires {})",
                    resets.available_count,
                    limits::reset_label(resets.soonest_expires_at)
                )
            },
        );
        println!(
            "  Credits {}   Credit use {usage}   Banked resets {resets}",
            credits::label(Some(limits))
        );
        if let Some(bucket) = limits.observed_codex_bucket() {
            for window in bucket.primary.iter().chain(&bucket.secondary) {
                println!("  Quota {}", limits::window_label(Some(window)));
            }
        } else {
            println!(
                "  Quota unavailable ({})",
                limits.reason.unwrap_or("unknown")
            );
        }
        let success = entry.turn_success_rate.as_ref().map_or_else(
            || "unavailable".into(),
            |rate_value| rate(rate_value.success, rate_value.total),
        );
        println!("  Turn success {success}");
        println!(
            "  Penalty {}",
            penalty_label(entry.penalties.as_deref(), report.observed_at)
        );
        for penalty in entry.penalties.iter().flatten() {
            println!(
                "    {} expires {}",
                reason(penalty),
                limits::reset_label(Some(penalty.expires_at))
            );
        }
        if let Some(assigned) = &entry.assigned_threads {
            println!("  Assigned chats {}", assigned.len());
            for id in assigned {
                println!("    {id}");
            }
        } else {
            println!("  Assigned chats unavailable");
        }
        if let Some(running) = &entry.running_turns {
            println!("  Running turns {}", running.len());
            for id in running.iter().flatten() {
                println!("    {id}");
            }
        } else {
            println!("  Running turns unavailable");
        }
        let Some(health) = &entry.health else {
            println!("  Account health unavailable");
            continue;
        };
        let weekly = health.weekly;
        println!(
            "  Weekly quota consumed   Last hour {}   Last 24h {}   Average {}/h",
            percent(weekly.last_hour_percent),
            percent(weekly.day_percent),
            percent(weekly.average_hour_percent)
        );
        println!(
            "  Coverage   Last hour {} min ({} readings)   Last 24h {} min ({} readings)",
            weekly.hour_covered_minutes,
            weekly.hour_samples,
            weekly.day_covered_minutes,
            weekly.day_samples
        );
        let last = match health.last_diagnostic {
            Some(WavResult::Passed) => "passed",
            Some(WavResult::Failed) => "failed",
            Some(WavResult::Inconclusive) => "inconclusive",
            None => "never checked",
        };
        let next = if !report.wav_diagnostic {
            "disabled".to_owned()
        } else if health.diagnostic_in_flight {
            "in progress".to_owned()
        } else if entry.running_turns.as_ref().is_some_and(Vec::is_empty)
            && matches!(
                health.last_diagnostic,
                Some(WavResult::Passed | WavResult::Failed)
            )
        {
            format!(
                "on use after {}",
                limits::reset_label(health.next_diagnostic_at)
            )
        } else {
            limits::reset_label(health.next_diagnostic_at)
        };
        let checked = health.last_diagnostic_at.map_or_else(String::new, |time| {
            format!(" at {}", limits::reset_label(Some(time)))
        });
        println!("  Last WAV {last}{checked}   Next {next}");
        for (window, counts) in [
            ("Last 24h", &health.last_24h),
            ("Lifetime", &health.lifetime),
        ] {
            println!("  {window}");
            print_counts(counts);
        }
    }
}

fn print_counts(counts: &AccountHealthCounts) {
    println!(
        "    WAV {} passed, {} failed, {} inconclusive",
        counts.wav_passed, counts.wav_failed, counts.wav_inconclusive
    );
    println!(
        "    Safety buffering {} confirmed, {} missing ({} rejected)",
        counts.buffering_true, counts.buffering_missing, counts.buffering_rejected
    );
    let delay = &counts.retry_after;
    println!(
        "    Overloaded {}   Above threshold {}   Without advice {}",
        rate(counts.overloads, counts.requests),
        delay.above_threshold,
        counts.overloads.saturating_sub(delay.count)
    );
    println!(
        "    WAV requests {}   Overloaded {}",
        counts.wav_requests, counts.wav_overloads
    );
    if delay.count == 0 {
        return;
    }
    let seconds = |value: Option<u64>| {
        value.map_or_else(
            || "n/a".to_string(),
            |ms| format!("{}s", ms as f64 / 1000.0),
        )
    };
    let qualifier = if delay.percentiles_approximate {
        " (approximate percentiles)"
    } else {
        ""
    };
    println!(
        "    Retry delays   Min {}   Mean {:.3}s   Median {}   P95 {}   Max {}{qualifier}",
        seconds(delay.min_ms),
        delay.total_ms as f64 / delay.count as f64 / 1000.0,
        seconds(delay.median_ms),
        seconds(delay.p95_ms),
        seconds(delay.max_ms)
    );
    let [a, b, c, d, e, f, g, h] = delay.buckets;
    println!(
        "    Delays in seconds   ≤1 {a}   >1–5 {b}   >5–10 {c}   >10–30 {d}   >30–60 {e}   >60–100 {f}   >100–300 {g}   >300 {h}"
    );
}
