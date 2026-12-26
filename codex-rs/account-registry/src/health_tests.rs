use std::io;

use pretty_assertions::assert_eq;

use super::*;

const START: i64 = 1_800_000_000;
const MINUTE: i64 = 60;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

#[test]
fn weekly_change_uses_only_observed_intervals_across_restart_and_reset() -> io::Result<()> {
    let home = tempdir()?;
    let account = id(/*value*/ 1);
    let store = AccountHealthStore::new(home.path());
    assert_eq!(store.usage(&account, START)?, WeeklyUsage::default());
    let reset = START + 40 * MINUTE;
    store.record_weekly(&account, START, /*used_percent*/ 70.0, Some(reset))?;
    store.record_weekly(
        &account,
        START + 59,
        /*used_percent*/ 99.0,
        Some(reset),
    )?;
    assert_eq!(store.usage(&account, START + 59)?.last_hour_percent, None);
    let store = AccountHealthStore::new(home.path());
    store.record_weekly(
        &account,
        START + MINUTE,
        /*used_percent*/ 70.55,
        Some(reset),
    )?;
    store.record_weekly(
        &account,
        START + 2 * MINUTE,
        /*used_percent*/ 70.54,
        Some(reset),
    )?;
    store.record_weekly(
        &account,
        START + 3 * MINUTE,
        /*used_percent*/ 70.55,
        /*resets_at*/ None,
    )?;
    assert_eq!(
        store.usage(&account, START + 3 * MINUTE)?.last_hour_percent,
        Some(0.55)
    );
    store.record_weekly(
        &account,
        reset,
        /*used_percent*/ 0.25,
        Some(reset + 7 * DAY),
    )?;
    store.record_weekly(
        &account,
        START + HOUR,
        /*used_percent*/ 0.45,
        Some(reset + 7 * DAY + MINUTE),
    )?;
    assert_eq!(
        store.usage(&account, START + HOUR)?,
        WeeklyUsage {
            last_hour_percent: Some(1.0),
            day_percent: Some(1.0),
            average_hour_percent: Some(1.0),
            hour_samples: 6,
            day_samples: 6,
            hour_covered_minutes: 60,
            day_covered_minutes: 60,
        }
    );
    let later = START + 2 * HOUR + MINUTE;
    assert_eq!(store.usage(&account, later)?.last_hour_percent, None);
    assert_eq!(store.usage(&account, later)?.day_percent, Some(1.0));
    assert_eq!(store.usage(&account, later + DAY)?, WeeklyUsage::default());
    store.record_weekly(
        &account,
        later + DAY,
        /*used_percent*/ 80.0,
        /*resets_at*/ None,
    )?;
    assert_eq!(store.usage(&account, later + DAY)?.day_percent, None);

    let t = later + DAY;
    let new_reset = t + MINUTE + 7 * DAY;
    // A changed deadline without a counter drop is a correction. The next
    // reading rolls over early, then increases within the new window.
    for (minutes, used, deadline) in [
        (1, 81.0, t + HOUR),
        (2, 0.2, new_reset),
        (3, 0.3, new_reset),
        (4, 0.29, new_reset + 1),
        (5, 0.4, new_reset + 1),
    ] {
        store.record_weekly(&account, t + minutes * MINUTE, used, Some(deadline))?;
    }
    assert_eq!(
        store.usage(&account, t + 5 * MINUTE)?.day_percent,
        Some(1.4)
    );
    Ok(())
}

#[test]
fn diagnostic_reclaims_abandoned_work_and_only_rechecks_completed_profiles_when_active()
-> io::Result<()> {
    let home = tempdir()?;
    let a = id(/*value*/ 1);
    let store = AccountHealthStore::new(home.path());
    let other = AccountHealthStore::new(home.path());
    assert!(store.claim_diagnostic(&a, START * 1000, /*active*/ false)?);
    assert!(!other.claim_diagnostic(&a, START * 1000, /*active*/ true)?);
    let retry = START + 3 * MINUTE;
    assert!(other.claim_diagnostic(&a, retry * 1000, /*active*/ false)?);
    store.cancel_diagnostic(&a)?;
    assert!(other.diagnostic_state(&a, retry)?.diagnostic_in_flight);
    assert!(
        store
            .finish_diagnostic(&a, retry, WavResult::Failed, (retry + HOUR) * 1000)
            .is_err()
    );
    other.cancel_diagnostic(&a)?;
    assert!(store.claim_diagnostic(&a, retry * 1000, /*active*/ false)?);
    store.finish_diagnostic(&a, retry, WavResult::Inconclusive, (retry + MINUTE) * 1000)?;
    assert!(!other.claim_diagnostic(&a, retry * 1000, /*active*/ false)?);
    assert!(other.claim_diagnostic(&a, (retry + MINUTE) * 1000, /*active*/ false)?);
    other.finish_diagnostic(
        &a,
        retry + MINUTE,
        WavResult::Passed,
        (retry + HOUR) * 1000 + 723,
    )?;
    let due = (retry + HOUR) * 1000 + 723;
    assert!(!store.claim_diagnostic(&a, due - 1, /*active*/ true)?);
    assert!(!store.claim_diagnostic(&a, due, /*active*/ false)?);
    assert!(store.claim_diagnostic(&a, due, /*active*/ true)?);
    store.finish_diagnostic(
        &a,
        retry + HOUR,
        WavResult::Failed,
        (retry + 2 * HOUR) * 1000,
    )?;
    let counts = AccountHealthCounts {
        wav_passed: 1,
        wav_failed: 1,
        wav_inconclusive: 1,
        ..Default::default()
    };
    assert_eq!(
        AccountHealthStore::new(home.path()).summary(&a, retry + HOUR)?,
        AccountHealthSummary {
            lifetime: counts.clone(),
            last_24h: counts,
            last_diagnostic: Some(WavResult::Failed),
            last_diagnostic_at: Some(retry + HOUR),
            next_diagnostic_at: Some(retry + 2 * HOUR),
            ..Default::default()
        }
    );
    assert_eq!(
        store.summary(&a, retry + DAY + HOUR)?.last_24h,
        AccountHealthCounts::default()
    );
    Ok(())
}

#[test]
fn request_statistics_preserve_missing_advice_and_slot_lifetime() -> io::Result<()> {
    let home = tempdir()?;
    let a = id(/*value*/ 1);
    let store = AccountHealthStore::new(home.path())
        .with_overload_threshold(StdDuration::from_secs(/*secs*/ 60));
    store.record_request(
        &a,
        START,
        /*overload*/ None,
        Some(BufferingResult::Present),
    )?;
    store.record_request(&a, START, Some(None), Some(BufferingResult::Missing))?;
    for (offset, seconds) in [1, 60, 100, 301].into_iter().enumerate() {
        let delay = StdDuration::from_secs(seconds);
        store.record_request(
            &a,
            START + offset as i64 * HOUR,
            Some(Some(delay)),
            (offset == 0).then_some(BufferingResult::Rejected),
        )?;
    }
    let counts = AccountHealthCounts {
        requests: 6,
        overloads: 5,
        buffering_true: 1,
        buffering_missing: 2,
        buffering_rejected: 1,
        retry_after: RetryAfterStats {
            count: 4,
            total_ms: 462_000,
            min_ms: Some(1000),
            max_ms: Some(301_000),
            median_ms: Some(80_000),
            p95_ms: Some(301_000),
            above_threshold: 2,
            buckets: [1, 0, 0, 0, 1, 1, 0, 1],
            percentiles_approximate: false,
        },
        ..Default::default()
    };
    let reopened = AccountHealthStore::new(home.path());
    assert_eq!(reopened.summary(&a, START + 3 * HOUR)?.last_24h, counts);
    let later = START + 25 * HOUR;
    reopened.record_request(&a, later, /*overload*/ None, /*buffering*/ None)?;
    let summary = store.summary(&a, later)?;
    assert_eq!(
        summary.lifetime,
        AccountHealthCounts {
            requests: 7,
            ..counts
        }
    );
    assert_eq!(
        (
            summary.last_24h.requests,
            summary.last_24h.retry_after.count
        ),
        (3, 2)
    );
    assert_eq!(
        store.summary(&id(/*value*/ 2), later)?,
        AccountHealthSummary::default()
    );
    Ok(())
}

#[test]
fn independent_processes_share_sampler_claim_and_never_lose_health_updates() -> io::Result<()> {
    const CHILD: &str = "CODEX_ACCOUNT_HEALTH_TEST_HOME";
    let a = id(/*value*/ 1);
    if let Some(home) = std::env::var_os(CHILD) {
        let home = std::path::PathBuf::from(home);
        let store = AccountHealthStore::new(&home);
        assert!(store.try_claim_sampler(&a)?.is_none());
        let b = id(/*value*/ 2);
        assert!(store.try_claim_sampler(&b)?.is_some());
        fs::write(home.join("ready"), b"")?;
        wait_for_path(&home.join("start"));
        if store.claim_diagnostic(&a, START * 1000, /*active*/ false)? {
            store.finish_diagnostic(&a, START, WavResult::Passed, (START + HOUR) * 1000)?;
        }
        for _ in 0..8 {
            store.record_request(&a, START, Some(None), /*buffering*/ None)?;
        }
        return Ok(());
    }

    let home = tempdir()?;
    let store = AccountHealthStore::new(home.path());
    let sampler = store.try_claim_sampler(&a)?.expect("first sampler");
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", "tests::health_tests::independent_processes_share_sampler_claim_and_never_lose_health_updates"])
        .env(CHILD, home.path())
        .spawn()?;
    wait_for_path(&home.path().join("ready"));
    fs::write(home.path().join("start"), b"")?;
    if store.claim_diagnostic(&a, START * 1000, /*active*/ false)? {
        store.finish_diagnostic(&a, START, WavResult::Passed, (START + HOUR) * 1000)?;
    }
    for _ in 0..8 {
        store.record_request(
            &a,
            START,
            /*overload*/ None,
            Some(BufferingResult::Present),
        )?;
    }
    assert!(wait_for_child(&mut child).success());
    drop(sampler);
    let reopened = AccountHealthStore::new(home.path());
    assert!(reopened.try_claim_sampler(&a)?.is_some());
    let expected = AccountHealthCounts {
        requests: 16,
        overloads: 8,
        buffering_true: 8,
        wav_passed: 1,
        ..Default::default()
    };
    let summary = reopened.summary(&a, START)?;
    assert_eq!(summary.lifetime, expected);
    assert_eq!(summary.last_24h, expected);
    let private = home.path().join("accounts/health").join(a.as_str());
    codex_private_storage::verify_private_directory(&private).unwrap();
    for entry in fs::read_dir(private)? {
        codex_private_storage::verify_private_file(&entry?.path()).unwrap();
    }
    Ok(())
}
