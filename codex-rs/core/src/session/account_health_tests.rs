use super::QuotaSample;
use super::next_sample_delay;
use codex_account_registry::AccountHealthStore;
use codex_account_registry::AccountId;
use pretty_assertions::assert_eq;
use std::io;
use std::time::Duration;

// The HTTP monitor fixture advances Tokio time, but the quota store uses UTC.
// Exercise exact UTC reply times without waiting for a real minute boundary.
#[tokio::test(start_paused = true)]
async fn weekly_samples_survive_boundary_jitter_and_keep_real_gaps() -> io::Result<()> {
    const BASE: i64 = 1_800_000_000;
    let home = tempfile::tempdir()?;
    let health = AccountHealthStore::new(home.path());
    let account = AccountId::generate();
    let mut started = BASE + 59;
    let early = QuotaSample::observed(started);
    let mut ready = BASE + 63;
    health.record_weekly(
        &account, started, /*used_percent*/ 10.0, /*resets_at*/ None,
    )?;

    // At the first :20 tick only the profile that replied at :59 needs a
    // reading. The peer that replied at :03 already covered that minute.
    let late = QuotaSample::observed(ready);
    for (minute, latency) in [(1, Some(3)), (2, Some(0)), (3, None), (4, Some(9))] {
        let delay = next_sample_delay(started.div_euclid(60), ready * 1000);
        tokio::time::advance(delay).await;
        started = ready + delay.as_secs() as i64;
        assert_eq!(started, BASE + minute * 60 + 20);
        assert!(!early.covers(started.div_euclid(60)));
        assert_eq!(late.covers(started.div_euclid(60)), minute == 1);
        ready = started + latency.unwrap_or(10);
        if latency.is_some() {
            health.record_weekly(
                &account,
                ready,
                10.0 + minute as f64,
                /*resets_at*/ None,
            )?;
        }
    }
    // A backwards UTC correction cannot leave a stale success blocking future reads.
    assert!(!late.covers((BASE + 63).div_euclid(60)));
    let usage = health.usage(&account, ready)?;
    assert_eq!(
        (
            usage.hour_samples,
            usage.hour_covered_minutes,
            usage.last_hour_percent
        ),
        (4, 4, Some(4.0))
    );
    Ok(())
}

#[test]
fn quota_timer_rephases_after_delay_and_clock_changes() {
    let minute = 10;
    for (ready_ms, next_ms) in [
        (600_000, 680_000), // Immediate startup at :00.
        (659_999, 680_000),
        (660_003, 680_000), // First batch finished just after the boundary.
        (801_000, 860_000), // The :20 slot already passed during a stall.
        (541_000, 560_000), // UTC moved back a minute.
    ] {
        assert_eq!(
            next_sample_delay(minute, ready_ms),
            Duration::from_millis((next_ms - ready_ms) as u64)
        );
    }
}
