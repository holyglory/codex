use pretty_assertions::assert_eq;

use super::*;

fn row() -> IntervalObservation<'static> {
    IntervalObservation {
        work: [Some("project"), Some("stream"), Some("α")],
        phase: Some("implementation"),
        activity: Some("coding"),
        kind: Some("model"),
        owner: Some("a"),
        start: Some(10),
        end: Some(40),
        weight: 1,
        retired: false,
    }
}

#[test]
fn restored_union_includes_late_overlaps_and_pending_lifecycle_bounds() -> Result<()> {
    let range = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 10_000_000_000)?;
    let extended = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 10_000_000_001)?;
    let mut prefix = IntervalAccumulator::new(range, /*cancellation*/ None);
    let mut fresh = IntervalAccumulator::new(extended, /*cancellation*/ None);
    for accumulator in [&mut prefix, &mut fresh] {
        for observation in [
            row(),
            IntervalObservation {
                owner: Some("b"),
                start: Some(30),
                end: Some(45),
                ..row()
            },
            IntervalObservation {
                kind: Some("wait"),
                start: Some(5),
                end: Some(25),
                ..row()
            },
            IntervalObservation {
                work: [None; 3],
                start: Some(4),
                end: Some(12),
                owner: None,
                ..row()
            },
            IntervalObservation {
                retired: true,
                weight: 7,
                activity: Some("planning"),
                ..row()
            },
            IntervalObservation {
                kind: Some("wait"),
                end: None,
                ..row()
            },
            IntervalObservation {
                end: Some(10),
                ..row()
            },
            IntervalObservation {
                start: Some(5_000_000_000),
                end: Some(10_000_000_000),
                ..row()
            },
        ] {
            accumulator.observe_grouped(observation, /*group*/ &mut None)?;
        }
    }
    let mut saved = Vec::new();
    prefix.save_prefix(&mut saved)?;
    saved.extend_from_slice(b"next");
    let mut input = saved.as_slice();
    let mut restored = IntervalAccumulator::restore_prefix(extended, &mut input)?;
    assert_eq!(input, b"next");

    for accumulator in [&mut restored, &mut fresh] {
        for observation in [
            IntervalObservation {
                start: Some(9_000_000_000),
                end: Some(10_000_000_001),
                ..row()
            },
            IntervalObservation {
                start: Some(0),
                end: Some(35),
                ..row()
            },
            IntervalObservation {
                owner: Some("b"),
                start: Some(20),
                end: Some(50),
                ..row()
            },
            IntervalObservation {
                start: Some(25),
                end: Some(52),
                ..row()
            },
            IntervalObservation {
                kind: Some("wait"),
                start: Some(15),
                end: Some(35),
                ..row()
            },
        ] {
            accumulator.observe_grouped(observation, /*group*/ &mut None)?;
        }
    }
    let mut actual = restored.finish()?;
    let mut expected = fresh.finish()?;
    let total = &actual.outcomes["totals"];
    assert_eq!(
        (total.active_ms, total.elapsed_ms, total.wait_ms),
        (5_000_000_083, 5_000_000_053, 30)
    );
    for report in [&mut actual, &mut expected] {
        for labels in report.activities.values_mut() {
            labels.sort();
        }
    }
    assert_eq!(actual.outcomes, expected.outcomes);
    assert_eq!(actual.activities, expected.activities);
    assert_eq!(actual.facets, expected.facets);
    Ok(())
}

#[test]
fn interval_prefix_rejects_bad_indices_clipping_truncation_and_overflow() -> Result<()> {
    let range = TimeRange::all();
    let mut prefix = IntervalAccumulator::new(range, /*cancellation*/ None);
    prefix.observe_grouped(
        IntervalObservation {
            weight: u64::MAX,
            ..row()
        },
        /*group*/ &mut None,
    )?;
    let mut saved = Vec::new();
    prefix.save_prefix(&mut saved)?;
    let mut restored = IntervalAccumulator::restore_prefix(range, &mut saved.as_slice())?;
    assert!(
        restored
            .observe_grouped(row(), /*group*/ &mut None)
            .is_err()
    );
    let clipped = TimeRange::from_millis(/*start_ms*/ 0, /*end_ms*/ 20)?;
    assert!(IntervalAccumulator::restore_prefix(clipped, &mut saved.as_slice()).is_err());
    assert!(IntervalAccumulator::restore_prefix(range, &mut &saved[..saved.len() - 1]).is_err());
    let tag = saved.len() - SHORT_BYTES;
    saved[tag..tag + 4].copy_from_slice(&1u32.to_le_bytes());
    assert!(IntervalAccumulator::restore_prefix(range, &mut saved.as_slice()).is_err());
    Ok(())
}
