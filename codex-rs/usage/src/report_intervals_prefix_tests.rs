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
fn restored_durations_extend_only_the_disjoint_tail_and_survive_another_save() -> Result<()> {
    let range = TimeRange::all();
    let mut fresh = IntervalAccumulator::new(range, /*cancellation*/ None);
    let mut prefix = IntervalAccumulator::new(range, /*cancellation*/ None);
    for fold in [&mut fresh, &mut prefix] {
        for observation in [
            row(),
            IntervalObservation {
                owner: Some("b"),
                start: Some(5),
                end: Some(20),
                ..row()
            },
            IntervalObservation {
                kind: Some("wait"),
                start: Some(8),
                end: Some(16),
                ..row()
            },
        ] {
            fold.observe_grouped(observation, /*group*/ &mut None)?;
        }
    }
    let mut bytes = Vec::new();
    prefix.save_prefix(&mut bytes)?;
    let unchanged = IntervalAccumulator::restore_prefix(range, &mut bytes.as_slice())?;
    let saved = &unchanged.groups.metrics[0];
    assert_eq!(
        (saved.active_ms, saved.elapsed_ms, saved.wait_ms),
        (45, 35, 8)
    );
    assert_eq!(unchanged.finish()?.outcomes, prefix.finish()?.outcomes);

    let mut restored = IntervalAccumulator::restore_prefix(range, &mut bytes.as_slice())?;
    for fold in [&mut restored, &mut fresh] {
        for observation in [
            // Same owner and membership as the final saved span. Touching
            // the boundary must not mutate the already-merged interval.
            IntervalObservation {
                start: Some(40),
                end: Some(55),
                ..row()
            },
            IntervalObservation {
                kind: Some("wait"),
                start: Some(60),
                end: Some(80),
                ..row()
            },
            IntervalObservation {
                owner: Some("c"),
                start: Some(48),
                end: Some(64),
                ..row()
            },
        ] {
            fold.observe_grouped(observation, /*group*/ &mut None)?;
        }
    }
    bytes.clear();
    restored.save_prefix(&mut bytes)?;
    let mut again = IntervalAccumulator::restore_prefix(range, &mut bytes.as_slice())?;
    let combined = &again.groups.metrics[0];
    assert_eq!(
        (combined.active_ms, combined.elapsed_ms, combined.wait_ms),
        (76, 59, 28)
    );
    // A row strictly after the last *start* can still overlap the prefix.
    for fold in [&mut again, &mut fresh] {
        fold.observe_grouped(
            IntervalObservation {
                kind: Some("wait"),
                start: Some(65),
                end: Some(85),
                ..row()
            },
            /*group*/ &mut None,
        )?;
    }
    let actual = again.finish()?;
    let expected = fresh.finish()?;
    assert_eq!(actual.outcomes, expected.outcomes);
    assert_eq!(actual.activities, expected.activities);
    assert_eq!(actual.facets, expected.facets);
    Ok(())
}

#[test]
fn prefix_uses_the_maximum_end_and_rejects_reordered_records() -> Result<()> {
    let range = TimeRange::all();
    let mut fold = IntervalAccumulator::new(range, /*cancellation*/ None);
    for observation in [
        IntervalObservation {
            end: Some(100),
            ..row()
        },
        IntervalObservation {
            owner: Some("b"),
            start: Some(20),
            end: Some(30),
            ..row()
        },
    ] {
        fold.observe_grouped(observation, /*group*/ &mut None)?;
    }
    let mut saved = Vec::new();
    fold.save_prefix(&mut saved)?;
    let mut restored = IntervalAccumulator::restore_prefix(range, &mut saved.as_slice())?;
    restored.observe_grouped(
        IntervalObservation {
            start: Some(40),
            end: Some(60),
            ..row()
        },
        /*group*/ &mut None,
    )?;
    let report = restored.finish()?;
    let totals = &report.outcomes["totals"];
    assert_eq!((totals.active_ms, totals.elapsed_ms), (100, 90));

    let last = saved.len() - SHORT_BYTES;
    saved[last + 4..last + 8].copy_from_slice(&(-1i32).to_le_bytes());
    assert!(IntervalAccumulator::restore_prefix(range, &mut saved.as_slice()).is_err());
    saved[last + 4..last + 8].copy_from_slice(&10i32.to_le_bytes());
    saved[last - 4..last].copy_from_slice(&91u32.to_le_bytes());
    assert!(IntervalAccumulator::restore_prefix(range, &mut saved.as_slice()).is_err());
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
