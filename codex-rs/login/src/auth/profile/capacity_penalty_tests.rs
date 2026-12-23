use super::*;
use codex_protocol::ThreadId;
use pretty_assertions::assert_eq;
use tempfile::tempdir;

#[test]
fn three_consecutive_rejections_persist_a_four_hour_penalty() {
    let home = tempdir().expect("home");
    let account_id = AccountId::generate();
    let thread_id = ThreadId::from_u128(1);
    let store = CapacityPenaltyStore::new(home.path());

    assert_eq!(
        store
            .record(
                thread_id,
                &account_id,
                ModelCapacityOutcome::AtCapacity,
                100
            )
            .expect("first rejection"),
        ModelCapacityObservation {
            consecutive: 1,
            penalty_count: 0,
            penalty_applied: false,
            next_expiry_at: None,
        }
    );
    assert_eq!(
        store
            .record(
                thread_id,
                &account_id,
                ModelCapacityOutcome::AtCapacity,
                101
            )
            .expect("second rejection"),
        ModelCapacityObservation {
            consecutive: 2,
            penalty_count: 0,
            penalty_applied: false,
            next_expiry_at: None,
        }
    );
    let applied = store
        .record(
            thread_id,
            &account_id,
            ModelCapacityOutcome::AtCapacity,
            102,
        )
        .expect("third rejection");
    assert_eq!(applied.consecutive, 3);
    assert_eq!(applied.penalty_count, 1);
    assert!(applied.penalty_applied);
    assert_eq!(applied.next_expiry_at, Some(102 + PENALTY_DURATION_SECONDS));

    let reopened = CapacityPenaltyStore::new(home.path());
    assert_eq!(
        reopened
            .active_penalty_counts(/*model*/ None, /*now*/ 102)
            .expect("persisted penalty"),
        HashMap::from([(account_id, 1)])
    );
    assert!(
        reopened
            .active_penalty_counts(/*model*/ None, 102 + PENALTY_DURATION_SECONDS)
            .expect("expired penalty")
            .is_empty()
    );
}

#[test]
fn model_access_rejection_expires_independently_of_capacity() -> io::Result<()> {
    let home = tempdir()?;
    let account = AccountId::generate();
    let thread = ThreadId::new();
    let store = CapacityPenaltyStore::new(home.path());
    let expiry = store.record_model_access_rejection(&account, "restricted", /*now*/ 10)?;
    assert_eq!(expiry, 10 + PENALTY_DURATION_SECONDS);
    // Neither repeated rejections nor a capacity streak reset can extend or erase it.
    assert_eq!(
        store.record_model_access_rejection(&account, "restricted", /*now*/ 11)?,
        expiry
    );
    store.record(
        thread,
        &account,
        ModelCapacityOutcome::AtCapacity,
        /*now*/ 12,
    )?;
    store.record(
        thread,
        &account,
        ModelCapacityOutcome::Other,
        /*now*/ 13,
    )?;
    let reopened = CapacityPenaltyStore::new(home.path());
    assert!(
        reopened
            .active_penalty_counts(Some("other"), /*now*/ 14)?
            .is_empty()
    );
    assert_eq!(
        reopened.active_penalty_counts(Some("restricted"), expiry - 1)?,
        HashMap::from([(account, 1)])
    );
    assert!(
        reopened
            .active_penalty_counts(Some("restricted"), expiry)?
            .is_empty()
    );
    Ok(())
}

#[test]
fn a_non_capacity_result_breaks_the_streak_without_removing_penalties() {
    let home = tempdir().expect("home");
    let account_id = AccountId::generate();
    let thread_id = ThreadId::from_u128(2);
    let store = CapacityPenaltyStore::new(home.path());

    for now in [10, 11] {
        store
            .record(
                thread_id,
                &account_id,
                ModelCapacityOutcome::AtCapacity,
                now,
            )
            .expect("rejection");
    }
    let reset = store
        .record(thread_id, &account_id, ModelCapacityOutcome::Other, 12)
        .expect("successful result");
    assert_eq!(reset.consecutive, 0);
    assert_eq!(reset.penalty_count, 0);
    assert!(!reset.penalty_applied);
    assert_eq!(reset.next_expiry_at, None);

    let next = store
        .record(thread_id, &account_id, ModelCapacityOutcome::AtCapacity, 13)
        .expect("new streak");
    assert_eq!(next.consecutive, 1);

    // A rejected probe costs a single penalty immediately. It is not a third overload.
    let rejected = store
        .record(
            thread_id,
            &account_id,
            ModelCapacityOutcome::AudioProbeRejected,
            /*now*/ 14,
        )
        .expect("probe rejection");
    assert_eq!(
        rejected,
        ModelCapacityObservation {
            consecutive: 0,
            penalty_count: 1,
            penalty_applied: true,
            next_expiry_at: Some(14 + PENALTY_DURATION_SECONDS),
        }
    );
    let resumed = CapacityPenaltyStore::new(home.path())
        .record(
            thread_id,
            &account_id,
            ModelCapacityOutcome::AtCapacity,
            /*now*/ 15,
        )
        .expect("new streak after probe rejection");
    assert_eq!(
        resumed,
        ModelCapacityObservation {
            consecutive: 1,
            penalty_applied: false,
            ..rejected
        }
    );
    let disabled = store
        .record(
            thread_id,
            &account_id,
            ModelCapacityOutcome::ReasoningEffortDisabledRejected,
            /*now*/ 16,
        )
        .expect("disabled reasoning rejection");
    assert_eq!(
        disabled,
        ModelCapacityObservation {
            consecutive: 0,
            penalty_count: 2,
            penalty_applied: true,
            next_expiry_at: Some(14 + PENALTY_DURATION_SECONDS),
        }
    );
    assert_eq!(
        store
            .active_penalty_counts(/*model*/ None, 14 + PENALTY_DURATION_SECONDS)
            .expect("remaining penalty"),
        HashMap::from([(account_id.clone(), 1)])
    );
    let now = 16 + PENALTY_DURATION_SECONDS;
    let missing_marker = store
        .record(
            thread_id,
            &account_id,
            ModelCapacityOutcome::AstraBufferingMarkerMissing,
            now,
        )
        .expect("missing buffering marker");
    assert_eq!(
        missing_marker,
        ModelCapacityObservation {
            consecutive: 0,
            penalty_count: 1,
            penalty_applied: true,
            next_expiry_at: Some(now + PENALTY_DURATION_SECONDS),
        }
    );
    assert_eq!(
        store
            .active_penalty_counts(/*model*/ None, now + PENALTY_DURATION_SECONDS)
            .expect("expired penalty"),
        HashMap::new()
    );
}
