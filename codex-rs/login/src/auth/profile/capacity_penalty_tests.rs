use super::*;
use codex_protocol::ThreadId;
use pretty_assertions::assert_eq;
use tempfile::tempdir;

#[test]
fn one_long_overload_excludes_until_the_configured_expiry_across_restart() -> io::Result<()> {
    let home = tempdir()?;
    let account = AccountId::generate();
    let store = CapacityPenaltyStore::new(home.path());
    for now in 100..105 {
        assert_eq!(
            store.record(&account, ModelCapacityOutcome::AtCapacity, now)?,
            ModelCapacityObservation {
                consecutive: 0,
                penalty_count: 0,
                penalty_applied: false,
                next_expiry_at: None,
            }
        );
    }
    let outcome = ModelCapacityOutcome::LongOverload {
        penalty_seconds: 75,
    };
    assert_eq!(
        store.record(&account, outcome, /*now*/ 105)?,
        ModelCapacityObservation {
            consecutive: 0,
            penalty_count: 1,
            penalty_applied: true,
            next_expiry_at: Some(180),
        }
    );
    let reopened = CapacityPenaltyStore::new(home.path());
    reopened.record(&account, ModelCapacityOutcome::Other, /*now*/ 106)?;
    assert_eq!(
        account_penalties(home.path(), /*now*/ 179)?,
        HashMap::from([(
            account,
            vec![AccountPenalty {
                reason: "long_overload".to_string(),
                expires_at: 180,
            }]
        )])
    );
    assert!(
        reopened
            .exclusions(None, /*now*/ 180)?
            .penalized_until
            .is_empty()
    );
    assert!(account_penalties(home.path(), /*now*/ 180)?.is_empty());
    Ok(())
}

#[test]
fn model_access_rejection_expires_independently_of_capacity() -> io::Result<()> {
    let home = tempdir()?;
    let account = AccountId::generate();
    let store = CapacityPenaltyStore::new(home.path());
    let expiry = store.record_model_access_rejection(&account, "restricted", /*now*/ 10)?;
    assert_eq!(expiry, 10 + MODEL_ACCESS_SECONDS);
    assert_eq!(
        store.record_model_access_rejection(&account, "restricted", /*now*/ 11)?,
        expiry
    );
    let reopened = CapacityPenaltyStore::new(home.path());
    assert!(
        reopened
            .exclusions(Some("other"), /*now*/ 14)?
            .incompatible
            .is_empty()
    );
    assert_eq!(
        reopened
            .exclusions(Some("restricted"), expiry - 1)?
            .incompatible,
        HashSet::from([account])
    );
    assert!(
        reopened
            .exclusions(Some("restricted"), expiry)?
            .incompatible
            .is_empty()
    );
    Ok(())
}

#[test]
fn compatibility_failures_persist_independent_reasons_and_twelve_hour_expiry() -> io::Result<()> {
    let home = tempdir()?;
    let account = AccountId::generate();
    let store = CapacityPenaltyStore::new(home.path());
    let thread = ThreadId::new();
    // Existing expiry-only records remain exclusions. The retired streak cannot be carried forward.
    let old = serde_json::json!({"accounts": { (account.as_str()): {
        "chats": { (thread.to_string()): { "consecutive": 2 } }, "penalties": [30]
    }}});
    std::fs::write(home.path().join(STATE_FILE), old.to_string())?;
    assert_eq!(
        store.exclusions(None, /*now*/ 10)?.penalized_until,
        HashMap::from([(account.clone(), 30)])
    );
    for (now, outcome) in [
        (11, ModelCapacityOutcome::AudioProbeRejected),
        (12, ModelCapacityOutcome::ReasoningEffortDisabledRejected),
        (13, ModelCapacityOutcome::AstraBufferingMarkerMissing),
    ] {
        store.record(&account, outcome, now)?;
    }
    let expected = [
        "audio_probe_failed",
        "disabled_reasoning_rejected",
        "safety_buffering_missing",
    ]
    .into_iter()
    .zip(11..=13)
    .map(|(reason, at)| AccountPenalty {
        reason: reason.to_string(),
        expires_at: at + 43_200,
    })
    .collect();
    assert_eq!(
        account_penalties(home.path(), /*now*/ 30)?,
        HashMap::from([(account.clone(), expected)])
    );
    assert_eq!(
        store.exclusions(None, /*now*/ 30)?.penalized_until,
        HashMap::from([(account, 43_213)])
    );
    assert!(account_penalties(home.path(), /*now*/ 43_213)?.is_empty());
    Ok(())
}
