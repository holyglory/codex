use super::*;
use crate::responses_metadata::CompactionTurnMetadata;
use codex_analytics::CompactionImplementation;
use codex_analytics::CompactionReason;
use pretty_assertions::assert_eq;

#[test]
fn capacity_failover_excludes_prewarm_manual_and_background_compaction() {
    let store = codex_extension_api::ExtensionData::new("capacity-test");
    assert!(supports_capacity_failover(
        Some(CodexResponsesRequestKind::Turn),
        &store
    ));
    for kind in [
        None,
        Some(CodexResponsesRequestKind::Prewarm),
        Some(CodexResponsesRequestKind::Memory),
    ] {
        assert!(!supports_capacity_failover(kind, &store));
    }
    for phase in [
        CompactionPhase::PreTurn,
        CompactionPhase::MidTurn,
        CompactionPhase::PostTurn,
        CompactionPhase::StandaloneTurn,
    ] {
        let kind = Some(CodexResponsesRequestKind::Compaction(
            CompactionTurnMetadata::new(
                CompactionTrigger::Auto,
                CompactionReason::ContextLimit,
                CompactionImplementation::ResponsesCompactionV2,
                phase,
            ),
        ));
        // The identical metadata is used by optional background requests.
        assert!(!supports_capacity_failover(kind, &store));
        store.insert(ForegroundCompactionCapacity);
        assert_eq!(
            supports_capacity_failover(kind, &store),
            !matches!(phase, CompactionPhase::StandaloneTurn)
        );
        let manual = Some(CodexResponsesRequestKind::Compaction(
            CompactionTurnMetadata::new(
                CompactionTrigger::Manual,
                CompactionReason::UserRequested,
                CompactionImplementation::ResponsesCompactionV2,
                phase,
            ),
        ));
        assert!(!supports_capacity_failover(manual, &store));
        let _ = store.remove::<ForegroundCompactionCapacity>();
    }
}
