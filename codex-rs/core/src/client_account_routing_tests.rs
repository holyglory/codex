use super::*;
use crate::cyber_access_program::RequiredCyberAccessPrograms;
use crate::rollout_budget::RolloutBudget;
use crate::rollout_budget::ThreadBudgetAccount;
use crate::rollout_budget::ThreadBudgetPolicy;
use codex_login::AuthManagerLease;
use codex_protocol::turn_input::CyberAccessProgram;

#[test_case::test_case(false; "fresh_transport")]
#[test_case::test_case(true; "cached_transport")]
fn account_switch_preserves_current_request_policies(reuse_transport: bool) -> anyhow::Result<()> {
    let mut client = test_model_client(SessionSource::Cli);
    let manager = AuthManager::from_auth_for_testing(CodexAuth::from_api_key("selected-account"));
    let lease = Arc::new(AuthManagerLease::legacy(Arc::clone(&manager)));
    if reuse_transport {
        // Populate the connection cache before installing the current turn's policies.
        client.for_auth_lease(Arc::clone(&lease), /*model_capacity_router*/ None)?;
    }
    let budget = Arc::new(RolloutBudget::default());
    client = client.with_budget_policy(ThreadBudgetPolicy::new(ThreadBudgetAccount::Shared(
        Arc::clone(&budget),
    ))?);
    client.required_cyber_access_programs = Some(Arc::new(RequiredCyberAccessPrograms {
        allowed: vec![CyberAccessProgram::Standard],
    }));
    let selected =
        client.for_auth_lease(Arc::clone(&lease), /*model_capacity_router*/ None)?;
    let metadata = test_responses_metadata_for_client(
        &selected,
        Some("turn"),
        "window".into(),
        /*parent_thread_id*/ None,
        TestCodexResponsesRequestKind::Turn,
    );
    assert!(Arc::ptr_eq(
        &selected.auth_manager().expect("selected auth"),
        &manager
    ));
    selected.check_generation_start(&metadata)?;
    selected.validate_required_cyber_access_program(Some(CyberAccessProgram::Standard.into()))?;
    assert!(
        selected
            .validate_required_cyber_access_program(/*programs*/ None)
            .is_err()
    );
    budget.stop_new_work();
    assert!(matches!(
        selected
            .check_generation_start(&metadata)
            .expect_err("exhausted rollout")
            .details(),
        codex_protocol::error::CodexErrorDetails::SessionBudgetExceeded
    ));
    // Re-entering with the already selected account must preserve the same stop.
    let same_account = selected.for_auth_lease(lease, /*model_capacity_router*/ None)?;
    assert!(matches!(
        same_account
            .check_generation_start(&metadata)
            .expect_err("exhausted rollout")
            .details(),
        codex_protocol::error::CodexErrorDetails::SessionBudgetExceeded
    ));
    assert!(
        same_account
            .validate_required_cyber_access_program(/*programs*/ None)
            .is_err()
    );
    Ok(())
}
