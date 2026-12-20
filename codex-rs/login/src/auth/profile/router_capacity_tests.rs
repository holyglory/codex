//! Unknown backup capacity must be probed according to the actual selection rank.

#![cfg(unix)]

use super::*;
use pretty_assertions::assert_eq;

#[tokio::test]
#[serial(codex_auth_env)]
async fn unpenalized_lower_priority_backup_is_probed() {
    exercise_capacity_probe(
        /*current_penalties*/ 1, /*backup_penalties*/ 0, "backup",
    )
    .await;
}

#[tokio::test]
#[serial(codex_auth_env)]
async fn less_penalized_lower_priority_backup_is_probed() {
    exercise_capacity_probe(
        /*current_penalties*/ 2, /*backup_penalties*/ 1, "backup",
    )
    .await;
}

#[tokio::test]
#[serial(codex_auth_env)]
async fn ordinary_priority_probes_a_possible_full_week_backup() {
    exercise_capacity_probe(
        /*current_penalties*/ 0, /*backup_penalties*/ 0, "current",
    )
    .await;
}

#[tokio::test]
#[serial(codex_auth_env)]
async fn equal_penalties_retain_ordinary_priority() {
    exercise_capacity_probe(
        /*current_penalties*/ 1, /*backup_penalties*/ 1, "current",
    )
    .await;
}

#[tokio::test]
#[serial(codex_auth_env)]
async fn a_worse_penalty_does_not_trigger_a_backup_probe() {
    exercise_capacity_probe(
        /*current_penalties*/ 1, /*backup_penalties*/ 2, "current",
    )
    .await;
}

async fn exercise_capacity_probe(
    current_penalties: usize,
    backup_penalties: usize,
    expected_alias: &str,
) {
    let home = tempdir().expect("home");
    let mut current = seed_chatgpt_account(home.path(), "current");
    let mut backup = seed_chatgpt_account(home.path(), "backup");
    current.priority = DEFAULT_ACCOUNT_PRIORITY + 1;
    backup.priority = DEFAULT_ACCOUNT_PRIORITY;
    seed_registry(
        home.path(),
        vec![current.clone(), backup.clone()],
        /*default*/ 0,
    );
    RegistryStore::new(home.path())
        .compare_and_swap(
            /*expected_generation*/ 0,
            |registry| registry.auto_selection.enabled = true,
        )
        .expect("enable auto selection");
    let shared = SharedProfileAuthRouter::new_with_external_auth(
        config(home.path()),
        RouterExternalAuthState::default(),
        AuthManager::from_auth_for_testing(CodexAuth::from_api_key("upstream")),
    );
    let thread_id = codex_protocol::ThreadId::new();
    for (account, penalties) in [(&current, current_penalties), (&backup, backup_penalties)] {
        for _ in 0..penalties * 3 {
            shared
                .record_model_capacity_outcome(
                    thread_id,
                    &account.id,
                    ModelCapacityOutcome::AtCapacity,
                    Utc::now().timestamp(),
                )
                .expect("record capacity rejection");
        }
    }
    shared
        .record_rate_limits(
            current.id.clone(),
            Utc::now().timestamp(),
            vec![limits(/*used_percent*/ 10.0)],
        )
        .expect("fresh current limits");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&calls);
    let lease = shared
        .lease_for_turn_with_external_auth_and_probe_and_assignment(
            RouterExternalAuthState::default(),
            Some(&current.id),
            /*max_accounts*/ 2,
            /*usage_threshold_percent*/ 90,
            move |lease| {
                observed
                    .lock()
                    .expect("calls")
                    .push(lease.account_id().expect("profile lease").clone());
                async {
                    Some(vec![limits(/*used_percent*/ 10.0)])
                }
            },
        )
        .await
        .expect("probed selection")
        .expect("lease");
    let expected_id = if expected_alias == "backup" {
        backup.id.clone()
    } else {
        current.id
    };
    let expected_calls = if backup_penalties <= current_penalties {
        vec![backup.id]
    } else {
        Vec::new()
    };
    assert_eq!(
        (
            lease.account_id().clone(),
            calls.lock().expect("calls").clone()
        ),
        (expected_id, expected_calls)
    );
}
