use super::*;
use pretty_assertions::assert_eq;

enum Repository {
    Same,
    Other,
}

// An idle parent has no live turn marker. Resolve the saved assignment,
// then use the measured account-wide hourly change to decide whether to reuse it.
#[test_case::test_case(9.46, Repository::Same, "b"; "parent is below the threshold")]
#[test_case::test_case(9.45, Repository::Same, "a"; "parent at the threshold falls back to general selection")]
#[test_case::test_case(9.46, Repository::Other, "a"; "parent is outside the child repository")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_affinity_for_a_child_of_an_idle_parent(
    previous: f64,
    repository: Repository,
    expected: &str,
) -> Result<()> {
    use codex_protocol::protocol::SessionSource;
    use codex_protocol::protocol::SubAgentSource;

    core_test_support::skip_if_no_network!(Ok(()));
    let server = responses::start_mock_server().await;
    let home = failover_home(&server).await?;
    let accounts = RegistryStore::new(home.path()).read()?.accounts;
    let mock = responses::mount_response_sequence(
        &server,
        vec![
            model_access::answer("parent"),
            model_access::answer("child"),
        ],
    )
    .await;
    // Repository discovery reads the host's on-disk Git metadata.
    let test = failover_builder(home, &server).build(&server).await?;
    std::fs::create_dir_all(test.cwd_path().join(".git"))?;
    std::fs::write(test.cwd_path().join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let parent_repo = codex_core::usage_repository_id(test.config.cwd.as_path());
    assert!(parent_repo.is_some());
    let assignment = test.home.path().join("thread-account-assignments");
    std::fs::create_dir_all(&assignment)?;
    let parent = test.session_configured.thread_id;
    std::fs::write(assignment.join(parent.to_string()), accounts[1].id.as_str())?;
    let now = chrono::Utc::now().timestamp();
    let health = codex_account_registry::AccountHealthStore::new(test.home.path());
    health.record_weekly(&accounts[1].id, now - 3540, previous, Some(2_000_000_000))?;
    health.record_weekly(
        &accounts[1].id,
        now,
        /*used_percent*/ 10.0,
        Some(2_000_000_000),
    )?;
    test.submit_turn("Stay on my assigned account").await?;
    assert_eq!(
        health.usage(&accounts[1].id, now)?.last_hour_percent,
        Some(((10.0 - previous) * 100.0).round() / 100.0)
    );
    assert!(codex_login::active_account_turns(test.home.path())?.is_empty());
    let mut options = test.start_thread_options().await;
    let other = tempfile::tempdir()?;
    if matches!(repository, Repository::Other) {
        std::fs::create_dir(other.path().join(".git"))?;
        std::fs::write(other.path().join(".git/HEAD"), "ref: refs/heads/main\n")?;
        options.config.cwd = other.path().try_into()?;
        options.environments = Some(vec![core_test_support::test_codex::local_request(
            options.config.cwd.clone(),
        )]);
    }
    let child_repo = codex_core::usage_repository_id(options.config.cwd.as_path());
    assert!(child_repo.is_some());
    assert_eq!(
        parent_repo == child_repo,
        matches!(repository, Repository::Same)
    );
    options.session_source = Some(SessionSource::SubAgent(SubAgentSource::ThreadSpawn {
        parent_thread_id: parent,
        depth: 1,
        agent_path: None,
        agent_nickname: None,
        agent_role: None,
    }));
    let child = test.thread_manager.start_thread(options).await?.thread;
    child
        .start_or_steer_turn(TurnInputRequest::user_input(vec![UserInput::Text {
            text: "Child in the same repository".into(),
            text_elements: Vec::new(),
        }]))
        .await?;
    let done = wait_for_event(&child, |event| matches!(event, EventMsg::TurnComplete(_))).await;
    assert!(matches!(done, EventMsg::TurnComplete(event) if event.error.is_none()));
    let owners = mock
        .requests()
        .iter()
        .map(|request| request.header("authorization"))
        .collect::<Vec<_>>();
    assert_eq!(
        owners,
        ["b", expected]
            .map(|id| Some(format!("Bearer {id}-access")))
            .to_vec()
    );
    child.shutdown_and_wait().await?;
    test.codex.shutdown_and_wait().await?;
    Ok(())
}
