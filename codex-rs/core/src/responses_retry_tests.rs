use super::ResponseProgress;
use super::ResponsesStreamRequest;
use super::ResponsesStreamRetryState;
use super::handle_response_stream_error;
use super::log_retry;
use super::should_report_first_websocket_retry;
use crate::client_common::ResponseEvent;
use crate::realtime_history::RealtimeHistoryState;
use crate::session::step_context::StepContext;
use crate::session::tests::make_session_and_context;
use codex_analytics::CompactionPhase;
use codex_http_client::RetryAfter;
use codex_protocol::error::CodexErr;
use codex_protocol::error::RetryLimitReachedError;
use codex_protocol::error::UnexpectedResponseError;
use codex_protocol::protocol::TurnModerationMetadataEvent;
use http::StatusCode;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing_test::internal::MockWriter;

// Debug builds also notify on short reconnects. Exercise the release decision directly.
#[tokio::test(start_paused = true)]
async fn first_websocket_retry_notice_requires_a_long_server_delay() {
    let limit = |status| {
        CodexErr::RetryLimit(RetryLimitReachedError {
            status,
            request_id: None,
        })
    };
    let delay = Duration::from_secs(10);
    let deadline = RetryAfter::from_delay(delay).expect("valid deadline");
    let err = limit(StatusCode::TOO_MANY_REQUESTS);
    assert!(!should_report_first_websocket_retry(&err, delay));
    let err = err.with_retry_after(deadline);
    assert!(should_report_first_websocket_retry(&err, delay));
    assert!(should_report_first_websocket_retry(
        &CodexErr::ServerOverloaded.with_retry_after(deadline),
        delay
    ));
    for other in [
        limit(StatusCode::SERVICE_UNAVAILABLE),
        CodexErr::QuotaExceeded,
    ] {
        assert!(!should_report_first_websocket_retry(
            &other.with_retry_after(deadline),
            delay
        ));
    }
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(!should_report_first_websocket_retry(
        &err,
        err.retry_delay(/*retry_count*/ 1).expect("server advice")
    ));
}

#[test_case::test_case(ResponsesStreamRequest::Sampling; "sampling")]
#[test_case::test_case(ResponsesStreamRequest::LocalCompaction(CompactionPhase::PreTurn); "local compaction")]
#[tokio::test]
async fn retry_logs_context_without_provider_details(request: ResponsesStreamRequest) {
    let (_session, turn_context) = make_session_and_context().await;
    let buffer: &'static std::sync::Mutex<Vec<u8>> =
        Box::leak(Box::new(std::sync::Mutex::new(Vec::new())));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(MockWriter::new(buffer))
        .finish();
    let _subscriber_guard = tracing::subscriber::set_default(subscriber);

    let err = CodexErr::UnexpectedStatus(UnexpectedResponseError {
        status: StatusCode::BAD_GATEWAY,
        body: "private response body".into(),
        user_message: None,
        url: Some("https://provider.test/responses?api_key=private-key".into()),
        cf_ray: None,
        request_id: None,
        identity_authorization_error: None,
        identity_error_code: None,
    });
    log_retry(
        request,
        &turn_context,
        &err,
        /*retries*/ 2,
        /*max_retries*/ 5,
        Duration::from_secs(1),
    );

    let logs = String::from_utf8(
        buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )
    .expect("retry log should be valid utf-8");
    assert!(logs.contains(&format!("request={request:?}")));
    assert!(logs.contains(&format!("turn_id={}", turn_context.sub_id)));
    assert!(logs.contains("retries=2"));
    assert!(logs.contains("max_retries=5"));
    assert!(logs.contains("delay=1s"));
    assert!(logs.contains("error_kind=\"unexpected_status\""));
    assert!(logs.contains("http_status_code=502"));
    assert!(!logs.contains("private-key"));
    assert!(!logs.contains("private response body"));
}

/// Time spent reporting a retry must count toward the server's original deadline.
#[tokio::test]
#[expect(
    clippy::await_holding_invalid_type,
    reason = "test holds the event-delivery lock to delay notification while virtual time advances"
)]
async fn stream_retry_preserves_deadline_across_delayed_notification() {
    let (mut session, turn_context) = make_session_and_context().await;
    let step_context = StepContext::for_test(Arc::new(turn_context));
    session.realtime_history = Some(Mutex::new(RealtimeHistoryState::default()));
    let mut client_session = session.services.model_client.new_session();
    // The second retry emits a notification even when release builds hide the first.
    let mut retry_state = ResponsesStreamRetryState {
        retries: 1,
        ..Default::default()
    };

    tokio::time::pause();
    let advice = RetryAfter::from_delay(Duration::from_secs(10)).expect("retry deadline");
    tokio::time::advance(Duration::from_secs(4)).await;

    // Hold the event-delivery lock so reporting the error consumes part of the deadline.
    let history_guard = session.realtime_history.as_ref().unwrap().lock().await;
    let retry = handle_response_stream_error(
        &mut retry_state,
        CodexErr::InternalServerError.with_retry_after(advice),
        &mut client_session,
        &session,
        &step_context,
        ResponsesStreamRequest::Sampling,
    );
    tokio::pin!(retry);
    assert!(futures::poll!(&mut retry).is_pending());
    tokio::time::advance(Duration::from_secs(4)).await;
    drop(history_guard);

    assert!(futures::poll!(&mut retry).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(futures::poll!(&mut retry).is_pending());
    retry.await.expect("retry should be allowed");
    // Tokio rounds timer deadlines up to the next millisecond.
    let resumed_at = Instant::now();
    assert!(
        (advice.deadline()..=advice.deadline() + Duration::from_millis(1)).contains(&resumed_at),
        "retry resumed at {resumed_at:?}, expected {advice:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn capacity_streak_requires_two_consecutive_waits_over_five_minutes() {
    use crate::client::LongCapacityRejections;
    use codex_api::ResponsesOutcome;
    let streak = LongCapacityRejections::default();
    let overloaded = |seconds| ResponsesOutcome::ServerOverloaded {
        status: None,
        retry_after: Some(RetryAfter::from_delay(Duration::from_secs(seconds)).unwrap()),
        provider_request_id: None,
    };
    for other in [
        overloaded(300),
        overloaded(299),
        ResponsesOutcome::Other,
        ResponsesOutcome::ServerOverloaded {
            status: None,
            retry_after: None,
            provider_request_id: None,
        },
    ] {
        streak.observe(&overloaded(301));
        assert!(!streak.reached_threshold());
        streak.observe(&other);
        assert!(!streak.reached_threshold());
        streak.observe(&overloaded(301));
        assert!(!streak.reached_threshold());
        streak.observe(&overloaded(332));
        assert!(streak.reached_threshold());
        streak.reset();
    }
}

#[test]
fn account_switch_resets_retry_counters_without_losing_usage_lineage() {
    use crate::client::LongCapacityRejections;
    use codex_api::ResponsesOutcome;
    let mut state = ResponsesStreamRetryState {
        retries: 5,
        connection_retries: 6,
        connection_retry_delay: Duration::from_secs(60),
        ..Default::default()
    };
    state
        .request_store
        .insert(String::from("prior-usage-operation"));
    let store = Arc::clone(&state.request_store);
    let streak = store.get_or_init(LongCapacityRejections::default);
    for _ in 0..2 {
        streak.observe(&ResponsesOutcome::ServerOverloaded {
            status: None,
            retry_after: RetryAfter::from_delay(Duration::from_secs(332)),
            provider_request_id: None,
        });
    }
    assert!(state.capacity_failover_requested(&CodexErr::ServerOverloaded));
    state.reset_for_account_switch();
    assert!(Arc::ptr_eq(&store, &state.request_store));
    assert_eq!(&*store.get::<String>().unwrap(), "prior-usage-operation");
    assert!(!streak.reached_threshold());
    assert_eq!(state.retries, 0);
    assert_eq!(state.connection_retries, 0);
    assert_eq!(state.connection_retry_delay, Duration::from_secs(5));
}

#[test]
fn created_acknowledgement_allows_capacity_failover_without_relaxing_output_guard() {
    let mut progress = ResponseProgress::default();
    for event in [
        ResponseEvent::ServerModel("model".into()),
        ResponseEvent::ServerReasoningIncluded(true),
    ] {
        progress.observe(&event);
    }
    assert!(!progress.blocks_account_switch(&CodexErr::ServerOverloaded));
    assert!(!progress.blocks_account_switch(&CodexErr::InternalServerError));

    let created = ResponseEvent::Created {
        response_id: Some("acknowledged".into()),
    };
    progress.observe(&created);
    assert!(!progress.blocks_account_switch(&CodexErr::ServerOverloaded));
    // Quota and other policies must continue treating acknowledgement as progress.
    assert!(progress.blocks_account_switch(&CodexErr::InternalServerError));

    progress.observe(&ResponseEvent::OutputTextDelta("partial output".into()));
    assert!(progress.blocks_account_switch(&CodexErr::ServerOverloaded));
    // A later acknowledgement cannot erase output observed earlier in the chain.
    progress.observe(&created);
    assert!(progress.blocks_account_switch(&CodexErr::ServerOverloaded));
}

#[test_case::test_case(json!({}); "absent_answer_moderation")]
#[test_case::test_case(json!({"final_answer_moderation": null}); "null_answer_moderation")]
fn observational_moderation_metadata_allows_only_pre_output_capacity_failover(
    metadata: serde_json::Value,
) {
    let event = ResponseEvent::TurnModerationMetadata(TurnModerationMetadataEvent { metadata });
    let mut progress = ResponseProgress::default();
    progress.observe(&event);
    assert!(!progress.blocks_account_switch(&CodexErr::ServerOverloaded));
    assert!(progress.blocks_account_switch(&CodexErr::InternalServerError));

    progress.observe(&ResponseEvent::OutputTextDelta("partial output".into()));
    progress.observe(&event);
    assert!(progress.blocks_account_switch(&CodexErr::ServerOverloaded));
}

#[test_case::test_case(json!({"item_id": "answer", "moderated": true}); "moderated_answer")]
#[test_case::test_case(json!({"item_id": "answer", "moderated": false}); "unmoderated_answer")]
#[test_case::test_case(json!("unknown result shape"); "unrecognized_answer_moderation")]
fn answer_moderation_result_remains_protected_progress(result: serde_json::Value) {
    let mut progress = ResponseProgress::default();
    progress.observe(&ResponseEvent::TurnModerationMetadata(
        TurnModerationMetadataEvent {
            metadata: json!({"final_answer_moderation": result}),
        },
    ));
    progress.observe(&ResponseEvent::TurnModerationMetadata(
        TurnModerationMetadataEvent {
            metadata: json!({}),
        },
    ));
    assert!(progress.blocks_account_switch(&CodexErr::ServerOverloaded));
}
