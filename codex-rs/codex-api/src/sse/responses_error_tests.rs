//! Regression coverage for retry advice carried by failed Responses events.

use super::ResponsesEventError;
use super::ResponsesStreamEvent;
use super::process_responses_event_with_headers;
use super::spawn_response_stream;
use crate::api_bridge::map_api_error;
use crate::common::ResponseEvent;
use crate::responses_outcome::ResponsesOutcome;
use bytes::Bytes;
use codex_client::StreamResponse;
use codex_http_client::RetryAfter;
use codex_protocol::auth::KnownPlan;
use codex_protocol::auth::PlanType;
use codex_protocol::error::AudioInputErrorKind;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::SpendLimitScope;
use codex_protocol::protocol::CodexErrorInfo;
use codex_protocol::protocol::RateLimitReachedType;
use futures::StreamExt;
use futures::stream;
use http::HeaderMap;
use http::StatusCode;
use pretty_assertions::assert_eq;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

fn process_responses_event(
    event: ResponsesStreamEvent,
) -> Result<Option<ResponseEvent>, ResponsesEventError> {
    process_responses_event_with_headers(
        event, /*stream_headers*/ None, /*probe*/ None, /*buffering*/ None,
    )
}

#[test]
fn managed_usage_limit_recognizes_exact_add_credits_message_at_provider_boundary() {
    let standard_message =
        "You’ve hit your usage limit. Add credits to continue, or try again later.";
    let legacy_message =
        "You've hit your usage limit. Add credits to continue, or try again later.";
    for (provider_error, expected) in [
        (
            json!({
                "type": "usage_limit_reached",
                "headers": {"x-codex-promo-message": "Add credits to continue"}
            }),
            Some(standard_message),
        ),
        (json!({"message": legacy_message}), Some(standard_message)),
        (
            json!({"code": "rate_limit_exceeded", "message": standard_message}),
            Some(standard_message),
        ),
        (
            json!({"code": "content_policy_violation", "message": legacy_message}),
            None,
        ),
        (
            json!({"type": "organization_spend_limit_exceeded", "message": legacy_message}),
            None,
        ),
        (
            json!({"code": "model_not_found", "message": legacy_message}),
            None,
        ),
        (
            json!({"message": format!("{legacy_message} Request denied.")}),
            None,
        ),
    ] {
        let http_error = |status| {
            map_api_error(crate::error::ApiError::Transport(
                crate::TransportError::Http {
                    status,
                    url: None,
                    headers: None,
                    body: Some(json!({"error": provider_error}).to_string()),
                    retry_after: None,
                },
            ))
        };
        let event = serde_json::from_value(json!({
            "type": "response.failed",
            "response": {"error": provider_error},
        }))
        .unwrap();
        let streamed = map_api_error(process_responses_event(event).unwrap_err().into_api_error());
        for error in [http_error(StatusCode::TOO_MANY_REQUESTS), streamed] {
            let actual = match error.details() {
                CodexErrorDetails::UsageLimitReached(limit) => Some(limit.to_string()),
                _ => None,
            };
            assert_eq!(actual.as_deref(), expected, "{provider_error}");
        }
        assert!(!matches!(
            http_error(StatusCode::FORBIDDEN).details(),
            CodexErrorDetails::UsageLimitReached(_)
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn managed_usage_limit_terminates_stream_with_provider_metadata() {
    let error = json!({
        "type": "rate_limit_error",
        "code": "usage_limit_reached",
        "plan_type": "pro",
        "resets_at": 2000000000,
        "limit_window_minutes": 300,
        "headers": {"x-codex-primary-used-percent": "100", "retry-after": "300"}
    });
    for failure in [
        json!({"type": "error", "error": error}),
        json!({"type": "response.failed", "response": {"error": error}}),
    ] {
        let bytes = stream::iter([Ok(Bytes::from(format!("data: {failure}\n\n")))])
            .chain(stream::pending());
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-codex-rate-limit-reached-type", "rate_limit_reached"),
            ("x-codex-primary-window-minutes", "300"),
            ("x-codex-primary-reset-at", "2000000000"),
        ] {
            headers.insert(name, http::HeaderValue::from_static(value));
        }
        let mut stream = spawn_response_stream(
            StreamResponse {
                status: StatusCode::OK,
                headers,
                bytes: Box::pin(bytes),
            },
            Duration::from_secs(60),
            /*telemetry*/ None,
            /*turn_state*/ None,
            /*outcome_observer*/ None,
        );
        let error = loop {
            match stream.next().await {
                Some(Ok(ResponseEvent::RateLimits(_))) => {}
                Some(Err(error)) => break map_api_error(error),
                event => panic!("expected a terminal usage-limit error, got {event:?}"),
            }
        };
        let CodexErrorDetails::UsageLimitReached(limit) = error.details() else {
            panic!("expected a structured usage-limit error, got {error:?}");
        };
        let primary = limit
            .rate_limits
            .as_ref()
            .and_then(|snapshot| snapshot.primary.as_ref())
            .expect("primary header window");
        assert_eq!(
            (
                limit.plan_type.as_ref(),
                limit.resets_at.as_ref().map(chrono::DateTime::timestamp),
                limit.limit_window_minutes,
                limit.rate_limit_reached_type,
                primary.used_percent,
                primary.window_minutes,
                primary.resets_at,
            ),
            (
                Some(&PlanType::Known(KnownPlan::Pro)),
                Some(2_000_000_000),
                Some(300),
                Some(RateLimitReachedType::RateLimitReached),
                100.0,
                Some(300),
                Some(2_000_000_000),
            )
        );
        assert_eq!(
            error.to_codex_protocol_error(),
            CodexErrorInfo::UsageLimitExceeded
        );
        assert_eq!(error.retry_delay(/*retry_count*/ 1), None);
        assert!(stream.next().await.is_none());
    }
}

#[test]
fn invalid_value_must_identify_the_injected_audio_on_this_request() {
    let input = serde_json::from_value::<Vec<codex_protocol::models::ResponseItem>>(json!([
        {"type":"message","role":"user","content":[{"type":"input_audio","file_id":"recording"}]},
        {"type":"message","role":"user","content":[{"type":"input_audio","audio_url":"data:audio/wav;base64,QQ=="}]}
    ])).unwrap();
    let message =
        "Invalid value: 'input_audio'. Supported values are: 'input_text' and 'input_image'.";
    for (param, expected) in [
        (json!("input[1].content[0].type"), true),
        (json!("response.input[1].content[0].audio_url"), true),
        (json!("input.1.content.0"), true),
        (json!(["input", 1, "content", 0, "type"]), true),
        (json!("input[0].content[0].type"), false),
        (json!("input[10].content[0].type"), false),
        (json!("input[1].content[1].type"), false),
        (json!("input[1].content[0].type.extra"), false),
        (json!("text.verbosity"), false),
        (json!(null), false),
    ] {
        let error = json!({"code":"invalid_value","param":param,"message":message});
        for event in [
            json!({"type":"error","error":error}),
            json!({"type":"response.failed","response":{"error":error}}),
        ] {
            let probe = crate::AudioProbe::from_input(&input, &input[..1]);
            let result = process_responses_event_with_headers(
                serde_json::from_value(event).unwrap(),
                /*stream_headers*/ None,
                Some(&probe),
                /*buffering*/ None,
            );
            let terminal = matches!(
                result,
                Err(ResponsesEventError::Api(
                    crate::ApiError::InvalidRequest { .. }
                ))
            );
            assert_eq!(
                (probe.rejected(), terminal),
                (expected, expected),
                "{param}"
            );
        }
    }

    // A delta can contain only the probe even when the previous input includes a recording.
    let unsupported = "Audio input is not supported by this model.";
    for param in [json!("input"), json!("response.input"), json!(["input"])] {
        for (history, reason, expected) in [
            (&input[..0], unsupported, true),
            (&input[..1], unsupported, false),
            (
                &input[..0],
                "Audio output is not supported by this model.",
                false,
            ),
            (
                &input[..0],
                "Invalid value: 'input_image'. Supported values: 'input_audio'.",
                false,
            ),
        ] {
            let error = json!({"code":"invalid_value","param":param,"message":reason});
            let probe = crate::AudioProbe::from_input(&input[1..], history);
            assert_eq!(probe.rejection(&error).is_some(), expected, "{error}");
        }
    }
    for (history, error, expected) in [
        (
            &input[..1],
            json!({"code":"invalid_value","message":message}),
            false,
        ),
        (
            &input[..1],
            json!({"code":"invalid_value","param":"input[0].content[0].type"}),
            true,
        ),
        (
            &input[..0],
            json!({"code":"invalid_value","message":message}),
            true,
        ),
        (
            &input[..0],
            json!({"code":"invalid_value","param":null,"message":"This model does not support audio input."}),
            true,
        ),
        (
            &input[..0],
            json!({"code":"invalid_value","message":"Invalid value: 'input_image'. Supported values: 'input_audio'."}),
            false,
        ),
        (
            &input[..0],
            json!({"code":"invalid_value","message":"Invalid value: 'input_audio_format'."}),
            false,
        ),
        (
            &input[..0],
            json!({"code":"invalid_value","message":"Invalid value: 'audio' for output_format."}),
            false,
        ),
        (
            &input[..0],
            json!({"code":"invalid_audio","message":message}),
            false,
        ),
    ] {
        let probe = crate::AudioProbe::from_input(&input[1..], history);
        assert_eq!(probe.rejection(&error).is_some(), expected, "{error}");
    }
}

#[test]
fn audio_validation_codes_map_to_non_retryable_audio_input_errors_on_all_transports() {
    use AudioInputErrorKind::*;
    let combined = "The combined audio input is too large.";
    for (code, message, expected) in [
        ("audio_too_large", combined, CombinedTooLarge),
        (
            "audio_too_large",
            "The audio input is too long.",
            RecordingTooLong,
        ),
        (
            "audio_too_large",
            "The audio input is too large.",
            Recording,
        ),
        (
            "audio_too_large",
            "Audio duration 1260.01 exceeds maximum duration of 1200.0.",
            RecordingTooLong,
        ),
        (
            "audio_too_large",
            "Audio must be less than 100.0 MB in size.",
            Recording,
        ),
        (
            "audio_too_large",
            "Audio duration unknown exceeds maximum duration of 1200.0.",
            UnknownSizeLimit,
        ),
        (
            "audio_too_large",
            "The combined audio input is too large. Retry later.",
            UnknownSizeLimit,
        ),
        ("audio_too_large", "Invalid recording.", UnknownSizeLimit),
        ("invalid_audio", combined, Recording),
        ("audio_too_short", "Invalid recording.", Recording),
        ("invalid_audio", "Invalid recording.", Recording),
        ("invalid_audio_data", "Invalid recording.", Recording),
        ("invalid_audio_format", "Invalid recording.", Recording),
        ("missing_audio_sample_rate", "Invalid recording.", Recording),
    ] {
        let detail = json!({"code": code, "message": message, "param": "input"});
        let http_error = map_api_error(crate::error::ApiError::Transport(
            crate::TransportError::Http {
                status: StatusCode::BAD_REQUEST,
                url: None,
                headers: None,
                body: Some(json!({"error": detail}).to_string()),
                retry_after: None,
            },
        ));
        let mut errors = vec![http_error];
        for failure in [
            json!({"type": "error", "error": detail}),
            json!({"type": "response.failed", "response": {"error": detail}}),
        ] {
            let event = serde_json::from_value(failure).unwrap();
            errors.push(map_api_error(
                process_responses_event(event).unwrap_err().into_api_error(),
            ));
        }
        for error in errors {
            assert_eq!(error.retry_delay(/*retry_count*/ 1), None);
            assert!(
                matches!(
                    error.details(),
                    codex_protocol::error::CodexErrorDetails::InvalidAudioInput { kind, .. } if *kind == expected
                ),
                "{code} / {message}: {error:?}"
            );
            assert_eq!(error.to_string(), message);
        }
    }
}

/// Only the explicit policy capacity code changes overload attribution.
#[tokio::test(start_paused = true)]
async fn policy_capacity_classification_preserves_overload_retry_behavior() {
    for (code, error_type, expected) in [
        (
            "policy_capacity_unavailable",
            None,
            CodexErrorInfo::PolicyCapacityUnavailable,
        ),
        (
            "server_is_overloaded",
            Some("policy_error"),
            CodexErrorInfo::ServerOverloaded,
        ),
        (
            "server_is_overloaded",
            None,
            CodexErrorInfo::ServerOverloaded,
        ),
    ] {
        for retry_after in [Some("3"), None] {
            let event = serde_json::from_value(json!({
                "type": "response.failed",
                "response": {"error": {
                    "type": error_type,
                    "code": code,
                    "headers": {"Retry-After": retry_after},
                }},
            }))
            .unwrap();
            let error = map_api_error(process_responses_event(event).unwrap_err().into_api_error());
            assert_eq!(
                (
                    error.to_codex_protocol_error(),
                    error.retry_delay(/*retry_count*/ 1),
                    error.to_string()
                ),
                (
                    expected.clone(),
                    retry_after.map(|_| Duration::from_secs(3)),
                    if expected == CodexErrorInfo::PolicyCapacityUnavailable {
                        "Policy-restricted capacity is unavailable. Please try again later."
                    } else {
                        "Selected model is at capacity. Please try a different model."
                    }
                    .to_string()
                )
            );
        }
    }
}

/// Terminal provider failures ignore retry headers and stop before a later completed event.
#[tokio::test(start_paused = true)]
async fn terminal_failure_with_retry_header_ends_stream_immediately() {
    for (code, expected) in [
        ("flex_unavailable", CodexErrorInfo::FlexUnavailable),
        ("budget_reached", CodexErrorInfo::SessionBudgetExceeded),
        (
            "api_key_spend_limit_exceeded",
            CodexErrorInfo::ApiKeySpendLimitExceeded,
        ),
        (
            "project_spend_limit_exceeded",
            CodexErrorInfo::ProjectSpendLimitExceeded,
        ),
        (
            "organization_spend_limit_exceeded",
            CodexErrorInfo::OrganizationSpendLimitExceeded,
        ),
        ("inference_hook_denied", CodexErrorInfo::InferenceHookDenied),
        (
            "context_length_exceeded",
            CodexErrorInfo::ContextWindowExceeded,
        ),
        ("invalid_access_program", CodexErrorInfo::Other),
        ("unsupported_access_program", CodexErrorInfo::Other),
        ("content_policy_violation", CodexErrorInfo::InvalidPrompt),
        (
            "access_program_not_enabled",
            CodexErrorInfo::HttpConnectionFailed {
                http_status_code: None,
            },
        ),
    ] {
        let error = json!({
            "code": code,
            "plan_type": 42,
            "headers": {"retry-after": "300"}
        });
        for failure in [
            json!({"type": "error", "error": error}),
            json!({"type": "response.failed", "response": {"error": error}}),
        ] {
            let completed = json!({"type": "response.completed", "response": {"id": "later"}});
            let bytes = stream::iter([Ok(Bytes::from(format!(
                "data: {failure}\n\ndata: {completed}\n\n"
            )))])
            .chain(stream::pending());
            let (outcome_tx, mut outcomes) = tokio::sync::mpsc::unbounded_channel();
            let mut stream = spawn_response_stream(
                StreamResponse {
                    status: StatusCode::OK,
                    headers: HeaderMap::new(),
                    bytes: Box::pin(bytes),
                },
                Duration::from_secs(60),
                /*telemetry*/ None,
                /*turn_state*/ None,
                Some(Arc::new(move |outcome: ResponsesOutcome| {
                    outcome_tx.send(outcome).expect("observe terminal outcome");
                })),
            );
            let error = loop {
                match stream.next().await {
                    Some(Ok(ResponseEvent::RateLimits(_))) => {}
                    Some(Err(error)) => break map_api_error(error),
                    event => panic!("expected a terminal error for {code}, got {event:?}"),
                }
            };
            assert_eq!(
                (
                    error.to_codex_protocol_error(),
                    error.retry_delay(/*retry_count*/ 1)
                ),
                (expected.clone(), None)
            );
            assert!(stream.next().await.is_none());
            assert!(matches!(outcomes.try_recv(), Ok(ResponsesOutcome::Other)));
            assert!(outcomes.try_recv().is_err());
        }
    }
}

#[test]
fn statusless_model_errors_have_no_http_status() {
    let error = json!({"code": "model_not_found"});
    for event in [
        json!({"type": "error", "error": error}),
        json!({"type": "response.failed", "response": {"error": error}}),
    ] {
        let event = serde_json::from_value(event).unwrap();
        let error = map_api_error(process_responses_event(event).unwrap_err().into_api_error());
        assert_eq!(
            (
                error.to_codex_protocol_error(),
                error.http_status_code_value()
            ),
            (CodexErrorInfo::ModelNotFound, None)
        );
    }
}

/// Error headers beat rate-limit message advice; invalid ones fall back.
#[tokio::test(start_paused = true)]
async fn rate_limit_plaintext_loses_to_valid_error_header() {
    for code in ["rate_limit_exceeded", "slow_down"] {
        for (error_header, expected_seconds) in [
            (Some("2"), 2),
            (Some("0"), 0),
            (Some("Wed, 21 Oct 2015 07:28:00 GMT"), 0),
            (Some("bad"), 35),
            (None, 35),
        ] {
            let event = serde_json::from_value(json!({
                "type": "response.failed",
                "response": {
                    "error": {
                        "code": code,
                        "message": "Try again in 35 seconds.",
                        "headers": {"Retry-After": error_header}
                    }
                }
            }))
            .unwrap();
            let error = map_api_error(process_responses_event(event).unwrap_err().into_api_error());
            assert_eq!(
                error.retry_after(),
                RetryAfter::from_delay(Duration::from_secs(expected_seconds))
            );
        }
    }
}

/// Retry advice uses the same HTTP value validation as other event headers.
#[tokio::test(start_paused = true)]
async fn streamed_retry_after_uses_http_header_validation() {
    for (error_headers, expected_seconds) in [
        (json!({"retry-after": "\n5\n"}), 12),
        (json!({"retry-after": "\t5\t"}), 5),
        (json!({"Retry-After": "5", "retry-after": "30"}), 30),
    ] {
        let event = serde_json::from_value(json!({
            "type": "response.failed",
            "response": {"error": {"code": "rate_limit_exceeded", "message": "Try again in 12 seconds.", "headers": error_headers}}
        }))
        .unwrap();
        let error = map_api_error(process_responses_event(event).unwrap_err().into_api_error());
        assert_eq!(
            error.retry_after(),
            RetryAfter::from_delay(Duration::from_secs(expected_seconds))
        );
    }
}

/// Event headers retain their deadlines for overload and generic failures.
#[tokio::test(start_paused = true)]
async fn retry_header_survives_other_failed_responses() {
    for (code, expected_code) in [
        ("server_is_overloaded", CodexErrorInfo::ServerOverloaded),
        ("safety_violation", CodexErrorInfo::Other),
        ("unknown_failure", CodexErrorInfo::Other),
    ] {
        let event = serde_json::from_value(json!({
            "type": "response.failed",
            "response": {"error": {"code": code, "headers": {"retry-after": "7"}}},
        }))
        .unwrap();
        let error = map_api_error(process_responses_event(event).unwrap_err().into_api_error());
        assert_eq!(
            (
                error.to_codex_protocol_error(),
                error.retry_after(),
                error.retry_delay(/*retry_count*/ 1),
            ),
            (
                expected_code,
                RetryAfter::from_delay(Duration::from_secs(7)),
                Some(Duration::from_secs(7)),
            )
        );
    }
}

/// An event header cannot make a quota or policy failure retryable.
#[tokio::test(start_paused = true)]
async fn retry_header_does_not_override_terminal_errors() {
    for code in ["insufficient_quota", "cyber_policy", "bio_policy"] {
        let event = serde_json::from_value(json!({
            "type": "response.failed",
            "response": {"error": {"code": code, "headers": {"retry-after": "1"}}}
        }))
        .unwrap();
        let error = map_api_error(process_responses_event(event).unwrap_err().into_api_error());
        assert_eq!(error.retry_delay(/*retry_count*/ 1), None, "{code}");
    }
}

/// Exercise the SSE delivery path while the provider leaves its connection open.
async fn keep_open_error(event: serde_json::Value) -> crate::ApiError {
    let bytes =
        stream::iter([Ok(Bytes::from(format!("data: {event}\n\n")))]).chain(stream::pending());
    let mut response = spawn_response_stream(
        StreamResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            bytes: Box::pin(bytes),
        },
        Duration::from_secs(60),
        /*telemetry*/ None,
        /*turn_state*/ None,
        /*outcome_observer*/ None,
    );
    let started = tokio::time::Instant::now();
    let error = loop {
        match response.next().await {
            Some(Ok(ResponseEvent::RateLimits(_))) => {}
            Some(Err(error)) => break error,
            other => panic!("expected an error, got {other:?}"),
        }
    };
    assert_eq!(started.elapsed(), Duration::ZERO, "{event}");
    assert!(response.next().await.is_none());
    error
}

fn error_forms(detail: serde_json::Value) -> [serde_json::Value; 2] {
    [
        json!({"type": "error", "error": detail}),
        json!({"type": "response.failed", "response": {"error": detail}}),
    ]
}

#[tokio::test(start_paused = true)]
async fn terminal_codes_exit_keep_open_sse_in_both_event_forms() {
    use crate::ApiError;
    for code in [
        "audio_too_large",
        "audio_too_short",
        "invalid_audio",
        "invalid_audio_data",
        "invalid_audio_format",
        "missing_audio_sample_rate",
        "model_not_found",
        "insufficient_quota",
        "credit_balance_exhausted",
        "api_key_spend_limit_exceeded",
        "organization_spend_limit_exceeded",
        "project_spend_limit_exceeded",
        "usage_not_included",
        "invalid_prompt",
        "misalignment_policy_violation",
    ] {
        for event in error_forms(
            json!({"code": code, "message": "Rejected.", "headers": {"Retry-After": "7"}}),
        ) {
            let error = keep_open_error(event).await;
            match (code, &error) {
                (
                    "audio_too_large",
                    ApiError::InvalidAudioInput {
                        kind: AudioInputErrorKind::UnknownSizeLimit,
                        ..
                    },
                )
                | (
                    "audio_too_short"
                    | "invalid_audio"
                    | "invalid_audio_data"
                    | "invalid_audio_format"
                    | "missing_audio_sample_rate",
                    ApiError::InvalidAudioInput {
                        kind: AudioInputErrorKind::Recording,
                        ..
                    },
                )
                | ("model_not_found", ApiError::ModelNotFound { status: None, .. })
                | ("insufficient_quota" | "credit_balance_exhausted", ApiError::QuotaExceeded)
                | (
                    "api_key_spend_limit_exceeded",
                    ApiError::SpendLimitExceeded(SpendLimitScope::ApiKey),
                )
                | (
                    "project_spend_limit_exceeded",
                    ApiError::SpendLimitExceeded(SpendLimitScope::Project),
                )
                | (
                    "organization_spend_limit_exceeded",
                    ApiError::SpendLimitExceeded(SpendLimitScope::Organization),
                )
                | ("usage_not_included", ApiError::UsageNotIncluded)
                | ("invalid_prompt", ApiError::InvalidPrompt { .. })
                | ("misalignment_policy_violation", ApiError::MisalignmentPolicyViolation { .. }) =>
                    {}
                _ => panic!("wrong error for {code}: {error:?}"),
            }
            let error = map_api_error(error);
            assert_eq!(error.retry_delay(/*retry_count*/ 1), None, "{code}");
            assert!(!error.requires_http_fallback(), "{code}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn overload_advice_survives_keep_open_sse_in_both_event_forms() {
    for (code, expected) in [
        ("server_is_overloaded", CodexErrorInfo::ServerOverloaded),
        (
            "policy_capacity_unavailable",
            CodexErrorInfo::PolicyCapacityUnavailable,
        ),
    ] {
        for (header, delay) in [
            (Some("7"), Some(Duration::from_secs(7))),
            (Some("bad"), None),
            (None, None),
        ] {
            let mut detail = json!({"code": code});
            if let Some(value) = header {
                detail["headers"] = json!({"Retry-After": value});
            }
            for event in error_forms(detail) {
                let error = map_api_error(keep_open_error(event).await);
                assert_eq!(error.to_codex_protocol_error(), expected);
                assert_eq!(error.retry_delay(/*retry_count*/ 1), delay, "{code}");
            }
        }
        let event = json!({"type": "error", "headers": {"Retry-After": "9"}, "error": {"code": code, "headers": {"Retry-After": "3"}}});
        assert_eq!(
            map_api_error(keep_open_error(event).await).retry_delay(/*retry_count*/ 1),
            Some(Duration::from_secs(3))
        );
        let event =
            json!({"type": "error", "headers": {"Retry-After": "9"}, "error": {"code": code}});
        assert_eq!(
            map_api_error(keep_open_error(event).await).retry_delay(/*retry_count*/ 1),
            Some(Duration::from_secs(9))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn retryable_failed_response_preserves_advice_before_sse_eof() {
    let event = json!({"type": "response.failed", "response": {"error": {"code": "rate_limit_exceeded", "message": "Try again in 35 seconds.", "headers": {"Retry-After": "2"}}}});
    let error = map_api_error(keep_open_error(event).await);
    assert_eq!(
        error.retry_delay(/*retry_count*/ 1),
        Some(Duration::from_secs(2))
    );
}
