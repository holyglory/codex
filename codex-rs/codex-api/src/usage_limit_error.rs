//! Converts account usage rejections from HTTP and Responses streams.

use chrono::DateTime;
use chrono::Utc;
use codex_protocol::auth::PlanType;
use codex_protocol::error::UsageLimitReachedError;
use codex_protocol::protocol::RateLimitReachedType;
use http::HeaderMap;
use serde::Deserialize;
use serde_json::Value;

use crate::rate_limits::parse_promo_message;
use crate::rate_limits::parse_rate_limit_for_limit;
use crate::rate_limits::parse_rate_limit_reached_type;
use crate::responses_headers::json_headers_to_http_headers;

pub(crate) const ACTIVE_LIMIT_HEADER: &str = "x-codex-active-limit";
const USAGE_LIMIT_REACHED: &str = "usage_limit_reached";
const ADD_CREDITS_PROMO: &str = "Add credits to continue";

#[derive(Deserialize)]
struct UsageLimitMetadata {
    plan_type: Option<PlanType>,
    resets_at: Option<i64>,
    limit_window_minutes: Option<Value>,
}

pub(crate) fn parse_usage_limit_reached(
    error: &Value,
    transport_headers: Option<&HeaderMap>,
) -> Option<UsageLimitReachedError> {
    let error_type = error.get("type").filter(|value| !value.is_null());
    let code = error.get("code").filter(|value| !value.is_null());
    let labels = [error_type, code];
    let has_usage_limit_label = labels
        .iter()
        .any(|label| label.and_then(Value::as_str) == Some(USAGE_LIMIT_REACHED));
    let legacy_add_credits_limit = matches!(
        error.get("message").and_then(Value::as_str).map(str::trim),
        Some(
            "You've hit your usage limit. Add credits to continue, or try again later."
                | "You’ve hit your usage limit. Add credits to continue, or try again later."
        )
    );
    if !has_usage_limit_label && !legacy_add_credits_limit {
        return None;
    }
    if !labels.into_iter().flatten().all(|label| {
        matches!(
            label.as_str(),
            Some(
                "" | "error"
                    | "rate_limit_error"
                    | "rate_limit_exceeded"
                    | "rate_limit_reached"
                    | USAGE_LIMIT_REACHED
            )
        )
    }) {
        // A specific conflicting code or type can identify a policy, billing, or capacity failure.
        return None;
    }

    let metadata = UsageLimitMetadata::deserialize(error).ok()?;
    let mut headers = transport_headers.cloned();
    if let Some(error_headers) = error.get("headers").and_then(Value::as_object) {
        headers
            .get_or_insert_default()
            .extend(json_headers_to_http_headers(error_headers));
    }
    let reached_types = [
        headers.as_ref().and_then(parse_rate_limit_reached_type),
        transport_headers.and_then(parse_rate_limit_reached_type),
        error
            .get("rate_limit_reached_type")
            .and_then(Value::as_str)
            .and_then(|value| value.parse().ok()),
    ];
    let rate_limit_reached_type = reached_types
        .into_iter()
        .flatten()
        .find(|kind| *kind != RateLimitReachedType::RateLimitReached)
        .or_else(|| reached_types.into_iter().flatten().next());
    let rate_limits = headers.as_ref().and_then(|headers| {
        let limit_id = headers
            .get(ACTIVE_LIMIT_HEADER)
            .and_then(|value| value.to_str().ok());
        parse_rate_limit_for_limit(headers, limit_id).map(|mut snapshot| {
            snapshot.rate_limit_reached_type = rate_limit_reached_type;
            Box::new(snapshot)
        })
    });
    Some(UsageLimitReachedError {
        plan_type: metadata.plan_type,
        resets_at: metadata
            .resets_at
            .and_then(|seconds| DateTime::<Utc>::from_timestamp(seconds, 0)),
        limit_window_minutes: metadata
            .limit_window_minutes
            .as_ref()
            .and_then(Value::as_u64)
            .and_then(|minutes| u16::try_from(minutes).ok()),
        rate_limits,
        promo_message: headers
            .as_ref()
            .and_then(parse_promo_message)
            .or_else(|| legacy_add_credits_limit.then(|| ADD_CREDITS_PROMO.to_owned())),
        rate_limit_reached_type,
    })
}
