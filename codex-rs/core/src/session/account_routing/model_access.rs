//! Account-specific provider access errors are separate from quota and overload.
use super::Session;
use super::TurnContext;
use super::managed_chatgpt_profile_id;
use codex_account_registry::AccountId;
use codex_login::AuthManagerLease;
use codex_login::SharedProfileAuthRouter;
use codex_protocol::error::CodexErr;
use codex_protocol::error::CodexErrorDetails;
use codex_protocol::error::CodexErrorSubreason;

/// A missing deployment or misspelled model alone says nothing about account access.
pub(crate) fn is_model_access_rejection(error: &CodexErr, model: &str) -> bool {
    let names_requested_model = |message: &str| {
        message
            .trim()
            .strip_prefix("The '")
            .and_then(|message| {
                message.strip_suffix(
                    "' model is not supported when using Codex with a ChatGPT account.",
                )
            })
            .map(|name| name == model)
    };
    match error.details() {
        CodexErrorDetails::ModelNotFound {
            message,
            status: None | Some(http::StatusCode::BAD_REQUEST),
        } => names_requested_model(message)
            .unwrap_or(error.subreason() == Some(CodexErrorSubreason::ModelNotInAccessibleCatalog)),
        // Older HTTP 400 responses used a top-level detail instead of a typed error.
        CodexErrorDetails::InvalidRequest(body) => serde_json::from_str::<serde_json::Value>(body)
            .is_ok_and(|value| {
                value.get("error").is_none()
                    && value
                        .get("detail")
                        .and_then(serde_json::Value::as_str)
                        .and_then(names_requested_model)
                        == Some(true)
            }),
        _ => false,
    }
}

impl Session {
    pub(in crate::session) fn record_model_access_rejection(
        &self,
        turn: &TurnContext,
        sending_account: Option<&AccountId>,
        model: &str,
        error: &CodexErr,
    ) -> bool {
        if !is_model_access_rejection(error, model)
            || turn.session_source.is_internal()
            || crate::guardian::is_basic_session_source(&turn.session_source)
        {
            return false;
        }
        let Some(lease) = turn
            .extension_data
            .get::<AuthManagerLease>()
            .filter(|lease| lease.automatically_selected())
        else {
            return false;
        };
        let Some(account_id) =
            managed_chatgpt_profile_id(&lease).filter(|id| Some(*id) == sending_account)
        else {
            return false;
        };
        let Some(router) = self
            .services
            .thread_extension_data
            .get::<SharedProfileAuthRouter>()
        else {
            return false;
        };
        // This turn's exclusion set remains authoritative even if persistence fails.
        let expiry = router
            .record_model_access_rejection(account_id, model, chrono::Utc::now().timestamp())
            .ok();
        tracing::info!(
            event.name = "codex.model_access_rejection",
            local_account_id = account_id.as_str(),
            thread_id = %self.thread_id,
            turn_id = turn.sub_id.as_str(),
            model,
            penalty_expires_at = expiry,
            routing_observation_recorded = expiry.is_some(),
            "Managed ChatGPT profile cannot use the requested model"
        );
        true
    }
}
