use super::*;
use codex_login::AuthManagerLease;

impl ModelClient {
    pub(super) fn routed_responses_metadata<'a>(
        &self,
        metadata: &'a CodexResponsesMetadata,
    ) -> std::borrow::Cow<'a, CodexResponsesMetadata> {
        match &self.state.responses_route_id {
            Some(route) => {
                let mut routed = metadata.clone();
                routed.session_id = route.clone();
                routed.thread_id = route.clone();
                std::borrow::Cow::Owned(routed)
            }
            None => std::borrow::Cow::Borrowed(metadata),
        }
    }

    pub(crate) fn runtime_auth_is_owned(&self) -> bool {
        self.state.provider.runtime_auth().is_some()
    }

    /// Retain one profile owner for every request and connection in this client.
    pub(crate) fn for_auth_lease(
        &self,
        lease: Arc<AuthManagerLease>,
        model_capacity_router: Option<Arc<codex_login::SharedProfileAuthRouter>>,
    ) -> Result<Self> {
        let manager = Arc::clone(lease.auth_manager());
        if self
            .auth_manager()
            .is_some_and(|current| Arc::ptr_eq(&current, &manager))
            && (self._auth_lease.is_some()
                || (lease.account_id().is_none()
                    && self
                        .state
                        .cached_profile_client
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .is_none()))
        {
            // An unchanged legacy/runtime-owned login is not a profile transition.
            // Once a different profile has been cached, returning here must rotate.
            return Ok(Self {
                _auth_lease: Some(lease),
                model_capacity_router,
                ..self.clone()
            });
        }
        if self.state.provider.runtime_auth().is_some() {
            return Err(std::io::Error::other(
                "account profile conflicts with runtime-owned authentication",
            )
            .into());
        }
        let mut cached = self
            .state
            .cached_profile_client
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(client) = cached.as_ref()
            && client
                .auth_manager()
                .is_some_and(|current| Arc::ptr_eq(&current, &manager))
        {
            return Ok(Self {
                state: Arc::clone(&client.state),
                _auth_lease: Some(lease),
                model_capacity_router,
                ..self.clone()
            });
        }
        let model_provider = codex_model_provider::create_model_provider(
            self.state.provider.info().clone(),
            Some(manager),
        );
        let mut client = Self::new(
            model_provider,
            self.agent_identity_policy,
            self.state.thread_id,
            self.state.context_ids.clone(),
            self.state.session_source.clone(),
            self.state.originator.clone(),
            self.state.model_verbosity,
            self.state.content_item_kinds_enabled,
            self.state.reasoning_effort_override_enabled,
            self.state.enable_request_compression,
            self.state.include_timing_metrics,
            self.state.beta_features_header.clone(),
            self.state.concurrent_reasoning_summaries_enabled,
            self.state.output_token_replay_enabled,
            self.state.attestation_provider.clone(),
            self.http_client_factory.clone(),
            self.state.workspace_routing.clone(),
            self.request_contributors.clone(),
        );
        if let Some(state) = Arc::get_mut(&mut client.state) {
            // This identity belongs to the selected account's transport lifetime, not
            // the local chat. Returning to a former account must also start fresh.
            state.responses_route_id = Some(uuid::Uuid::now_v7().to_string());
            state.disable_websockets = Arc::clone(&self.state.disable_websockets);
            state.agent_identity_session_fallback =
                self.state.agent_identity_session_fallback.clone();
            *state
                .last_inference_tools
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = self
                .state
                .last_inference_tools
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
        }
        // Replace the authentication-bound transport state while preserving every
        // session policy, including budget and required access-program constraints.
        let client = Self {
            state: client.state,
            _auth_lease: None,
            model_capacity_router: None,
            ..self.clone()
        };
        // The bounded connection cache must not hold a profile-use lease between turns.
        *cached = Some(client.clone());
        Ok(Self {
            _auth_lease: Some(lease),
            model_capacity_router,
            ..client
        })
    }
}

impl ModelClientSession {
    pub(crate) fn auth_manager_matches(&self, manager: &Arc<AuthManager>) -> bool {
        self.client
            .auth_manager()
            .is_some_and(|current| Arc::ptr_eq(&current, manager))
    }
}
