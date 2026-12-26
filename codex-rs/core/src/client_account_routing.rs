use super::*;
use codex_account_registry::AccountId;
use codex_login::AuthManagerLease;
use sha1::Digest;
use sha1::Sha1;

// Deserialize only routing fields from the actual encoded request. Prompt,
// output, tool payloads and credentials are neither retained nor logged here.
#[derive(serde::Deserialize)]
struct EncodedResponseRoute {
    generate: Option<bool>,
    prompt_cache_key: Option<String>,
    previous_response_id: Option<String>,
    client_metadata: Option<EncodedRouteMetadata>,
}

#[derive(Default, serde::Deserialize)]
struct EncodedRouteMetadata {
    session_id: Option<String>,
    thread_id: Option<String>,
    #[serde(rename = "x-codex-turn-state")]
    sticky_route: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ResponseRouteObservation {
    pub(super) generation: bool,
    pub(super) session: Option<String>,
    pub(super) thread: Option<String>,
    pub(super) cache: Option<String>,
    pub(super) sticky: Option<String>,
    pub(super) previous_response: Option<String>,
}

pub(super) struct ResponseRouteHeaders<'a> {
    pub(super) session: Option<&'a str>,
    pub(super) thread: Option<&'a str>,
    pub(super) sticky: Option<&'a str>,
}

fn route_fingerprint(value: Option<&str>) -> Option<String> {
    // Comparison fingerprints only, not authentication or integrity checks.
    value.map(|value| format!("{:x}", Sha1::digest(value.as_bytes())))
}

pub(super) fn observe_encoded_route(wire: &[u8]) -> serde_json::Result<ResponseRouteObservation> {
    let request: EncodedResponseRoute = serde_json::from_slice(wire)?;
    let metadata = request.client_metadata.unwrap_or_default();
    Ok(ResponseRouteObservation {
        generation: request.generate != Some(false),
        session: route_fingerprint(metadata.session_id.as_deref()),
        thread: route_fingerprint(metadata.thread_id.as_deref()),
        cache: route_fingerprint(request.prompt_cache_key.as_deref()),
        sticky: route_fingerprint(metadata.sticky_route.as_deref()),
        previous_response: route_fingerprint(request.previous_response_id.as_deref()),
    })
}

impl ModelClient {
    pub(super) fn trace_response_route_headers(
        &self,
        headers: ResponseRouteHeaders<'_>,
        metadata: &CodexResponsesMetadata,
    ) {
        if self.state.responses_route_id.is_none() || !tracing::enabled!(tracing::Level::INFO) {
            return;
        }
        let session = route_fingerprint(headers.session);
        let thread = route_fingerprint(headers.thread);
        let sticky = route_fingerprint(headers.sticky);
        let profile_id = self
            ._auth_lease
            .as_deref()
            .and_then(AuthManagerLease::account_id)
            .map(ToString::to_string);
        tracing::info!(
            local_thread_id = %self.state.thread_id,
            local_turn_id = metadata.turn_id.as_deref().unwrap_or("-"),
            profile_id = profile_id.as_deref().unwrap_or("-"),
            session_route = session.as_deref().unwrap_or("-"),
            thread_route = thread.as_deref().unwrap_or("-"),
            header_sticky_route = sticky.as_deref().unwrap_or("-"),
            "Provider route headers"
        );
    }

    pub(super) fn trace_encoded_response_route(
        &self,
        wire: &[u8],
        metadata: &CodexResponsesMetadata,
    ) {
        if self.state.responses_route_id.is_none() || !tracing::enabled!(tracing::Level::INFO) {
            return;
        }
        let Ok(route) = observe_encoded_route(wire) else {
            tracing::warn!("Encoded provider route observation unavailable");
            return;
        };
        let profile_id = self
            ._auth_lease
            .as_deref()
            .and_then(AuthManagerLease::account_id)
            .map(ToString::to_string);
        tracing::info!(
            local_thread_id = %self.state.thread_id,
            local_turn_id = metadata.turn_id.as_deref().unwrap_or("-"),
            profile_id = profile_id.as_deref().unwrap_or("-"),
            generation = route.generation,
            session_route = route.session.as_deref().unwrap_or("-"),
            thread_route = route.thread.as_deref().unwrap_or("-"),
            cache_route = route.cache.as_deref().unwrap_or("-"),
            body_sticky_route = route.sticky.as_deref().unwrap_or("-"),
            previous_response = route.previous_response.as_deref().unwrap_or("-"),
            "Encoded provider route observation"
        );
    }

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
            // Keep the session's HTTP fallback policy without sharing the old
            // profile's socket, generation or in-flight credential state.
            state
                .websocket
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .fallback = self.websocket_state().fallback;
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
    /// Completed startup work can sit idle indefinitely before the first turn.
    pub(crate) fn park_startup_prewarm(mut self) -> Self {
        self.client._auth_lease = None;
        self
    }

    pub(crate) fn resume_startup_prewarm(mut self, current: &ModelClient) -> Option<Self> {
        if !Arc::ptr_eq(&self.client.state, &current.state) {
            return None;
        }
        self.client = current.clone();
        Some(self)
    }

    pub(crate) fn local_profile_id(&self) -> Option<&AccountId> {
        self.client
            ._auth_lease
            .as_deref()
            .and_then(AuthManagerLease::account_id)
    }

    pub(crate) fn auth_manager_matches(&self, manager: &Arc<AuthManager>) -> bool {
        self.client
            .auth_manager()
            .is_some_and(|current| Arc::ptr_eq(&current, manager))
    }
}
