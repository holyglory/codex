use std::sync::Arc;

use codex_app_server_protocol::JSONRPCErrorError;
use codex_core::CodexThread;
use codex_core::config::ConfigOverrides;
use codex_protocol::ThreadId;
use codex_protocol::mcp::ClientMcpExtensions;
use codex_rollout::InitialHistory;
use codex_thread_store::StoredThread;

use super::PersistedResumeSettings;
use super::ThreadRequestProcessor;
use super::invalid_request;
use super::thread_closing_for_resume;
use super::thread_resume_account;
use crate::outgoing_message::ConnectionRequestId;
use crate::request_processors::config_errors::config_load_error;
use crate::request_processors::thread_input::DIRECT_INPUT_TO_MULTI_AGENT_V2_SUBAGENT_ERROR;
use crate::request_processors::thread_input::can_accept_direct_input;
use crate::request_processors::thread_input::ensure_direct_input_allowed;
use crate::request_processors::thread_lifecycle::EnsureConversationListenerResult;

impl ThreadRequestProcessor {
    /// Restore persisted state and attach a listener before accepting a new input request.
    pub(crate) async fn ensure_thread_loaded_for_input(
        &self,
        request_id: &ConnectionRequestId,
        raw_thread_id: &str,
        client_name: Option<&str>,
        client_mcp_extensions: ClientMcpExtensions,
    ) -> Result<(), JSONRPCErrorError> {
        let thread_id = ThreadId::from_string(raw_thread_id)
            .map_err(|error| invalid_request(format!("invalid thread id: {error}")))?;
        let thread = match self.thread_manager.get_thread(thread_id).await {
            Ok(thread) if thread.is_running() => thread,
            _ => {
                self.load_thread_for_input(thread_id, client_name, client_mcp_extensions)
                    .await?
            }
        };
        ensure_direct_input_allowed(&thread).await?;
        // A registered subscription can outlive its listener.
        match self
            .ensure_conversation_listener(
                thread_id,
                request_id.connection_id,
                /*raw_events_enabled*/ false,
            )
            .await?
        {
            EnsureConversationListenerResult::Attached => Ok(()),
            EnsureConversationListenerResult::ConnectionClosed => Err(invalid_request(
                "connection closed before task input could be attached",
            )),
        }
    }

    async fn load_thread_for_input(
        &self,
        thread_id: ThreadId,
        client_name: Option<&str>,
        client_mcp_extensions: ClientMcpExtensions,
    ) -> Result<Arc<CodexThread>, JSONRPCErrorError> {
        // Serialize cold loads with explicit resume, archive, and deletion.
        let _permit = self.acquire_thread_list_state_permit().await?;
        if let Ok(thread) = self.thread_manager.get_thread(thread_id).await
            && thread.is_running()
        {
            return Ok(thread);
        }
        if self
            .pending_thread_unloads
            .lock()
            .await
            .contains_key(&thread_id)
        {
            return Err(thread_closing_for_resume(thread_id));
        }
        let thread_id_string = thread_id.to_string();
        let stored = self
            .read_stored_thread_for_resume(
                &thread_id_string,
                /*path*/ None,
                /*include_history*/ false,
            )
            .await
            .map_err(|error| {
                if error.message == format!("no rollout found for thread id {thread_id}") {
                    invalid_request(format!("thread not found: {thread_id}"))
                } else {
                    error
                }
            })?;
        thread_resume_account::check(
            &self.config.features,
            client_name,
            &self.auth_manager,
            &stored,
            /*allow_cross_account*/ false,
        )?;
        let _goal_resume_guard = self.thread_state_manager.lock_goal_resume(thread_id).await;
        if self
            .pending_thread_unloads
            .lock()
            .await
            .contains_key(&thread_id)
        {
            return Err(thread_closing_for_resume(thread_id));
        }
        let existing = self.thread_manager.get_thread(thread_id).await.ok();
        if let Some(thread) = &existing
            && thread.is_running()
        {
            return Ok(Arc::clone(thread));
        }
        let state = self.thread_state_manager.thread_state(thread_id).await;
        let drain = state.lock().await.pending_shutdown_drain();
        if let Some(mut drain) = drain {
            let _ = drain.wait_for(|drained| *drained).await;
        }
        if let Some(thread) = existing {
            thread.wait_until_terminated().await;
            if self
                .thread_manager
                .remove_thread_if_matches(&thread_id, &thread)
                .await
                .is_some()
            {
                self.shutdown_stale_thread_writer(thread_id).await;
                self.finalize_thread_teardown(thread_id).await;
            }
        }
        let (history, stored) = self
            .load_resume_initial_history_from_stored_thread(
                stored, /*prepared_model_context*/ None,
            )
            .await?;
        if let Some((source, _)) = history.get_resumed_session_sources() {
            if source.is_internal() {
                return Err(invalid_request(format!("thread not found: {thread_id}")));
            }
            if !can_accept_direct_input(history.get_multi_agent_version(), &source) {
                return Err(invalid_request(
                    DIRECT_INPUT_TO_MULTI_AGENT_V2_SUBAGENT_ERROR,
                ));
            }
        }
        let thread = self
            .resume_saved_thread(stored, history, client_mcp_extensions)
            .await?;
        self.thread_watch_manager
            .upsert_thread(&thread_id_string)
            .await;
        tracing::info!(%thread_id, "recovered unloaded thread for client input");
        Ok(thread)
    }

    pub(super) async fn resume_saved_thread(
        &self,
        stored: StoredThread,
        history: InitialHistory,
        client_mcp_extensions: ClientMcpExtensions,
    ) -> Result<Arc<CodexThread>, JSONRPCErrorError> {
        let thread_id = stored.thread_id;
        let saved_provider = stored.model_provider;
        let mut overrides = ConfigOverrides {
            model: stored.model,
            model_provider: Some(saved_provider.clone()),
            cwd: Some(stored.cwd.clone()),
            workspace_roots: history
                .resumed_thread_settings()
                .and_then(|settings| settings.runtime_workspace_roots.clone()),
            approval_policy: Some(stored.approval_mode),
            permission_profile: Some(stored.permission_profile),
            ..Default::default()
        };
        let persisted = match &history {
            InitialHistory::Resumed(resumed) => {
                PersistedResumeSettings::from_history(&resumed.history, resumed.conversation_id)
            }
            _ => None,
        };
        let mut request_overrides = None;
        self.load_and_apply_persisted_resume_metadata(
            &history,
            persisted.as_ref(),
            &mut request_overrides,
            &mut overrides,
        )
        .await;
        let mut config = self
            .config_manager
            .load_for_resume(
                Some(&saved_provider),
                request_overrides,
                overrides,
                Some(stored.cwd),
            )
            .await
            .map_err(|error| config_load_error(&error))?;
        config.model_reasoning_effort = stored.reasoning_effort;
        match self
            .thread_manager
            .resume_thread_with_history(
                config,
                history,
                Arc::clone(&self.auth_manager),
                /*parent_trace*/ None,
                client_mcp_extensions,
            )
            .await
        {
            Ok(resumed) => Ok(resumed.thread),
            Err(error) => match self.thread_manager.get_thread(thread_id).await {
                Ok(thread) if thread.is_running() => Ok(thread),
                _ => Err(invalid_request(format!(
                    "failed to resume thread {thread_id}: {error}"
                ))),
            },
        }
    }
}
