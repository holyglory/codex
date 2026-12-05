use std::sync::Arc;

use codex_app_server_protocol as api;
use codex_app_server_protocol::JSONRPCErrorError;
use codex_core::CodexThread;
use codex_core::config::ConfigOverrides;
use codex_event_subscriptions as alarms;
use codex_protocol::ThreadId;
use codex_protocol::mcp::ClientMcpExtensions;
use codex_rollout::InitialHistory;
use codex_thread_store::ReadThreadParams;
use uuid::Uuid;

use super::PersistedResumeSettings;
use super::ThreadRequestProcessor;
use super::internal_error;
use super::invalid_params;
use super::invalid_request;
use super::thread_resume_account;

impl ThreadRequestProcessor {
    pub(crate) async fn load_thread_for_durable_alarm(
        &self,
        thread_id: ThreadId,
    ) -> anyhow::Result<Arc<CodexThread>> {
        // Share the ordinary cold-resume exclusion with archive, delete, and explicit resume.
        let _permit = self
            .acquire_thread_list_state_permit()
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        if self
            .pending_thread_unloads
            .lock()
            .await
            .contains_key(&thread_id)
        {
            anyhow::bail!("thread is unloading");
        }
        if let Ok(thread) = self.thread_manager.get_thread(thread_id).await {
            if !thread.has_shutdown_status() {
                return Ok(thread);
            }
            thread.wait_until_terminated().await;
            if self
                .thread_manager
                .remove_thread_if_matches(&thread_id, &thread)
                .await
                .is_some()
            {
                self.finalize_thread_teardown(thread_id).await;
            }
        }
        let stored = self
            .thread_store
            .read_thread(ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            })
            .await?;
        if stored.source.is_non_root_agent() || stored.parent_thread_id.is_some() {
            anyhow::bail!("automatic alarm resume requires a root thread");
        }
        thread_resume_account::check(
            &self.config.features,
            Some("codex-tui"),
            &self.auth_manager,
            &stored,
            /*allow_cross_account*/ false,
        )
        .map_err(|error| anyhow::anyhow!(error.message))?;
        let mut overrides = ConfigOverrides {
            model: stored.model.clone(),
            model_provider: Some(stored.model_provider.clone()),
            cwd: Some(stored.cwd.clone()),
            approval_policy: Some(stored.approval_mode),
            permission_profile: Some(stored.permission_profile.clone()),
            ..Default::default()
        };
        let cwd = stored.cwd.clone();
        let (history, stored) = self
            .load_resume_initial_history_from_stored_thread(
                stored, /*prepared_model_context*/ None,
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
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
            .load_for_cwd(request_overrides, overrides, Some(cwd))
            .await?;
        config.model_reasoning_effort = stored.reasoning_effort;
        let resumed = self
            .thread_manager
            .resume_thread_with_history(
                config,
                history,
                Arc::clone(&self.auth_manager),
                /*parent_trace*/ None,
                ClientMcpExtensions::default(),
            )
            .await?;
        let thread_state = self.thread_state_manager.thread_state(thread_id).await;
        self.ensure_listener_task_running(thread_id, Arc::clone(&resumed.thread), thread_state)
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        Ok(resumed.thread)
    }

    pub(crate) async fn alarm_wake_policy(
        &self,
        params: api::EventSubscriptionWakePolicyParams,
    ) -> Result<api::EventSubscriptionWakePolicyResponse, JSONRPCErrorError> {
        if !self
            .config
            .features
            .enabled(codex_features::Feature::LocalAccountAndUsageTools)
        {
            return Err(invalid_request("durable alarms are disabled"));
        }
        let state = self
            .state_db
            .as_ref()
            .filter(|_| {
                self.thread_store
                    .as_any()
                    .is::<codex_thread_store::LocalThreadStore>()
            })
            .ok_or_else(|| invalid_request("wake permissions require persistent local state"))?;
        let store = state.event_subscriptions();
        let thread_id = ThreadId::from_string(&params.thread_id)
            .map_err(|_| invalid_params("invalid alarm thread ID"))?;
        let _permit = self.acquire_thread_list_state_permit().await?;
        let thread = self.thread_manager.get_thread(thread_id).await.ok();
        if let Some(thread) = &thread {
            if thread.config().await.ephemeral || thread.session_source().is_non_root_agent() {
                return Err(invalid_request(
                    "wake permissions require a persistent root thread",
                ));
            }
        } else {
            let stored = self
                .thread_store
                .read_thread(ReadThreadParams {
                    thread_id,
                    include_archived: false,
                    include_history: false,
                })
                .await
                .map_err(|_| invalid_request("persistent thread not found"))?;
            if stored.source.is_non_root_agent() || stored.parent_thread_id.is_some() {
                return Err(invalid_request(
                    "wake permissions require a persistent root thread",
                ));
            }
        }
        let offset = params
            .cursor
            .as_deref()
            .unwrap_or("0")
            .parse::<usize>()
            .map_err(|_| invalid_params("invalid wake-policy cursor"))?;
        let limit = params.limit.unwrap_or(8) as usize;
        if !(1..=16).contains(&limit) {
            return Err(invalid_params("invalid wake-policy limit"));
        }
        let mut changed_scope = None;
        let snapshot = match params.command.unwrap_or(api::EventWakePolicyCommand::Read) {
            api::EventWakePolicyCommand::Read => store.read_wake_policy(thread_id).await,
            api::EventWakePolicyCommand::Set {
                scope,
                policy,
                expected_revision,
                authorization_ref,
            } => {
                if offset != 0 {
                    return Err(invalid_params("wake-policy updates cannot be paginated"));
                }
                let _admission = match &thread {
                    Some(thread) => Some(thread.lock_alarm_admission().await),
                    None => None,
                };
                let scope = match scope {
                    api::EventWakeScope::Thread => alarms::WakeScope::Thread,
                    api::EventWakeScope::Subscription { subscription_id } => {
                        alarms::WakeScope::Subscription {
                            subscription_id: Uuid::parse_str(&subscription_id)
                                .map_err(|_| invalid_params("invalid alarm ID"))?,
                        }
                    }
                    api::EventWakeScope::ProjectDelivery { .. }
                    | api::EventWakeScope::ProjectReview { .. } => {
                        return Err(invalid_params(
                            "choose the owning thread or a specific alarm",
                        ));
                    }
                };
                let policy = match policy {
                    api::EventWakePolicy::RunningOnly => alarms::WakePolicy::RunningOnly,
                    api::EventWakePolicy::AllowBackground => alarms::WakePolicy::AllowBackground,
                };
                changed_scope = Some(scope.clone());
                store
                    .set_wake_policy(alarms::WakePolicyChange {
                        thread_id,
                        scope,
                        policy,
                        expected_revision,
                        authorization_ref,
                    })
                    .await
            }
        }
        .map_err(|error| invalid_request(error.to_string()))?;
        if offset > snapshot.policies.len() {
            return Err(invalid_params("invalid wake-policy cursor"));
        }
        let end = offset.saturating_add(limit).min(snapshot.policies.len());
        let next_cursor =
            (changed_scope.is_none() && end < snapshot.policies.len()).then(|| end.to_string());
        let entries = if let Some(scope) = &changed_scope {
            snapshot
                .policies
                .iter()
                .filter(|entry| &entry.scope == scope)
                .collect::<Vec<_>>()
        } else {
            snapshot.policies[offset..end].iter().collect()
        };
        let data = entries
            .into_iter()
            .map(|entry| api::EventWakePolicyEntry {
                scope: match &entry.scope {
                    alarms::WakeScope::Thread => api::EventWakeScope::Thread,
                    alarms::WakeScope::Subscription { subscription_id } => {
                        api::EventWakeScope::Subscription {
                            subscription_id: subscription_id.to_string(),
                        }
                    }
                    alarms::WakeScope::ProjectReview { project_id } => {
                        api::EventWakeScope::ProjectReview {
                            project_id: project_id.clone(),
                        }
                    }
                    alarms::WakeScope::ProjectDelivery { project_id, target } => {
                        api::EventWakeScope::ProjectDelivery {
                            project_id: project_id.clone(),
                            target: target.clone(),
                        }
                    }
                },
                policy: match entry.policy {
                    alarms::WakePolicy::RunningOnly => api::EventWakePolicy::RunningOnly,
                    alarms::WakePolicy::AllowBackground => api::EventWakePolicy::AllowBackground,
                },
                suspended: snapshot.stopped_revision > snapshot.resumed_revision
                    && entry.revision <= snapshot.stopped_revision,
                authorization_ref: entry.authorization_ref.clone(),
            })
            .collect();
        let running = match &thread {
            Some(thread) => thread.has_running_user_work().await,
            None => false,
        };
        let pending_alarm_count = store
            .pending_alarm_count(thread_id)
            .await
            .map_err(|_| internal_error("cannot read pending alarms"))?;
        let mut response = api::EventSubscriptionWakePolicyResponse {
            revision: snapshot.revision,
            running,
            pending_alarm_count,
            data,
            next_cursor,
        };
        while serde_json::to_vec(&response)
            .map_err(|_| internal_error("cannot encode wake permissions"))?
            .len()
            > 8 * 1024
        {
            if response.data.len() <= 1 {
                return Err(internal_error("wake permission exceeds the response limit"));
            }
            response.data.pop();
            response.next_cursor = Some((offset + response.data.len()).to_string());
        }
        Ok(response)
    }
}
