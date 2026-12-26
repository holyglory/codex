use std::sync::Arc;
use std::sync::Mutex as SyncMutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use codex_event_subscriptions::Alarm;
use codex_event_subscriptions::AlarmState;
use codex_event_subscriptions::WakeLifecycle;
use codex_history::ResponseItemEnvelope;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result as CodexResult;
use codex_protocol::models::ResponseItem;
use codex_protocol::turn_input::StartIfIdleSubmission;
use codex_protocol::turn_input::TurnInput;
use codex_protocol::turn_input::TurnInputRequest;
use codex_protocol::turn_input::TurnStartOptions;
use tokio::sync::Mutex;
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

use crate::CodexThread;
use crate::context::ContextualUserFragment;
use crate::context::DurableAlarmContext;
use crate::session::session::Session;

pub(crate) const ALARM_TURN_TRIGGER: &str = "event_subscription";

/// An automatic turn that exists solely to process a durable alarm.
#[derive(Clone, Copy)]
pub struct DurableAlarmTurn;

/// An idle thread that was loaded solely to handle an alarm.
#[derive(Clone, Copy)]
pub struct DurableAlarmOnlyThread;

#[derive(Default)]
struct AlarmRunState {
    admission: Arc<Mutex<()>>,
    user_turn: SyncMutex<Option<String>>,
    pending: SyncMutex<Option<PendingAlarm>>,
    persistence: Mutex<()>,
    stop_pending: AtomicBool,
}

struct PendingAlarm {
    id: Uuid,
    item: ResponseItem,
    turn_id: Option<String>,
    appended: bool,
}

impl CodexThread {
    /// Serializes permission changes against native wake admission for a loaded thread.
    pub async fn lock_alarm_admission(&self) -> OwnedMutexGuard<()> {
        self.session.lock_alarm_admission().await
    }

    pub async fn has_running_user_work(&self) -> bool {
        let active = self.session.active_turn.lock().await;
        let Some(turn) = active.as_ref().filter(|turn| turn.finishing.is_none()) else {
            return false;
        };
        let run = self.session.alarm_run_state();
        let user_turn = run
            .user_turn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        turn.turn_id
            .as_ref()
            .is_some_and(|id| user_turn.as_ref() == Some(id))
    }

    /// Deliver only to the thread named by the durable alarm. A reminder may
    /// join a running user turn, or start a new turn with an explicit wake grant.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "alarm insertion is serialized with Stop and active-turn replacement"
    )]
    pub async fn dispatch_durable_alarm(&self, alarm: &Alarm) -> CodexResult<bool> {
        if alarm.thread_id != self.session.thread_id || self.session.live_thread().is_none() {
            return Ok(false);
        }
        let item = ContextualUserFragment::into(DurableAlarmContext(alarm));
        let Some(state) = self.session.state_db() else {
            return Ok(false);
        };
        let store = state.event_subscriptions();
        let run = self.session.alarm_run_state();
        {
            let _admission = run.admission.lock().await;
            if run.stop_pending.load(Ordering::Acquire) {
                return Ok(false);
            }
            if !store
                .alarm_status(alarm.thread_id, alarm.id)
                .await
                .map_err(alarm_error)?
                .is_some_and(|current| current.state == AlarmState::Due)
            {
                return Ok(false);
            }
            // A crash can land after history flush and before the queue receipt.
            {
                let _persistence = run.persistence.lock().await;
                let history = self.session.clone_history().await;
                if history.raw_items().any(|saved| {
                    same_alarm_input(saved, &item)
                        || DurableAlarmContext::matches_legacy_input(saved, alarm)
                }) {
                    match self.session.alarm_append_state(alarm.id) {
                        Some(false) => {
                            self.session.persist_alarm_item(&item).await?;
                            self.session.mark_alarm_appended(alarm.id);
                            self.session.flush_rollout().await?;
                        }
                        Some(true) => self.session.flush_rollout().await?,
                        None => {}
                    }
                    store
                        .mark_alarm_delivered(
                            alarm.thread_id,
                            alarm.id,
                            chrono::Utc::now().timestamp_millis(),
                        )
                        .await
                        .map_err(alarm_error)?;
                    self.session.forget_alarm_input(alarm.id);
                    return Ok(true);
                }
            }
            let active = self.session.active_turn.lock().await;
            if let Some(active) = active.as_ref() {
                let Some(turn_id) = active
                    .turn_id
                    .as_ref()
                    .filter(|_| active.finishing.is_none())
                else {
                    return Ok(false);
                };
                // Every independently admitted turn can carry a due reminder.
                if !active.admitted || self.session.is_interrupted() {
                    return Ok(false);
                }
                if !self
                    .session
                    .remember_alarm_input(alarm.id, &item, Some(turn_id.clone()))
                {
                    return Ok(false);
                }
                self.session
                    .input_queue
                    .extend_pending_input_and_notify_for_turn_state(
                        active.turn_state.as_ref(),
                        vec![crate::session::TurnInput::ResponseItem(
                            ResponseItemEnvelope::new(item),
                        )],
                    )
                    .await;
                return Ok(true);
            }
            drop(active);
            let can_background = store
                .read_wake_policy(alarm.thread_id)
                .await
                .map_err(alarm_error)?
                .allows_background(alarm.id);
            if !can_background || !self.session.remember_alarm_input(alarm.id, &item, None) {
                return Ok(false);
            }
        }
        // The core submission loop rechecks durable permission as it handles
        // this request, in order with Stop and any intervening user input.
        let result = self
            .start_turn_if_idle(
                TurnInputRequest::new(TurnInput::ResponseItem(item)).on_start(TurnStartOptions {
                    turn_trigger: Some(ALARM_TURN_TRIGGER.to_owned()),
                    ..Default::default()
                }),
            )
            .await;
        match result {
            Ok(StartIfIdleSubmission::Started { turn_id, .. }) => {
                let mut pending = run
                    .pending
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(input) = pending.as_mut().filter(|input| input.id == alarm.id) {
                    input.turn_id = Some(turn_id);
                }
                Ok(true)
            }
            Ok(StartIfIdleSubmission::NotSubmitted { .. }) => {
                self.session.forget_alarm_input(alarm.id);
                Ok(false)
            }
            Err(error) => {
                self.session.forget_alarm_input(alarm.id);
                Err(error)
            }
        }
    }
}

impl Session {
    fn alarm_run_state(&self) -> Arc<AlarmRunState> {
        self.services
            .thread_extension_data
            .get_or_init(AlarmRunState::default)
    }

    pub(crate) async fn lock_alarm_admission(&self) -> OwnedMutexGuard<()> {
        self.alarm_run_state().admission.clone().lock_owned().await
    }

    fn remember_alarm_input(&self, id: Uuid, item: &ResponseItem, turn_id: Option<String>) -> bool {
        let run = self.alarm_run_state();
        let mut pending = run
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pending
            .as_ref()
            .is_some_and(|input| turn_id.is_some() && input.turn_id == turn_id)
        {
            return false;
        }
        *pending = Some(PendingAlarm {
            id,
            item: item.clone(),
            turn_id,
            appended: false,
        });
        true
    }

    fn alarm_append_state(&self, id: Uuid) -> Option<bool> {
        self.alarm_run_state()
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|input| input.id == id)
            .map(|input| input.appended)
    }

    fn mark_alarm_appended(&self, id: Uuid) {
        let run = self.alarm_run_state();
        let mut pending = run
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(input) = pending.as_mut().filter(|input| input.id == id) {
            input.appended = true;
        }
    }

    fn forget_alarm_input(&self, id: Uuid) {
        let run = self.alarm_run_state();
        let mut pending = run
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pending.as_ref().is_some_and(|input| input.id == id) {
            *pending = None;
        }
    }

    pub(crate) fn queued_alarm_id(&self, item: &ResponseItem) -> Option<Uuid> {
        self.alarm_run_state()
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|input| same_alarm_input(&input.item, item))
            .map(|input| input.id)
    }

    pub(crate) async fn permits_background_alarm(&self, item: &ResponseItem) -> CodexResult<bool> {
        let (Some(id), Some(state)) = (self.queued_alarm_id(item), self.state_db()) else {
            return Ok(false);
        };
        if self.alarm_run_state().stop_pending.load(Ordering::Acquire) {
            return Ok(false);
        }
        let store = state.event_subscriptions();
        let allowed = store
            .read_wake_policy(self.thread_id)
            .await
            .map_err(alarm_error)?
            .allows_background(id);
        Ok(allowed
            && store
                .alarm_status(self.thread_id, id)
                .await
                .map_err(alarm_error)?
                .is_some_and(|alarm| alarm.state == AlarmState::Due))
    }

    /// Attach an overdue reminder before the first sampling request of another
    /// independently admitted turn, including a scheduled or goal continuation.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "alarm insertion must refer to the current admitted turn"
    )]
    pub(crate) async fn queue_due_alarm_at_turn_start(&self, turn_id: &str) {
        let Some(state) = self.state_db().filter(|_| {
            self.live_thread().is_some()
                && self.enabled(codex_features::Feature::LocalAccountAndUsageTools)
        }) else {
            return;
        };
        let store = state.event_subscriptions();
        let _admission = self.lock_alarm_admission().await;
        if self.is_interrupted() || self.alarm_run_state().stop_pending.load(Ordering::Acquire) {
            return;
        }
        let Ok(Some(alarm)) = store
            .next_due_alarm_for_thread(self.thread_id, chrono::Utc::now().timestamp_millis())
            .await
        else {
            return;
        };
        let item = ContextualUserFragment::into(DurableAlarmContext(&alarm));
        // Recovery of a save-before-receipt belongs to the normal dispatch path.
        if self.clone_history().await.raw_items().any(|saved| {
            same_alarm_input(saved, &item)
                || DurableAlarmContext::matches_legacy_input(saved, &alarm)
        }) {
            store.service().notify_thread_ready(self.thread_id);
            return;
        }
        let active = self.active_turn.lock().await;
        let Some(active) = active.as_ref().filter(|active| {
            active.admitted
                && active.finishing.is_none()
                && active.turn_id.as_deref() == Some(turn_id)
        }) else {
            return;
        };
        if self.remember_alarm_input(alarm.id, &item, Some(turn_id.to_owned())) {
            self.input_queue
                .extend_pending_input_and_notify_for_turn_state(
                    active.turn_state.as_ref(),
                    vec![crate::session::TurnInput::ResponseItem(
                        ResponseItemEnvelope::new(item),
                    )],
                )
                .await;
        }
    }

    pub(crate) async fn note_alarm_user_turn(&self, turn_id: &str) {
        let Some(state) = self.state_db().filter(|_| {
            self.live_thread().is_some()
                && self.enabled(codex_features::Feature::LocalAccountAndUsageTools)
        }) else {
            return;
        };
        let _admission = self.lock_alarm_admission().await;
        let run = self.alarm_run_state();
        {
            let mut active = run
                .user_turn
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if active.as_deref() == Some(turn_id) {
                return;
            }
            *active = Some(turn_id.to_owned());
        }
        self.services
            .thread_extension_data
            .remove::<crate::DurableAlarmOnlyThread>();
        let store = state.event_subscriptions();
        match store
            .record_wake_lifecycle(self.thread_id, WakeLifecycle::UserStarted)
            .await
        {
            Ok(()) => run.stop_pending.store(/*val*/ false, Ordering::Release),
            Err(error) => tracing::warn!(%error, "could not restore stopped alarm permissions"),
        }
        store.service().notify_thread_ready(self.thread_id);
    }

    pub(crate) async fn suspend_alarm_work(&self) {
        let Some(state) = self.state_db().filter(|_| {
            self.live_thread().is_some()
                && self.enabled(codex_features::Feature::LocalAccountAndUsageTools)
        }) else {
            return;
        };
        let run = self.alarm_run_state();
        *run.user_turn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        // Active turns own their status transition, including finishing turns
        // and pending message-wake reservations. Idle Stop still suspends work.
        if self.active_turn.lock().await.is_none() {
            self.mark_interrupted();
        }
        run.stop_pending.store(/*val*/ true, Ordering::Release);
        match state
            .event_subscriptions()
            .record_wake_lifecycle(self.thread_id, WakeLifecycle::UserStopped)
            .await
        {
            Ok(()) => run.stop_pending.store(/*val*/ false, Ordering::Release),
            Err(error) => tracing::warn!(%error, "could not persist Stop for durable alarms"),
        }
    }

    async fn persist_alarm_item(&self, item: &ResponseItem) -> std::io::Result<()> {
        let rollout =
            codex_history::RolloutItem::ResponseItem(ResponseItemEnvelope::new(item.clone()));
        if !self.persist_rollout_items(&[rollout]).await {
            return Err(std::io::Error::other("could not save durable alarm input"));
        }
        Ok(())
    }

    /// Consume the pending alarm only after its model input is durable.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "alarm persistence must serialize rollout appends with pending-state transitions"
    )]
    pub(crate) async fn commit_alarm_input(
        &self,
        id: Uuid,
        turn: &crate::session::turn_context::TurnContext,
        model: &codex_protocol::openai_models::ModelInfo,
        item: ResponseItemEnvelope,
    ) -> std::io::Result<()> {
        let run = self.alarm_run_state();
        let _persistence = run.persistence.lock().await;
        let Some(state) = self.state_db() else {
            return Err(std::io::Error::other("durable alarm state is unavailable"));
        };
        let store = state.event_subscriptions();
        let alarm = store
            .alarm_status(self.thread_id, id)
            .await
            .map_err(std::io::Error::other)?;
        let background = turn
            .extension_data
            .get::<crate::DurableAlarmTurn>()
            .is_some();
        let due = alarm.is_some_and(|alarm| {
            alarm.state == AlarmState::Due
                && alarm
                    .spec
                    .expires_at_ms
                    .is_none_or(|expires| expires > chrono::Utc::now().timestamp_millis())
        });
        if background {
            // A revocation from another local client may arrive during a cold load.
            // Recheck before any model input can be saved or sent.
            let permitted = store
                .read_wake_policy(self.thread_id)
                .await
                .map_err(std::io::Error::other)?
                .allows_background(id);
            if !due || !permitted {
                self.forget_alarm_input(id);
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "the alarm or its background wake permission was withdrawn",
                ));
            }
        } else if !due {
            self.forget_alarm_input(id);
            return Ok(());
        }
        self.record_alarm_conversation_item(turn, model, item)
            .await?;
        self.mark_alarm_appended(id);
        self.flush_rollout().await?;
        store
            .mark_alarm_delivered(self.thread_id, id, chrono::Utc::now().timestamp_millis())
            .await
            .map_err(std::io::Error::other)?;
        self.forget_alarm_input(id);
        store.service().notify_thread_ready(self.thread_id);
        Ok(())
    }
}

fn same_alarm_input(a: &ResponseItem, b: &ResponseItem) -> bool {
    matches!((a, b), (
        ResponseItem::Message {role: a_role, content: a_content, internal_chat_message_metadata_passthrough: a_metadata, ..},
        ResponseItem::Message {role: b_role, content: b_content, internal_chat_message_metadata_passthrough: b_metadata, ..},
    ) if a_role == b_role && a_content == b_content
        && a_metadata.as_ref().and_then(|metadata| metadata.content_item_kinds.as_ref())
            == b_metadata.as_ref().and_then(|metadata| metadata.content_item_kinds.as_ref()))
}

fn alarm_error(error: codex_event_subscriptions::StoreError) -> CodexErr {
    CodexErr::from(std::io::Error::other(error))
}
