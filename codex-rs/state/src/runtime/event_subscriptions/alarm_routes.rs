use super::*;

impl SqliteEventSubscriptionStore {
    pub async fn event_route_exists(
        &self,
        thread: ThreadId,
        filter: &EventFilter,
    ) -> Result<bool, StoreError> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM event_subscriptions WHERE thread_id=? AND source=? AND event_types_json=? AND label_filters_json=?)")
            .bind(thread.to_string()).bind(&filter.source).bind(encode(&filter.event_types)?).bind(encode(&filter.labels)?)
            .fetch_one(self.pool.as_ref()).await.map_err(store_error)
    }

    /// Marks whether this runtime has a native source, independent of source health.
    pub fn set_alarm_delivery_capable(&self, capable: bool) {
        self.alarm_delivery_health.send_if_modified(|health| {
            let was_capable = *health != AlarmDeliveryHealth::Unsupported;
            if was_capable == capable {
                return false;
            }
            *health = if capable {
                AlarmDeliveryHealth::Unchecked
            } else {
                AlarmDeliveryHealth::Unsupported
            };
            true
        });
    }

    /// Claims the initial probe requested by an eligible caller.
    pub fn take_alarm_delivery_probe_request(&self) -> bool {
        self.alarm_delivery_health.send_if_modified(|health| {
            if *health != AlarmDeliveryHealth::Requested {
                return false;
            }
            *health = AlarmDeliveryHealth::Checking;
            true
        })
    }

    /// Reports a real source probe outcome. A result cannot revive a disabled source.
    pub fn set_alarm_delivery_available(&self, available: bool) {
        let next = if available {
            AlarmDeliveryHealth::Available
        } else {
            AlarmDeliveryHealth::Unavailable
        };
        self.alarm_delivery_health.send_if_modified(|health| {
            if *health == AlarmDeliveryHealth::Unsupported || *health == next {
                return false;
            }
            *health = next;
            true
        });
    }

    pub fn alarm_delivery_available(&self) -> bool {
        *self.alarm_delivery_health.borrow() == AlarmDeliveryHealth::Available
    }

    /// Requests the first probe if needed and waits for its result. After a
    /// failure the source owns retry timing, and callers can fall back immediately.
    pub async fn await_alarm_delivery(&self) -> bool {
        let mut changes = self.alarm_delivery_health.subscribe();
        loop {
            let health = *changes.borrow_and_update();
            match health {
                AlarmDeliveryHealth::Unsupported | AlarmDeliveryHealth::Unavailable => {
                    return false;
                }
                AlarmDeliveryHealth::Available => return true,
                AlarmDeliveryHealth::Unchecked => {
                    if self.alarm_delivery_health.send_if_modified(|health| {
                        if *health != AlarmDeliveryHealth::Unchecked {
                            return false;
                        }
                        *health = AlarmDeliveryHealth::Requested;
                        true
                    }) {
                        self.source_changed.notify_one();
                    }
                }
                AlarmDeliveryHealth::Requested | AlarmDeliveryHealth::Checking => {
                    if changes.changed().await.is_err() {
                        return false;
                    }
                }
            }
        }
    }

    /// Advance an external route only after its derived reminder is durably stored.
    pub async fn advance_event_route(&self, id: Uuid, sequence: u64) -> Result<(), StoreError> {
        let value = sequence.to_string();
        sqlx::query(
            "UPDATE event_subscriptions SET cursor_sequence=? WHERE id=? AND source='devcoordinator'
             AND (cursor_sequence IS NULL OR length(cursor_sequence)<length(?)
                  OR (length(cursor_sequence)=length(?) AND cursor_sequence<?))",
        )
        .bind(&value)
        .bind(id.to_string())
        .bind(&value)
        .bind(&value)
        .bind(&value)
        .execute(self.pool.as_ref())
        .await
        .map_err(store_error)?;
        Ok(())
    }

    /// The source index includes rowid, so the newest registration is a single
    /// lookup. Compare IDs because SQLite can reuse a deleted rowid.
    pub async fn latest_coordinator_route(&self) -> Result<Option<String>, StoreError> {
        sqlx::query_scalar(
            "SELECT id FROM event_subscriptions WHERE source='devcoordinator'
             ORDER BY rowid DESC LIMIT 1",
        )
        .fetch_optional(self.pool.as_ref())
        .await
        .map_err(store_error)
    }

    pub async fn coordinator_subscriptions(
        &self,
        thread: ThreadId,
    ) -> Result<Vec<Subscription>, StoreError> {
        let rows = sqlx::query(
            "SELECT id,thread_id,source,event_types_json,label_filters_json,cursor_sequence,cursor_value,
                    heartbeat_interval_ms,next_heartbeat_at_ms,created_at_ms,updated_at_ms
             FROM event_subscriptions INDEXED BY event_subscriptions_thread_idx
             WHERE thread_id=? AND source='devcoordinator' ORDER BY created_at_ms,id LIMIT ?",
        )
        .bind(thread.to_string())
        .bind(MAX_SUBSCRIPTIONS_PER_THREAD as i64)
        .fetch_all(self.pool.as_ref())
        .await
        .map_err(store_error)?;
        rows.into_iter()
            .map(|row| {
                let cursor: Option<String> = row.try_get("cursor_sequence").map_err(store_error)?;
                let source_cursor = cursor
                    .map(|sequence| {
                        Ok(SourceCursor {
                            sequence: sequence.parse().map_err(|_| StoreError::InvalidData)?,
                            value: row.try_get("cursor_value").map_err(store_error)?,
                        })
                    })
                    .transpose()?;
                Ok(Subscription {
                    id: parse_uuid(row.try_get("id").map_err(store_error)?)?,
                    thread_id: parse_thread_id(row.try_get("thread_id").map_err(store_error)?)?,
                    filter: Some(EventFilter {
                        source: row.try_get("source").map_err(store_error)?,
                        event_types: decode(row.try_get("event_types_json").map_err(store_error)?)?,
                        labels: decode(row.try_get("label_filters_json").map_err(store_error)?)?,
                    }),
                    source_cursor,
                    heartbeat_interval_ms: row
                        .try_get("heartbeat_interval_ms")
                        .map_err(store_error)?,
                    next_heartbeat_at_ms: row
                        .try_get("next_heartbeat_at_ms")
                        .map_err(store_error)?,
                    created_at_ms: row.try_get("created_at_ms").map_err(store_error)?,
                    updated_at_ms: row.try_get("updated_at_ms").map_err(store_error)?,
                })
            })
            .collect()
    }

    pub async fn await_source_change(&self) {
        self.source_changed.notified().await;
    }

    /// Idempotently attach a content-free event route before advertising a capability.
    pub async fn ensure_event_route(
        &self,
        thread: ThreadId,
        filter: EventFilter,
        now: i64,
    ) -> Result<(), StoreError> {
        filter.validate().map_err(|_| StoreError::InvalidData)?;
        let events = encode(&filter.event_types)?;
        let labels = encode(&filter.labels)?;
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(store_error)?;
        let exists:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM event_subscriptions WHERE thread_id=? AND source=? AND event_types_json=? AND label_filters_json=?)")
            .bind(thread.to_string()).bind(&filter.source).bind(&events).bind(&labels).fetch_one(&mut *tx).await.map_err(store_error)?;
        if exists {
            return Ok(());
        }
        sqlx::query("INSERT INTO event_subscriptions(id,thread_id,source,event_types_json,label_filters_json,created_at_ms,updated_at_ms) VALUES(?,?,?,?,?,?,?)")
            .bind(Uuid::now_v7().to_string()).bind(thread.to_string()).bind(filter.source).bind(events).bind(labels).bind(now).bind(now).execute(&mut *tx).await.map_err(store_error)?;
        check_subscription_capacity(&mut tx, thread).await?;
        tx.commit().await.map_err(store_error)?;
        self.source_changed.notify_one();
        Ok(())
    }
}
