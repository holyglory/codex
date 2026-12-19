-- A private review registration is durable routing metadata, one per owner.
-- Match ACTIVE_SUBSCRIPTION_COUNT in runtime/event_subscriptions/storage.rs.
CREATE INDEX event_subscriptions_active_idx ON event_subscriptions(id)
WHERE source IS NOT 'devcoordinator'
   OR event_types_json IS NOT '["review.reminder","source.cursor_stale","source.unavailable"]'
   OR label_filters_json IS NOT ('{"owner_thread_id":"' || thread_id || '"}')
   OR heartbeat_interval_ms IS NOT NULL
   OR next_heartbeat_at_ms IS NOT NULL;
