//! Order narrow page keys across batches before reading the full observations.
use std::collections::BTreeMap;

use super::SnapshotQuery;
use super::key_windows;
use super::query_error;
use super::quoted;
use crate::RecordCursor;
use crate::RecordKind;
use crate::Result;
use crate::StorageError;
use crate::UsageRecord;
use crate::detail_retention::segment_hour;
use crate::duckdb_snapshot::read_record;

// Lexicographic maximum. An absent end or heartbeat sorts below any value.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct StateOrder {
    observed_at_ms: i64,
    ended_at_ms: Option<i64>,
    heartbeat_count: Option<u64>,
    id: String,
}

impl SnapshotQuery<'_> {
    pub(crate) fn records(
        &self,
        kind: RecordKind,
        after: Option<&RecordCursor>,
        limit: usize,
    ) -> Result<Vec<UsageRecord>> {
        let predicate = match kind {
            RecordKind::All => "true",
            RecordKind::Tool => "tool IS NOT NULL",
            RecordKind::Activity => "activity IS NOT NULL",
            RecordKind::Tokens => crate::review_aggregate::TOKEN_PREDICATE,
            RecordKind::Threads => "event IN ('thread_started','thread_stopped')",
            RecordKind::Turns => "event IN ('turn_started','turn_finished')",
            RecordKind::Classifications => {
                "event = 'classification_correction' OR (starts_with(event,'activity_') AND NOT starts_with(event,'activity_span_'))"
            }
            RecordKind::ActivitySpans => "starts_with(event,'activity_span_')",
            RecordKind::Coverage => "event = 'coverage_gap' OR missing_observations IS NOT NULL",
            RecordKind::Lifecycle => {
                "starts_with(event,'process_') OR starts_with(event,'thread_') OR starts_with(event,'turn_') OR starts_with(event,'agent_') OR starts_with(event,'activity_') OR starts_with(event,'retry_wait_')"
            }
            RecordKind::Repositories => "starts_with(event,'repository_')",
            RecordKind::RepositoryIdentities => "event = 'repository_identity_observed'",
            RecordKind::RepositoryAttributions => "event = 'repository_attributed'",
            RecordKind::RepositoryEvents => "event = 'repository_seen'",
            RecordKind::Approvals => {
                "event = 'tool_approval' OR starts_with(event,'tool_approval_')"
            }
            RecordKind::Processes => "starts_with(event,'process_')",
            RecordKind::Agents => "starts_with(event,'agent_')",
            RecordKind::Taxonomies => "event = 'taxonomy_registered'",
        };
        // Select the latest entity/span state before applying the page cursor.
        // Applying the cursor first would resurrect older snapshots on later pages.
        let entity_key = match kind {
            RecordKind::Processes => Some("process_id"),
            RecordKind::Agents => Some("COALESCE(operation_id, agent_id)"),
            RecordKind::ActivitySpans => Some("operation_id"),
            RecordKind::RepositoryIdentities => Some("repository_id"),
            RecordKind::Taxonomies => Some("taxonomy_version"),
            RecordKind::All
            | RecordKind::Tool
            | RecordKind::Activity
            | RecordKind::Tokens
            | RecordKind::Threads
            | RecordKind::Turns
            | RecordKind::Classifications
            | RecordKind::Coverage
            | RecordKind::Lifecycle
            | RecordKind::Repositories
            | RecordKind::RepositoryAttributions
            | RecordKind::RepositoryEvents
            | RecordKind::Approvals => None,
        };

        let mut page = BTreeMap::new();
        if let Some(key) = entity_key {
            // SQL NULLs form their own partition, distinct from an empty string.
            let key = format!("coalesce('1' || ({key})::VARCHAR, '0')");
            key_windows(
                |states| {
                    let keys = states.predicate(&key);
                    self.scan(|files, source| {
                        let sql = format!(
                            "SELECT {key}, effective_observed_at_ms, effective_ended_at_ms, \
                             heartbeat_count, id FROM ({source}) WHERE ({predicate}) AND {keys}"
                        );
                        let mut statement = self.connection.prepare(&sql).map_err(query_error)?;
                        let mut rows = statement.query([]).map_err(query_error)?;
                        while let Some(row) = rows.next().map_err(query_error)? {
                            crate::read_cancel::check()?;
                            let latest = StateOrder {
                                observed_at_ms: row.get(1).map_err(query_error)?,
                                ended_at_ms: row.get(2).map_err(query_error)?,
                                heartbeat_count: row.get(3).map_err(query_error)?,
                                id: row.get(4).map_err(query_error)?,
                            };
                            let extra = latest.id.capacity();
                            states.insert(
                                row.get(0).map_err(query_error)?,
                                (latest, files),
                                extra,
                                |old, new| old.0 < new.0,
                            );
                        }
                        Ok(())
                    })
                },
                |states| {
                    for ((state, files), _) in states.into_values() {
                        let order = (state.observed_at_ms, state.id);
                        if after.is_none_or(|cursor| {
                            (order.0, &order.1) > (cursor.observed_at_ms, &cursor.id)
                        }) {
                            page.insert(order, files);
                            if page.len() > limit {
                                page.pop_last();
                            }
                        }
                    }
                    Ok(())
                },
            )?;
        } else {
            let cursor = after.map_or_else(
                || "true".to_string(),
                |after| {
                    format!(
                        "(effective_observed_at_ms, id) > ({}, {})",
                        after.observed_at_ms,
                        quoted(&after.id)
                    )
                },
            );
            self.scan(|files, source| {
                // Prune by hour only where the entire group has a known bound.
                // Late arrivals can precede every group visited so far.
                if !files.is_empty() && files.iter().all(|file| {
                    segment_hour(file, "segment-").is_some_and(|hour| {
                        after.is_some_and(|cursor| hour.saturating_add(crate::HOUR_SECONDS)
                            .saturating_mul(1000) < cursor.observed_at_ms)
                            || page.len() == limit && page.last_key_value().is_some_and(|((ms, _), _)| {
                                hour.saturating_mul(1000) > *ms
                            })
                    })
                }) {
                    return Ok(());
                }
                let sql = format!(
                    "SELECT effective_observed_at_ms, id FROM ({source}) WHERE ({predicate}) AND {cursor} \
                     ORDER BY effective_observed_at_ms, id LIMIT {limit}"
                );
                let mut statement = self.connection.prepare(&sql).map_err(query_error)?;
                let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).map_err(query_error)?;
                for key in rows {
                    page.insert(key.map_err(query_error)?, files);
                    if page.len() > limit {
                        page.pop_last();
                    }
                }
                Ok(())
            })?;
        }

        let expected = page.len();
        let mut winners = BTreeMap::<_, Vec<_>>::new();
        for ((ms, id), files) in page {
            winners
                .entry(files)
                .or_default()
                .push(format!("({ms}, {})", quoted(&id)));
        }
        let mut records = Vec::new();
        let multiple = winners.len() > 1;
        for (files, keys) in winners {
            if multiple && !files.is_empty() {
                crate::duckdb_connection::reset_external_file_cache(&self.connection)?;
            }
            let sql = format!(
                "SELECT * FROM ({}) WHERE (effective_observed_at_ms, id) IN ({})",
                self.source(files)?,
                keys.join(", ")
            );
            let mut statement = self.connection.prepare(&sql).map_err(query_error)?;
            let mut rows = statement.query([]).map_err(query_error)?;
            while let Some(row) = rows.next().map_err(query_error)? {
                records.push(read_record(row)?);
            }
        }
        if records.len() != expected {
            return Err(StorageError::InvalidData(
                "inconsistent usage page in pinned snapshot".into(),
            ));
        }
        records.sort_by(|a, b| {
            (a.effective_observed_at_ms(), &a.id).cmp(&(b.effective_observed_at_ms(), &b.id))
        });
        Ok(records)
    }
}
