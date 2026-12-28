//! Bounded-tail review queries over a pinned operation projection.
use std::collections::BTreeMap;
use std::sync::OnceLock;

use arrow_schema::DataType;
use duckdb::Connection;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::duckdb_connection::ReadBudget;
use crate::reader_query::CORRECTION_COLUMNS;
use crate::reader_query::empty_source;
use crate::reader_query::parquet_source;
use crate::reader_query::query_error;
use crate::reader_query::quoted;
use crate::report_batches::Inputs;
use crate::review_index::select_review_contribution_files;
use crate::review_index::select_review_files;
use crate::review_projection::load_review_operations_checked;
use crate::review_state::ReviewClassification;
use crate::review_state::ReviewContribution;
use crate::review_state::ReviewOperation;
use crate::review_state::lifecycle;
use crate::review_storage::CLASSIFICATION_COLUMNS;
use crate::review_storage::CONTRIBUTION_COLUMNS;
use crate::review_storage::MAX_PARQUET_FILES;
use crate::review_storage::OPERATION_COLUMNS;
use crate::review_storage::parquet_batches;

#[path = "report_chat_facets.rs"]
mod chat_facets;
#[path = "report_chat_operations.rs"]
mod chat_operations;
pub(crate) use chat_operations::TokenDimensions;
#[path = "report_checkpoint.rs"]
pub(crate) mod checkpoint;
#[path = "report_hourly.rs"]
mod hourly;
#[path = "report_links.rs"]
mod links;
#[path = "report_packed_metrics.rs"]
pub(crate) mod packed_metrics;
#[path = "report_packed_operations.rs"]
pub(crate) mod packed_operations;
#[path = "report_record_count.rs"]
mod record_count;
pub(crate) use record_count::in_window as count_window_records;
pub(crate) use record_count::read_with_count;
#[path = "report_selection.rs"]
mod selection;
#[cfg(test)]
pub(crate) use selection::operation_batch_size;
#[path = "report_tail.rs"]
mod tail;
#[path = "report_timeline.rs"]
mod timeline;
#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
pub(crate) use timeline::Scope as ChatScope;
pub(crate) use timeline::build_chat_prefix;
pub(crate) use timeline::checkpoint_aliases;
#[path = "report_timeline_scan.rs"]
pub(crate) mod timeline_scan;
#[path = "report_work_lookup.rs"]
mod work_lookup;

/// Load the pinned journal overlay once. In particular, avoid planning an
/// expression per cell for every raw history batch.
pub(crate) fn foreground_tail<T: serde::Serialize>(
    connection: &Connection,
    name: &str,
    columns: &[(&str, &str)],
    rows: &[T],
) -> Result<String> {
    tail::TailTables {
        connection,
        materialization: Materialization::Foreground,
        cancellation: None,
    }
    .write(name, columns, rows)
}

#[derive(Clone, Copy)]
pub(crate) enum Materialization {
    Foreground,
    /// A one-shot foreground review cannot be reused for a raw summary.
    StandaloneReview,
    Background,
}

impl Materialization {
    fn is_foreground(self) -> bool {
        matches!(self, Self::Foreground | Self::StandaloneReview)
    }

    pub(crate) fn table(self) -> &'static str {
        if self.is_foreground() {
            "TEMP TABLE"
        } else {
            "TABLE"
        }
    }
}

pub(crate) struct ReportQuery {
    // Fields drop in declaration order. Both interrupt guards must take their
    // locks and unregister before DuckDB starts disconnecting the connection.
    _registration: crate::read_cancel::Registration,
    _background_registration: Option<crate::global_review_cancel::Registration>,
    pub(crate) connection: Connection,
    // Lazy operation pages may reopen a run after selection and preparation.
    _inputs: Option<crate::review_accelerator::Selection>,
    pub(crate) background_cancellation:
        Option<std::sync::Arc<crate::global_review_cancel::GlobalReviewCancellation>>,
    pub(crate) operations: String,
    pub(crate) activity_operations: String,
    pub(crate) operation_details: Vec<String>,
    pub(crate) timeline: Option<timeline::Evidence>,
    deferred: Option<Vec<String>>,
    loaded: OnceLock<()>,
    pub(crate) operation_statistics: String,
    pub(crate) retained_operation_statistics: String,
    pub(crate) lifetime_retained_operation_statistics: String,
    pub(crate) contributions: String,
    pub(crate) compressed_metrics: bool,
    pub(crate) parallel_read: bool,
    #[cfg(test)]
    pub(crate) contribution_batch_count: usize,
    work_operations: String,
    pub(crate) complete_from_sequence: u64,
    pub(crate) work_assignment_coverage: crate::WorkAssignmentCoverage,
    pub(crate) complete_observations: bool,
    /// Exact pre-filter observation count when the retained window has been
    /// reduced to token and coverage facts for the remaining report queries.
    pub(crate) selected_record_count: Option<u64>,
    /// Only the default outcome timing of this immutable prepared selection.
    pub(crate) default_outcome_timings: OnceLock<crate::OutcomeTimings>,
    pub(crate) default_work_effort: OnceLock<Vec<crate::BoundWorkEffort>>,
}

impl ReportQuery {
    pub(crate) fn new(
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Result<Self> {
        Self::open(reader, range, filter, Materialization::Foreground)
    }

    pub(crate) fn open(
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
        materialization: Materialization,
    ) -> Result<Self> {
        let connection = crate::duckdb_connection::open_read_in_memory(ReadBudget::Report)
            .map_err(query_error)?;
        Self::with_connection(
            reader,
            range,
            filter,
            connection,
            materialization,
            /*background_cancellation*/ None,
        )
    }

    pub(crate) fn with_connection(
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
        connection: Connection,
        materialization: Materialization,
        background_cancellation: Option<
            std::sync::Arc<crate::global_review_cancel::GlobalReviewCancellation>,
        >,
    ) -> Result<Self> {
        let profile = crate::report::ReportProfile::preparation();
        // A requested tree can consist of its root alone. Plan it exactly
        // like one chat, including range pruning and the pinned index lease.
        // The caller still reports the original request's scope.
        let single = filter
            .thread_ids
            .as_ref()
            .filter(|ids| ids.len() == 1 && filter.thread_id.is_none())
            .and_then(|ids| ids.first())
            .map(|id| filter.clone().for_thread(id));
        let filter = single.as_ref().unwrap_or(filter);
        let sources = profile.stage("review_projection", || {
            crate::report_sources::Sources::for_window(reader, range, filter)
        })?;
        Self::from_sources(
            reader,
            range,
            filter,
            connection,
            materialization,
            background_cancellation,
            sources,
        )
    }

    pub(crate) fn from_sources(
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
        connection: Connection,
        materialization: Materialization,
        background_cancellation: Option<
            std::sync::Arc<crate::global_review_cancel::GlobalReviewCancellation>,
        >,
        mut sources: crate::report_sources::Sources,
    ) -> Result<Self> {
        let registration = crate::read_cancel::register(&connection)?;
        // Keep both guards local until the query takes ownership. On an early
        // return they drop before the connection parameter.
        let background_registration = background_cancellation
            .as_ref()
            .map(|cancellation| cancellation.register(&connection))
            .transpose()?;
        let check = || {
            crate::read_cancel::check()?;
            background_cancellation.as_deref().map_or(
                Ok(()),
                crate::global_review_cancel::GlobalReviewCancellation::check,
            )
        };
        let execute = |sql: &str| {
            crate::read_cancel::check()?;
            let stage = || connection.execute_batch(sql).map_err(query_error);
            match background_cancellation.as_deref() {
                Some(cancellation) => cancellation.run_stage(stage),
                None => stage(),
            }
        };
        check()?;
        let table = materialization.table();
        let inputs = Inputs {
            connection: &connection,
            root: &reader.root,
            cancellation: background_cancellation.as_deref(),
        };
        let background = inputs.cancellation.is_some();
        let finite_report = range != TimeRange::all() && materialization.is_foreground();
        let profile = crate::report::ReportProfile::preparation();
        let directory = reader.root.join("segments");
        let operation_columns = sql_columns(OPERATION_COLUMNS);
        let contribution_columns = sql_columns(CONTRIBUTION_COLUMNS);
        let classification_columns = sql_columns(CLASSIFICATION_COLUMNS);
        let mut operation_files = Vec::new();
        let mut contribution_files = Vec::new();
        let mut classification_files = Vec::new();
        let uncorrected =
            reader.manifest.correction_files.is_empty() && reader.corrections.is_empty();
        let hourly_contribution_source = if sources.clustered.is_none()
            && uncorrected
            && reader.manifest.review_retention_cutoff_at_ms.is_none()
            && !crate::review_compaction::has_index(&reader.root)
        {
            check()?;
            hourly::contribution_source(&connection, reader, range, filter)?
        } else {
            None
        };
        let complete_contributions = sources.complete_contributions(reader);
        let chat_scope = timeline::Scope::select(reader, filter).filter(|_| {
            filter.thread_ids.is_none()
                || (!background
                    && uncorrected
                    && complete_contributions
                    && sources
                        .clustered
                        .as_ref()
                        .is_some_and(|selected| selected.can_count_window(&selected.contributions)))
        });
        let chat = filter.thread_id.is_some() || chat_scope.is_some();
        let metadata_summary = reader.can_read_metadata_summary(filter)
            || (filter.thread_ids.is_some() && chat_scope.is_some());
        let mut planned = sources.planned.take();
        let descriptor = &sources.descriptor;
        let mut complete_from_sequence = reader.manifest.watermark.saturating_add(1);
        if let Some(descriptor) = descriptor {
            complete_from_sequence = descriptor.complete_from_sequence;
            check()?;
            if let Some(selected) = &mut sources.clustered {
                operation_files = std::mem::take(&mut selected.operations);
                contribution_files = std::mem::take(&mut selected.contributions);
            } else {
                operation_files = profile.stage("operation_selection", || {
                    select_review_files(&reader.root, descriptor, range, filter)
                })?;
                if hourly_contribution_source.is_none() {
                    check()?;
                    contribution_files = profile.stage("review_contribution_selection", || {
                        if let Some(files) = planned
                            .as_mut()
                            .and_then(|plan| plan.fallback_contributions.take())
                        {
                            Ok(files)
                        } else {
                            select_review_contribution_files(
                                &reader.root,
                                descriptor,
                                range,
                                filter,
                            )
                        }
                    })?;
                }
            }
            if hourly_contribution_source.is_none() {
                contribution_files.extend(descriptor.contribution_rollup_files.iter().cloned());
            }
            classification_files.clone_from(&descriptor.classification_files);
        }
        let clustered = &sources.clustered;
        let large_selection = !background
            && (clustered.is_some()
                || finite_report
                    && reader.manifest.retired_observations != 0
                    && reader.manifest.watermark > crate::review_state::REVIEW_PARTITION_SIZE
                || contribution_files.len() > crate::review_storage::MAX_PARQUET_FILES
                || operation_files.len() > crate::review_storage::MAX_PARQUET_FILES);
        if clustered.is_some() {
            // The thread-ordered inputs have fewer but larger row groups.
            // Keep space for Arrow, the overlay and native allocations outside
            // the database buffer pool inside the process-wide ceiling.
            execute("SET memory_limit='2560MiB'")?;
            if background {
                execute("SET threads=8")?;
            } else if !chat {
                execute("SET threads=4")?;
            }
        }
        if large_selection || background {
            // Both paths retain the selected facts. Release file buffers
            // between batches, including during a long background build.
            execute("SET enable_external_file_cache = false")?;
        }
        // A clustered chat has already been pruned by thread. Its facts fit
        // in the bounded pool without a second compressed database and a
        // synchronous checkpoint per batch. Keep the compressed path for
        // broader, unbounded foreground scopes.
        let direct_metrics = background || (clustered.is_some() && chat);
        if direct_metrics && !background {
            // In DuckDB a parallel writer that fills less than one row
            // group copies every row again under a global lock. A chat's
            // pruned slice often has only a few thousand rows per writer.
            // Keep those batches directly mergeable in this private DB.
            execute("ATTACH ':memory:' AS report_slice (ROW_GROUP_SIZE 8192)")?;
        } else if large_selection {
            execute("ATTACH ':memory:' AS report_slice (COMPRESS)")?;
        }
        // Raw observation retirement does not change the operation index.
        // A single open operation can keep an old partition eligible. Sorting
        // all of its completed operations before clipping the interval would
        // make a short report pay for the repository's entire history.
        // A current exact operation index excludes retired addresses. A
        // subsequent operation with a reused ID has a new first sequence.
        let canonical_operations = descriptor.as_ref().is_some_and(|value| {
            value.complete_from_sequence == 1
                && (value.operation_id_index_file.is_some()
                    || (reader.manifest.retired_review_operations == 0
                        && value.retired_operation_rows == 0
                        && value.operation_rollup_files.is_empty()))
        });
        let weighted_contributions = descriptor.as_ref().is_some_and(|value| {
            value.complete_from_sequence == 1
                && value.retired_contribution_rows > 0
                && value.retired_contribution_rows == reader.manifest.retired_review_contributions
                && !value.contribution_rollup_files.is_empty()
        });
        check()?;
        let tail = canonical_tail(reader, &connection)?;
        let mut states = if !tail.is_empty()
            && let Some(descriptor) = descriptor
        {
            check()?;
            profile
                .stage("journal_operations", || {
                    let lookup = if let Some(lookup) =
                        planned.as_mut().and_then(|plan| plan.journal.take())
                    {
                        lookup
                    } else {
                        let ids = crate::report_sources::journal_operation_ids(reader);
                        if ids.is_empty() {
                            return Ok(Vec::new());
                        }
                        crate::review_projection::resolve_operations(
                            &reader.root,
                            descriptor,
                            &ids,
                            Some(&connection),
                            check,
                        )?
                    };
                    load_review_operations_checked(&reader.root, lookup, &connection, check)
                })?
                .into_iter()
                .map(|row| (row.operation_id.clone(), row))
                .collect::<BTreeMap<_, _>>()
        } else {
            BTreeMap::new()
        };
        let mut contributions = Vec::new();
        let mut classifications = Vec::new();
        for record in tail {
            let sequence = reader.record_sequences[&record.id];
            contributions.push(ReviewContribution::from_fact(sequence, record));
            if lifecycle(record).is_some() {
                let id = record.operation_id.as_deref().unwrap_or_default();
                if let Some(state) = states.get_mut(id) {
                    state.merge(sequence, record)?;
                } else {
                    let state = ReviewOperation::from_fact(sequence, record)?;
                    states.insert(state.operation_id.clone(), state);
                }
            }
            if record.event.as_deref() == Some("classification_correction")
                && let Some(operation_id) = &record.operation_id
            {
                classifications.push(ReviewClassification {
                    record_id: record.id.clone(),
                    operation_id: operation_id.clone(),
                    source_sequence: sequence,
                    observed_at_ms: record.effective_observed_at_ms(),
                    phase: record.phase.clone(),
                    activity: record.activity.clone(),
                    classification: record.classification.clone(),
                });
            }
        }
        // Tail facts from other scopes must not trigger their binding-history
        // lookups or contaminate availability for the requested scope.
        let (mut states, unrelated): (Vec<_>, Vec<_>) = states.into_values().partition(|state| {
            filter
                .account_id
                .as_ref()
                .is_none_or(|id| state.account_id.as_ref() == Some(id))
                && filter
                    .repository_id
                    .as_ref()
                    .is_none_or(|id| state.repository_id.as_ref() == Some(id))
                && filter.matches_worktree(state.worktree_key.as_deref())
                && filter
                    .thread_id
                    .as_ref()
                    .is_none_or(|id| state.thread_id.as_ref() == Some(id))
                && filter
                    .model
                    .as_ref()
                    .is_none_or(|id| state.model.as_ref() == Some(id))
                && filter
                    .thread_ids
                    .as_ref()
                    .is_none_or(|ids| state.thread_id.as_ref().is_some_and(|id| ids.contains(id)))
        });
        check()?;
        let work_assignment_coverage =
            crate::assign_work_dimensions(&reader.root, &mut states, &[]);
        let batched_operations = (large_selection || background) && canonical_operations;
        let fold_statistics = clustered.is_some() && chat && batched_operations;
        // Packed measurements stream through bounded block readers. Only
        // the fresh suffix needs one Parquet scan here. Both SQL fallback
        // and deferred details batch the complete selection below.
        let index_candidate = fold_statistics
            && !background
            && materialization.is_foreground()
            && uncorrected
            && complete_contributions
            && operation_files.len() <= MAX_PARQUET_FILES
            && {
                let packed = contribution_files
                    .partition_point(|file| crate::review_accelerator::is_clustered_file(file));
                contribution_files.len() - packed <= MAX_PARQUET_FILES
            };
        // Avoid spawning a parallel SQL pool only to tear it down immediately
        // for the indexed path. Its bulk reads are outside the SQL engine.
        if clustered.is_some() && chat && !background {
            execute(if index_candidate {
                "SET threads=1"
            } else {
                "SET threads=12"
            })?;
        }
        // The large canonical path already scoped the merged states. Retain
        // the complete tail for the other paths' latest-state selection.
        let replacements = if batched_operations && let Some(descriptor) = descriptor {
            selection::replacements(descriptor, &states)?
        } else {
            states.extend(unrelated);
            BTreeMap::new()
        };
        let tail_tables = tail::TailTables {
            connection: &connection,
            materialization,
            cancellation: background_cancellation.as_deref(),
        };
        // The worker has its own temporary schema. Use the ordinary-table
        // storage mode for its inputs within this private in-memory database.
        let operation_tables = tail::TailTables {
            materialization: if index_candidate {
                Materialization::Background
            } else {
                materialization
            },
            ..tail_tables
        };
        let operation_tail =
            operation_tables.write("journal_tail_operations", &operation_columns, &states)?;
        let classification_source = inputs.source(
            "classification_versions",
            &classification_files,
            &classification_columns,
        )?;
        let classification_tail = tail_tables.write(
            "journal_tail_classifications",
            &classification_columns,
            &classifications,
        )?;
        let needs_classification = !classification_files.is_empty() || !classifications.is_empty();
        let classifications = latest_classifications(&format!(
            "{classification_source} UNION ALL {classification_tail}"
        ));
        profile.stage("selected_classifications", || {
            let table = operation_tables.materialization.table();
            execute(&format!(
                "CREATE {table} selected_classifications AS {classifications}"
            ))
        })?;
        // Scope::select admits only bounded, single-dimension trees. Keep
        // their exact membership in the private database for both the
        // sibling's fresh rows and deferred detail queries in every window.
        let indexed_tree = filter
            .thread_ids
            .as_ref()
            .filter(|_| index_candidate && chat_scope.is_some());
        let predicate = if let Some(members) = indexed_tree.filter(|ids| ids.len() > 64) {
            profile.stage("scoped_threads", || {
                execute("CREATE TABLE selected_chat_threads (thread_id VARCHAR NOT NULL)")?;
                let mut writer = connection
                    .appender("selected_chat_threads")
                    .map_err(query_error)?;
                for id in members {
                    check()?;
                    writer
                        .append_row(duckdb::params![id])
                        .map_err(query_error)?;
                }
                writer.flush().map_err(query_error)?;
                Ok("r.thread_id IN (SELECT thread_id FROM selected_chat_threads)".to_owned())
            })?
        } else {
            dimension_predicate(filter)
        };
        // Identity fields are first-write immutable after a lifecycle accepts
        // them. Push only those fields before latest-state selection; interval
        // predicates stay after latest so an older open state cannot reappear.
        let operation_tail = format!("SELECT * FROM ({operation_tail}) AS r WHERE {predicate}");
        let operation_batch = |files: &[String], first_batch: bool| -> Result<String> {
            check()?;
            let operation_source = if canonical_operations {
                let prefix = files
                    .partition_point(|file| crate::review_accelerator::is_clustered_file(file));
                if prefix == 0 || prefix == files.len() {
                    parquet_source(&directory, files, &operation_columns)?
                } else {
                    let (runs, fresh) = files.split_at(prefix);
                    format!(
                        "{} UNION ALL {}",
                        parquet_source(&directory, runs, &operation_columns)?,
                        parquet_source(&directory, fresh, &operation_columns)?
                    )
                }
            } else {
                // Only the complete source can pick one latest version per ID.
                inputs.source("operation_versions", files, &operation_columns)?
            };
            let operation_source =
                format!("SELECT * FROM ({operation_source}) AS r WHERE {predicate}");
            let latest = if batched_operations {
                // A merged journal state supersedes its immutable address
                // regardless of the merged interval. No other partition
                // needs to join against the journal. Both single-column
                // bounds are safe Parquet filters, including a zero-length
                // operation exactly at the lower bound. Keep the exact
                // interval predicate below for both sources.
                let mut selected = format!(
                    "{operation_source} AND (started_at_ms IS NULL OR started_at_ms < {}) \
                     AND (ended_at_ms IS NULL OR ended_at_ms >= {})",
                    range.end_ms(),
                    range.start_ms()
                );
                // A clustered file can contain many original partitions.
                // Its first sequences are still globally unique, including
                // under ID reuse. Exclude all journal replacements there.
                let excluded = if clustered.is_some() {
                    replacements
                        .values()
                        .flatten()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                } else {
                    files
                        .iter()
                        .filter_map(|file| replacements.get(file.as_str()))
                        .flatten()
                        .map(u64::to_string)
                        .collect()
                };
                if !excluded.is_empty() {
                    selected.push_str(&format!(
                        " AND first_sequence NOT IN ({})",
                        excluded.join(",")
                    ));
                }
                if first_batch && !states.is_empty() {
                    selected.push_str(&format!(" UNION ALL {operation_tail}"));
                }
                selected
            } else if canonical_operations {
                if states.is_empty() {
                    operation_source
                } else {
                    // Tail states were merged once per explicit operation in Rust.
                    // Replace the immutable state before applying interval bounds.
                    let include_tail = if first_batch {
                        "UNION ALL SELECT * FROM tail_states"
                    } else {
                        ""
                    };
                    format!(
                        "WITH tail_states AS MATERIALIZED ({operation_tail}) \
                         SELECT r.* FROM ({operation_source}) r \
                         ANTI JOIN tail_states t USING(operation_id) \
                         {include_tail}"
                    )
                }
            } else {
                format!(
                    "SELECT * FROM ({operation_source} UNION ALL {operation_tail}) \
                     QUALIFY row_number() OVER (PARTITION BY operation_id ORDER BY source_sequence DESC) = 1"
                )
            };
            let classified = if needs_classification {
                "SELECT r.* EXCLUDE (phase, activity, classification), \
                        COALESCE(c.phase,r.phase) phase, COALESCE(c.activity,r.activity) activity, \
                        COALESCE(c.classification,r.classification) classification \
                 FROM latest r LEFT JOIN selected_classifications c USING (operation_id)"
            } else {
                "SELECT r.* EXCLUDE (phase, activity, classification), r.phase, r.activity, r.classification FROM latest r"
            };
            Ok(format!(
                "WITH latest AS NOT MATERIALIZED ({latest}) {classified} WHERE {predicate} AND (started_at_ms IS NULL OR started_at_ms < {}) \
                 AND (ended_at_ms IS NULL OR ended_at_ms > {} \
                      OR (started_at_ms = ended_at_ms AND ended_at_ms = {}))",
                range.end_ms(),
                range.start_ms(),
                range.start_ms()
            ))
        };
        let contribution_tail = operation_tables.write(
            "journal_tail_contributions",
            &contribution_columns,
            &contributions,
        )?;
        // Contribution dimensions and observation times are immutable after
        // first-write publication. Push the finite scope before record-id
        // deduplication so a repository read does not materialize unrelated
        // token rows from otherwise shared compacted runs.
        let scope = |source: &str| {
            format!(
                "SELECT * FROM ({source}) AS r WHERE {predicate} \
                 AND observed_at_ms >= {} AND observed_at_ms < {}",
                range.start_ms(),
                range.end_ms()
            )
        };
        let typed_batches =
            clustered.is_some() && (complete_contributions || weighted_contributions);
        let timeline = if index_candidate
            && let Some(scope) = chat_scope
            && let Some(selected) = clustered
            && let Some(descriptor) = descriptor
        {
            timeline::Timeline::select(
                selected,
                descriptor,
                &operation_files,
                scope,
                range,
                &replacements,
                &states,
            )
            .map(|timeline| (timeline, selected, descriptor))
        } else {
            None
        };
        let verify_ids = || {
            profile.stage("record_id_coverage", || {
                Ok(sources.exact_record_ids(reader, range))
            })
        };
        let mut compact_columns = contribution_columns.clone();
        compact_columns.retain(|(field, _)| {
            !matches!(
                *field,
                "source_sequence" | "tool" | "attempt_number" | "rework_of_operation_id"
            )
        });
        let clustered_batch = |files: &[String], first_batch: bool, input| {
            selection::clustered_batch(
                &directory,
                files,
                if input == selection::ClusterInput::Measurements {
                    &compact_columns
                } else {
                    &contribution_columns
                },
                (first_batch && !contributions.is_empty()).then_some(contribution_tail.as_str()),
                input,
                scope,
            )
        };
        // The packed reader can check its immutable blocks while the caller
        // verifies every record ID and counts the selected lifecycle rows.
        // Keep the entire canonical selection until both reads have joined.
        let mut evidence = None;
        let mut selected_record_count = None;
        let mut cluster_input = if uncorrected {
            selection::ClusterInput::Uncorrected
        } else {
            selection::ClusterInput::Captured
        };
        let (exact_record_ids, measurement_files) = if let Some(plan) = planned {
            selected_record_count = plan.record_count;
            (plan.exact_record_ids, plan.measurement_files)
        } else if let Some(selected) = clustered
            && uncorrected
            && complete_contributions
            && metadata_summary
            && (background || chat)
        {
            let verify = || -> Result<_> {
                if !verify_ids()? {
                    return Ok((false, None));
                }
                let count = profile.stage("scoped_record_count", || {
                    record_count::in_window(
                        reader,
                        range,
                        filter,
                        selected,
                        index_candidate.then_some((&connection, contribution_files.as_slice())),
                    )
                })?;
                Ok((true, count))
            };
            let pin = || {
                profile.stage("measurement_pins", || {
                    Ok(selected.measurement_files(&contribution_files))
                })
            };
            if let Some((timeline, _, descriptor)) = &timeline
                && selected.can_count_window(&contribution_files)
            {
                // Configure the pool before cloning. The worker sees only
                // committed tables in this request's private database.
                execute("SET preserve_insertion_order = false")?;
                let (exact, count, prepared) =
                    read_with_count(&connection, verify, |worker, admission| {
                        let Some(files) = pin()? else {
                            return Ok((None, Ok(None)));
                        };
                        let attempt =
                            timeline.reduce(reader, worker, selected, descriptor, &files, |tail| {
                                // Even with no raw append, a late exact lookup
                                // may reset the shared external file cache.
                                // Wait until the sibling's count scan is done.
                                profile.stage("measurement_admission", || admission.wait())?;
                                // The measurement SQL filters by the observed
                                // thread and time before linking any operations.
                                // Keep every candidate regardless of work IDs.
                                if tail.is_empty()
                                    && (contributions.is_empty()
                                        || indexed_tree.is_some_and(|members| {
                                            !contributions.iter().any(|row| {
                                                range.contains_millis(row.observed_at_ms)
                                                    && row
                                                        .thread_id
                                                        .as_ref()
                                                        .is_some_and(|id| members.contains(id))
                                            })
                                        }))
                                {
                                    return Ok(None);
                                }
                                let source = selection::raw_append(
                                    &directory,
                                    tail,
                                    &compact_columns,
                                    (!contributions.is_empty())
                                        .then_some(contribution_tail.as_str()),
                                )?;
                                Ok(Some(scope(&source)))
                            });
                        Ok((Some(files), attempt))
                    })?;
                execute("RESET preserve_insertion_order")?;
                selected_record_count = count;
                if let Some((files, attempt)) = prepared {
                    match attempt {
                        Ok(reduced) => evidence = reduced,
                        Err(error) => {
                            // Never log a database error containing a row or path.
                            tracing::debug!(kind = ?std::mem::discriminant(&error), "using canonical chat measurements");
                        }
                    }
                    (exact, files)
                } else {
                    (exact, None)
                }
            } else {
                let (exact, count) = verify()?;
                selected_record_count = count;
                (exact, if count.is_some() { pin()? } else { None })
            }
        } else {
            (verify_ids()?, None)
        };
        let indexed_preparation = index_candidate && exact_record_ids;
        if index_candidate && !exact_record_ids {
            execute("SET threads=12")?;
        }
        if let Some(files) = measurement_files {
            contribution_files = files;
            cluster_input = selection::ClusterInput::Measurements;
        }
        let batch_source = |files: &[String], first_batch: bool| -> Result<String> {
            if let Some(cancellation) = inputs.cancellation {
                cancellation.check_stage()?;
            }
            check()?;
            if typed_batches {
                return clustered_batch(files, first_batch, cluster_input);
            }
            let mut rows = if let Some(hourly) = &hourly_contribution_source {
                scope(hourly)
            } else if files.len() > crate::review_storage::MAX_PARQUET_FILES {
                // Incomplete projections must choose winners across *all*
                // fragments. Materialize in bounded statements before ranking.
                scope(&inputs.source("contribution_versions", files, &contribution_columns)?)
            } else {
                scope(&parquet_source(&directory, files, &contribution_columns)?)
            };
            if first_batch {
                rows.push_str(" UNION ALL ");
                rows.push_str(&scope(&contribution_tail));
            }
            Ok(rows)
        };
        // Prepriced immutable measurements have unique record IDs and can
        // supply a single lazy view. Preserve bounded batches for wider rows.
        let batches = if background
            && cluster_input == selection::ClusterInput::Measurements
            && contribution_files.len() <= crate::review_storage::MAX_PARQUET_FILES
        {
            vec![contribution_files.as_slice()]
        } else if typed_batches {
            crate::report_sources::cluster_batches(&contribution_files, filter)
        } else if background
            || large_selection && (complete_contributions || weighted_contributions)
        {
            parquet_batches(&reader.root, &contribution_files, check)?
        } else {
            vec![contribution_files.as_slice()]
        };
        let correction_source = inputs.source(
            "correction_versions",
            &reader.manifest.correction_files,
            CORRECTION_COLUMNS,
        )?;
        let correction_tail = tail_tables.write(
            "journal_tail_corrections",
            CORRECTION_COLUMNS,
            &reader.corrections,
        )?;
        let eligible = crate::reader_query::eligible_corrections(&reader.manifest);
        let mut complete_selection = complete_contributions && exact_record_ids;
        let mut repeated = false;
        // With exact IDs a narrow scope count suffices. Only older windows
        // require an independent uniqueness pass.
        if !complete_selection
            && (background
                || (complete_contributions || weighted_contributions)
                    && (finite_report || large_selection))
        {
            let scoped = profile.stage("contribution_keys", || {
                selection::select(
                    &connection,
                    &batches,
                    &batch_source,
                    weighted_contributions,
                    inputs.cancellation,
                )
            })?;
            complete_selection = scoped.unique;
            selected_record_count = Some(scoped.records);
            repeated = scoped.repeated;
        }
        let compressed_metrics = background
            || large_selection && (complete_selection || selected_record_count.is_some());
        let measurements = |source: String, first_batch: bool| {
            let facts = if repeated {
                selection::deduplicate(&source, first_batch)
            } else if complete_selection {
                source
            } else {
                format!(
                    "SELECT * FROM ({source}) \
                     QUALIFY row_number() OVER (PARTITION BY record_id ORDER BY source_sequence) = 1"
                )
            };
            let contributions = if uncorrected && large_selection && complete_contributions {
                // Immutable detail and the journal both use UBIGINT. Widen
                // after storage, in the facts view and cost aggregates.
                facts
            } else if uncorrected {
                selection::wide_tokens(&facts)
            } else {
                format!(
                    "WITH facts AS ({facts}), \
                     corrections AS (SELECT * FROM ({correction_source} UNION ALL {correction_tail}) \
                     WHERE {eligible} \
                     QUALIFY row_number() OVER (PARTITION BY id ORDER BY observed_at) = 1), \
                     deltas AS (SELECT record_id, SUM(input_tokens_delta) i, SUM(cached_input_tokens_delta) c, \
                               SUM(output_tokens_delta) o, SUM(reasoning_output_tokens_delta) r FROM corrections GROUP BY record_id) \
                     SELECT r.* EXCLUDE (input_tokens, cached_input_tokens, output_tokens, reasoning_output_tokens) \
                            REPLACE ({corrected_price} AS cost_provenance), \
                            r.input_tokens::HUGEINT + COALESCE(d.i,0) input_tokens, \
                            r.cached_input_tokens::HUGEINT + COALESCE(d.c,0) cached_input_tokens, \
                            r.output_tokens::HUGEINT + COALESCE(d.o,0) output_tokens, \
                            r.reasoning_output_tokens::HUGEINT + COALESCE(d.r,0) reasoning_output_tokens \
                     FROM facts r LEFT JOIN deltas d USING(record_id) WHERE {predicate}",
                    corrected_price = if typed_batches {
                        crate::cost_rollup::corrected_typed_provenance("r")
                    } else {
                        crate::cost_rollup::corrected_provenance("r")
                    },
                )
            };
            // Lifecycle-only events count towards the summary. All other report
            // queries consume only corrected token measurements and coverage gaps.
            if typed_batches && uncorrected {
                format!("SELECT * FROM ({contributions}) WHERE has_measurement")
            } else if selected_record_count.is_some() || compressed_metrics {
                let rows = format!(
                    "SELECT * FROM ({contributions}) WHERE {}",
                    crate::report_metrics::evidence_predicate(),
                );
                if compressed_metrics && !typed_batches {
                    crate::report_metrics::decode_metrics(&rows)
                } else {
                    rows
                }
            } else {
                contributions
            }
        };
        // Build both SQL sources while the pinned descriptor is available.
        // Timing needs every retired interval, even for a finite window.
        let rollups = inputs.source(
            "retained_operations",
            descriptor
                .as_ref()
                .map_or(&[][..], |value| value.operation_rollup_files.as_slice()),
            crate::review_aggregate::COLUMNS,
        )?;
        let retained =
            |range| crate::review_aggregate::retained_statistics_source(&rollups, range, filter);
        let retained_operation_statistics = retained(range);
        let lifetime_retained_operation_statistics = retained(TimeRange::all());
        let report_operations = "SELECT * FROM selected_operations";
        // Every report facet uses the same additive operation counters.
        // Fold the pruned thread slice only. A global group-by on arbitrary
        // work dimensions could exceed the background memory allowance.
        let operation_statistics = crate::review_aggregate::statistics_source(
            report_operations,
            &retained_operation_statistics,
            range,
            batched_operations,
            if fold_statistics {
                crate::review_aggregate::Statistics::Grouped
            } else {
                crate::review_aggregate::Statistics::Detail
            },
        );
        // On this path all winners are resolved before insertion. Pages
        // provide their own order, so inserts need not buffer batches to
        // restore Parquet input order. Leave correction processing unchanged.
        let stream_inserts = batched_operations && compressed_metrics && uncorrected;
        if stream_inserts {
            execute("SET preserve_insertion_order = false")?;
        }
        let complete_global = background
            && matches!(materialization, Materialization::Background)
            && batched_operations
            && range == TimeRange::all()
            && filter == &UsageFilter::default()
            && cluster_input == selection::ClusterInput::Measurements
            && reader.manifest.retired_review_operations == 0
            && descriptor.as_ref().is_some_and(|d| {
                d.retired_operation_rows == 0 && d.operation_rollup_files.is_empty()
            })
            && links::overlay_in_window(&states, range);
        // Keep one bounded Parquet scan lazy. A growing immutable prefix
        // need only buffer the excess runs, not rewrite the entire history
        // and switch every operation batch to disk. Oversized raw appends
        // still use the ordinary materialization path.
        let global_measurements = if complete_global {
            let packed = contribution_files
                .partition_point(|file| crate::review_accelerator::is_clustered_file(file));
            let (runs, fresh) = contribution_files.split_at(packed);
            (fresh.len() <= MAX_PARQUET_FILES).then(|| {
                let (published, extra) = runs.split_at(runs.len().min(MAX_PARQUET_FILES));
                (published, extra, fresh)
            })
        } else {
            None
        };
        let bounded_global = global_measurements.is_some();
        if background {
            // Avoid checkpointing the private tables. The attachment shares
            // this worker's buffer pool and spill directory.
            execute(if bounded_global {
                "ATTACH ':memory:' AS report_slice"
            } else {
                "CREATE SCHEMA report_slice"
            })?;
        }
        let measurement_batches = match &global_measurements {
            Some((published, _, _)) => std::slice::from_ref(published),
            None => batches.as_slice(),
        };
        let measurement_sources = || {
            let build = |(index, files): (usize, &[String])| {
                let Some((_, extra, fresh)) = global_measurements else {
                    return batch_source(files, index == 0);
                };
                if files.is_empty() {
                    return batch_source(fresh, /*first_batch*/ true);
                }
                if extra.is_empty() && fresh.is_empty() && contributions.is_empty() {
                    return batch_source(files, /*first_batch*/ true);
                }
                // Price the append and journal once. Copy additional
                // prepriced runs in ordinary bounded global scans, never
                // as multiple Parquet branches of the same lazy view.
                let mut buffered = Vec::new();
                if !fresh.is_empty() || !contributions.is_empty() {
                    buffered.push(fresh);
                }
                if !extra.is_empty() {
                    buffered.extend(crate::report_sources::cluster_batches(extra, filter));
                }
                for (i, group) in buffered.into_iter().enumerate() {
                    let write = if i == 0 {
                        "CREATE TABLE report_slice.fresh_measurements AS"
                    } else {
                        crate::duckdb_connection::reset_external_file_cache(&connection)?;
                        "INSERT INTO report_slice.fresh_measurements BY NAME"
                    };
                    let rows = batch_source(group, i == 0)?;
                    execute(&format!("{write} {rows}"))?;
                }
                let published = batch_source(files, /*first_batch*/ false)?;
                Ok(format!(
                    "{published} UNION ALL BY NAME SELECT * FROM report_slice.fresh_measurements"
                ))
            };
            measurement_batches.iter().copied().enumerate().map(build)
        };
        let prepare_contributions = || {
            profile.stage("selected_contributions", || {
                if cluster_input == selection::ClusterInput::Measurements {
                    // This path is restricted to complete, exact, uncorrected
                    // selections. The narrow sources and journal evidence are
                    // already valued against the same rate inputs.
                    selection::materialize_measurements(
                        &connection,
                        measurement_sources(),
                        inputs.cancellation,
                    )?;
                    return selected_record_count.ok_or_else(|| {
                        crate::review_state::invalid("missing complete measurement count")
                    });
                }
                selection::materialize_contributions(
                    if direct_metrics {
                        selection::MetricStorage::Direct
                    } else {
                        selection::MetricStorage::Compressed
                    },
                    &connection,
                    &batches,
                    selected_record_count,
                    batch_source,
                    measurements,
                    inputs.cancellation,
                )
            })
        };
        // Materializing only the selected indexed slice avoids repeating Parquet
        // reads for the small aggregate and detail queries that form one report.
        let mut prepared_records = None;
        let mut deferred = None;
        let operation_details = if indexed_preparation {
            let operations = operation_batch(&operation_files, /*first_batch*/ true)?;
            let scoped = format!(
                "SELECT first_sequence,{} FROM ({operations})",
                selection::OPERATION_FACTS
            );
            let materialize = |worker: &Connection| {
                worker
                    .execute_batch(&format!(
                        "CREATE TABLE report_slice.scoped_operations AS {scoped}"
                    ))
                    .map_err(query_error)
            };
            let root = &reader.root;
            let records = if evidence.is_some() {
                deferred = Some(measurement_sources().collect::<Result<Vec<_>>>()?);
                selected_record_count
                    .ok_or_else(|| crate::review_state::invalid("missing selected record count"))?
            } else {
                execute("SET threads=12")?;
                // Only a completed packed reduction has checked every
                // measurement against out-of-window journal identities.
                let timeline = timeline.filter(|(plan, _, _)| !plan.requires_packed_links());
                let scan = |worker: &Connection| {
                    crate::report::ReportProfile::preparation().stage("selected_operations", || {
                        if let Some((timeline, _, _)) = &timeline {
                            return timeline
                                .scan(root, worker, /*selected*/ None, /*expected*/ 0)
                                .map(Some);
                        }
                        materialize(worker)?;
                        Ok(None)
                    })
                };
                // Resetting the shared file cache between SQL batches must
                // never overlap a second scan on a sibling connection.
                let (records, scanned) = if batches.len() == 1 {
                    crate::read_cancel::parallel(&connection, prepare_contributions, scan)?
                } else {
                    (prepare_contributions()?, scan(&connection)?)
                };
                if let Some(scan) = scanned
                    && let Some((_, selected, descriptor)) = &timeline
                {
                    evidence = profile.stage("timeline_links", || {
                        scan.resolve(&connection, root, selected, descriptor)
                    })?;
                    if evidence.is_none() {
                        profile.stage("timeline_fallback", || materialize(&connection))?;
                    }
                }
                records
            };
            if evidence.is_some() {
                // All normal facets use the captured evidence. Exceptional
                // bindings still see the complete, corrected operation set.
                execute(&format!("CREATE TEMP VIEW selected_operations AS {scoped}"))?;
            } else {
                execute(
                    "CREATE VIEW selected_operations AS SELECT * FROM report_slice.scoped_operations",
                )?;
            }
            prepared_records = Some(records);
            vec![operations]
        } else if clustered.is_some() && batched_operations {
            let groups = crate::report_sources::cluster_batches(&operation_files, filter);
            profile.stage("selected_operations", || {
                selection::materialize_clustered_operations(
                    &connection,
                    &groups,
                    materialization,
                    if bounded_global {
                        selection::OperationWrites::CompressedMemory
                    } else if complete_global {
                        selection::OperationWrites::Batched
                    } else {
                        selection::OperationWrites::Individual
                    },
                    operation_batch,
                    execute,
                )
            })?
        } else if background && batched_operations {
            profile.stage("selected_operations", || {
                // Compressed partitions can be small on disk but contain
                // many operations. Bound both rows and metadata per scan.
                let mut groups = Vec::<&[String]>::new();
                for chunk in operation_files.chunks(selection::MAX_OPERATION_FILES) {
                    groups.extend(parquet_batches(&reader.root, chunk, check)?);
                }
                if groups.is_empty() {
                    groups.push(&[]);
                }
                inputs.materialize("selected_operations", &groups, |files, first| {
                    let rows = operation_batch(files, first)?;
                    Ok(format!(
                        "SELECT {} FROM ({rows})",
                        selection::OPERATION_FACTS
                    ))
                })
            })?;
            vec!["SELECT * FROM selected_operations".into()]
        } else if batched_operations {
            // Keep the full-detail projection lazy, with a separate bounded
            // statement per group. Only the first group owns the journal tail.
            let groups = parquet_batches(&reader.root, &operation_files, check)?;
            let operations = groups
                .into_iter()
                .enumerate()
                .map(|(index, files)| operation_batch(files, index == 0))
                .collect::<Result<Vec<_>>>()?;
            profile.stage("selected_operations", || {
                selection::materialize_operations(
                    &connection,
                    &operation_files,
                    descriptor.as_deref(),
                    states.len(),
                    operation_batch,
                )
            })?;
            operations
        } else {
            let operations = operation_batch(&operation_files, /*first_batch*/ true)?;
            execute(&format!(
                "CREATE {table} selected_operations AS {operations}"
            ))?;
            vec!["SELECT * FROM selected_operations".into()]
        };
        // Detail-only statistics read the already selected operation table.
        // Keep immutable rollups materialized for reuse across report facets.
        let statistics = if !fold_statistics
            && (clustered.is_some() || materialization.is_foreground())
            && descriptor
                .as_ref()
                .is_none_or(|value| value.operation_rollup_files.is_empty())
        {
            "TEMP VIEW"
        } else {
            operation_tables.materialization.table()
        };
        let stats_sql =
            format!("CREATE {statistics} selected_operation_statistics AS {operation_statistics}");
        if !indexed_preparation {
            profile.stage("selected_operation_statistics", || execute(&stats_sql))?;
        }
        if compressed_metrics {
            selected_record_count = Some(match prepared_records {
                Some(records) => records,
                None => prepare_contributions()?,
            });
        } else {
            let source = batch_source(&contribution_files, /*first_batch*/ true)?;
            let mut rows = measurements(source, /*first_batch*/ true);
            if finite_report {
                let columns = selection::contribution_columns(
                    &connection,
                    &rows,
                    states.iter().any(|state| state.response_id.is_some()),
                )?;
                rows = format!("SELECT {columns} FROM ({rows})");
            }
            execute(&format!("CREATE {table} selected_contributions AS {rows}"))?;
        }
        if stream_inserts {
            execute("RESET preserve_insertion_order")?;
        }
        // Late tokens can name an operation outside the operation-time slice.
        // Resolve only those explicit IDs through the immutable exact index;
        // provider-only response IDs never trigger a canonical history scan.
        if let Some(timeline) = &mut evidence
            && !timeline.late_operations.is_empty()
        {
            // Deferred explicit bindings must see the same work-only
            // addresses as the packed reduction, including response conflicts.
            let rows = std::mem::take(&mut timeline.late_operations);
            tail_tables.write("work_operation_lookup", &operation_columns, &rows)?;
        } else {
            execute(&format!(
                "CREATE {table} work_operation_lookup AS {}",
                empty_source(&operation_columns)
            ))?;
        }
        let links = if evidence.is_some() {
            selection::Links {
                operations: report_operations.to_owned(),
                needs_lookup: false,
            }
        } else if compressed_metrics {
            profile.stage("operation_link_selection", || {
                selection::linked_operations((!complete_global).then_some(&connection))
            })?
        } else {
            selection::Links {
                operations: "SELECT * FROM selected_operations".into(),
                needs_lookup: true,
            }
        };
        let links_covered = if links.needs_lookup
            && let Some(descriptor) = descriptor
        {
            check()?;
            profile.stage("work_operation_lookup", || {
                work_lookup::populate(
                    &reader.root,
                    descriptor,
                    clustered.as_ref(),
                    &connection,
                    materialization,
                    batched_operations.then(|| {
                        states
                            .iter()
                            .filter(|state| state.first_sequence > descriptor.watermark.sequence)
                            .count()
                    }),
                    background_cancellation.as_deref(),
                )
            })?
        } else {
            false
        };
        check()?;
        // The lookup contains exactly one row per requested ID missing from
        // selected_operations. Only a journal overlay can duplicate these IDs.
        // Batched canonical operations already have a single winner. Only
        // the general journal merge below still orders by source sequence.
        let names = if batched_operations {
            "operation_id,response_id,work_native_project_id,workstream_id,work_outcome_id"
        } else {
            "operation_id,source_sequence,response_id,work_native_project_id,workstream_id,work_outcome_id"
        };
        let work_source = |selected: &str| {
            let work_operations = format!(
                "SELECT {names} FROM ({selected}) UNION ALL \
                 SELECT {names} FROM work_operation_lookup"
            );
            if states.is_empty() {
                work_operations
            } else if batched_operations {
                // Both inputs are unique by operation ID. The journal always
                // wins, including late token links outside the clipped interval.
                // Preserve all response collisions without a full history sort.
                format!(
                    "WITH overlay_operations AS MATERIALIZED (SELECT {names} FROM ({operation_tail})) \
                     SELECT o.* FROM ({work_operations}) o ANTI JOIN overlay_operations USING (operation_id) \
                     UNION ALL SELECT * FROM overlay_operations"
                )
            } else {
                format!(
                    "SELECT * FROM ({work_operations} UNION ALL SELECT {names} FROM ({operation_tail})) \
                     QUALIFY row_number() OVER (PARTITION BY operation_id ORDER BY source_sequence DESC)=1"
                )
            }
        };
        let work_operations = work_source(&links.operations);
        if compressed_metrics && evidence.is_none() {
            let resolve = || {
                profile.stage("resolved_token_links", || {
                    execute(&links::projection(
                        &links.operations,
                        names,
                        (states.is_empty()
                            || links_covered
                            || (batched_operations && links::overlay_in_window(&states, range)))
                        .then_some(&connection),
                        &work_source("SELECT * FROM token_operations"),
                        // The extra sequence join fits a pruned chat. At
                        // global scale its second operation hash table
                        // can force the join to spill to disk.
                        if indexed_preparation {
                            links::OperationKeys::FirstSequence
                        } else {
                            links::OperationKeys::Identifiers
                        },
                    )?)?;
                    check()?;
                    links::check_cardinality(&connection)
                })
            };
            if indexed_preparation {
                // Both statements only read the committed, scoped operations.
                // The sibling publishes the grouped counts as an ordinary
                // table in this request's private in-memory database.
                crate::read_cancel::parallel(&connection, resolve, |worker| {
                    crate::report::ReportProfile::preparation()
                        .stage("selected_operation_statistics", || {
                            worker.execute_batch(&stats_sql).map_err(query_error)
                        })
                })?;
            } else {
                resolve()?;
            }
        }
        // Only reusable queries need to prove that review observations
        // can replace raw summary totals. Reviews use exact_token_window
        // independently, including for partially retained intervals.
        let complete_observations = !background
            && !matches!(materialization, Materialization::StandaloneReview)
            && complete_selection
            && reader.manifest.unapplied_retention_records == 0
            && reader.manifest.unapplied_retention_corrections == 0
            && ((reader.manifest.retired_observations == 0 && !weighted_contributions)
                || (uncorrected
                    && selection::covers_rollups(
                        &connection,
                        reader,
                        range,
                        &predicate,
                        weighted_contributions,
                    )?));
        // A packed chat keeps its groups in Rust. Keep the equivalent
        // source over the pinned detail available to explicit SQL readers.
        let operation_statistics = if evidence.as_ref().is_some_and(|e| e.facets.is_some()) {
            operation_statistics
        } else {
            "SELECT * FROM selected_operation_statistics".into()
        };
        Ok(Self {
            _registration: registration,
            _background_registration: background_registration,
            connection,
            _inputs: sources.clustered,
            background_cancellation,
            operations: report_operations.into(),
            activity_operations: links.operations,
            operation_details,
            timeline: evidence,
            deferred,
            loaded: OnceLock::new(),
            operation_statistics,
            retained_operation_statistics,
            lifetime_retained_operation_statistics,
            contributions: "SELECT * FROM selected_contributions".into(),
            compressed_metrics,
            parallel_read: fold_statistics && compressed_metrics && !background,
            #[cfg(test)]
            contribution_batch_count: batches.len(),
            work_operations,
            complete_from_sequence,
            work_assignment_coverage,
            default_outcome_timings: OnceLock::new(),
            default_work_effort: OnceLock::new(),
            complete_observations,
            selected_record_count,
        })
    }

    pub(crate) fn chat_facets(&self) -> Option<&chat_facets::Facets> {
        self.timeline.as_ref()?.facets.as_ref()
    }

    /// The common report has additive operation and token facets. Requests
    /// overriding individual operations need their pinned measurement rows.
    pub(crate) fn ensure_token_detail(&self) -> Result<()> {
        let Some(sources) = self
            .deferred
            .as_ref()
            .filter(|_| self.loaded.get().is_none())
        else {
            return Ok(());
        };
        crate::read_cancel::check()?;
        let db = &self.connection;
        db.execute_batch("SET threads=12").map_err(query_error)?;
        selection::materialize_measurements(
            db,
            sources.iter().cloned().map(Ok),
            /*cancellation*/ None,
        )?;
        db.execute_batch(&links::projection(
            &self.activity_operations,
            "operation_id,response_id,work_native_project_id,workstream_id,work_outcome_id",
            Some(db),
            &self.work_operations,
            links::OperationKeys::FirstSequence,
        )?)
        .map_err(query_error)?;
        links::check_cardinality(db)?;
        let _ = self.loaded.set(());
        Ok(())
    }

    /// Corrected live and retained token effort, linked only to captured work.
    pub(crate) fn work_contributions(&self) -> String {
        self.with_work_links(&self.contributions)
    }

    pub(crate) fn with_work_links(&self, source: &str) -> String {
        crate::review_aggregate::work_contribution_source(source, &self.work_operations)
    }
}

pub(crate) fn dimension_predicate(filter: &UsageFilter) -> String {
    let mut predicates = Vec::new();
    for (column, value) in [
        ("account_id", &filter.account_id),
        ("repository_id", &filter.repository_id),
        ("thread_id", &filter.thread_id),
        ("model", &filter.model),
    ] {
        if let Some(value) = value {
            predicates.push(format!("r.{column} = {}", quoted(value)));
        }
    }
    if let Some(threads) = &filter.thread_ids {
        predicates.push(if threads.is_empty() {
            "false".into()
        } else {
            format!(
                "r.thread_id IN ({})",
                threads
                    .iter()
                    .map(|id| quoted(id))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        });
    }
    if let Some(keys) = &filter.worktree_keys {
        let keys = keys
            .iter()
            .map(|key| quoted(key))
            .collect::<Vec<_>>()
            .join(", ");
        predicates.push(match (keys.is_empty(), filter.includes_unassigned()) {
            (true, true) => "r.worktree_key IS NULL".into(),
            (true, false) => "false".into(),
            (false, true) => format!("(r.worktree_key IN ({keys}) OR r.worktree_key IS NULL)"),
            (false, false) => format!("r.worktree_key IN ({keys})"),
        });
    } else if !filter.includes_unassigned() {
        predicates.push("r.worktree_key IS NOT NULL".into());
    }
    if predicates.is_empty() {
        "true".into()
    } else {
        predicates.join(" AND ")
    }
}

fn latest_classifications(source: &str) -> String {
    format!(
        "SELECT * FROM ({source}) \
         QUALIFY row_number() OVER (PARTITION BY operation_id ORDER BY source_sequence DESC) = 1"
    )
}

pub(crate) fn sql_columns(
    columns: &'static [(&str, DataType)],
) -> Vec<(&'static str, &'static str)> {
    columns
        .iter()
        .map(|(name, kind)| {
            (
                *name,
                match kind {
                    DataType::Utf8 => "VARCHAR",
                    DataType::Int64 => "BIGINT",
                    DataType::UInt64 => "UBIGINT",
                    DataType::Boolean => "BOOLEAN",
                    _ => unreachable!("review schema uses primitive scalar types"),
                },
            )
        })
        .collect()
}

pub(crate) fn canonical_tail<'a>(
    reader: &'a UsageReader,
    _connection: &Connection,
) -> Result<Vec<&'a crate::UsageRecord>> {
    // Opening the reader has already reconciled this bounded tail against the
    // immutable exact-ID index. Reuse that result across every report action.
    let mut tail = reader.records.iter().collect::<Vec<_>>();
    tail.sort_by_key(|row| reader.record_sequences[&row.id]);
    Ok(tail)
}
