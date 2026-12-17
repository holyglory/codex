//! Bounded-tail review queries over a pinned operation projection.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::OnceLock;

use arrow_schema::DataType;
use duckdb::Connection;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::duckdb_connection::ReadBudget;
use crate::reader_query::CORRECTION_COLUMNS;
use crate::reader_query::RECORD_COLUMNS;
use crate::reader_query::empty_source;
use crate::reader_query::matching_files;
use crate::reader_query::milliseconds_expression;
use crate::reader_query::parquet_source;
use crate::reader_query::query_error;
use crate::reader_query::quoted;
use crate::review_index::select_review_contribution_files;
use crate::review_index::select_review_files;
use crate::review_projection::load_review_operations_checked;
use crate::review_projection::load_review_projection_shared as load_review_projection;
use crate::review_state::ReviewClassification;
use crate::review_state::ReviewContribution;
use crate::review_state::ReviewOperation;
use crate::review_state::lifecycle;
use crate::review_storage::CLASSIFICATION_COLUMNS;
use crate::review_storage::CONTRIBUTION_COLUMNS;
use crate::review_storage::OPERATION_COLUMNS;
use crate::review_storage::parquet_batches;

#[path = "report_batches.rs"]
mod batches;
#[path = "report_selection.rs"]
mod selection;
#[cfg(test)]
pub(crate) use selection::operation_batch_size;
#[path = "report_tail.rs"]
mod tail;
#[path = "report_work_lookup.rs"]
mod work_lookup;

#[derive(Clone, Copy)]
pub(crate) enum Materialization {
    Foreground,
    Background,
}

impl Materialization {
    pub(crate) fn table(self) -> &'static str {
        match self {
            Self::Foreground => "TEMP TABLE",
            Self::Background => "TABLE",
        }
    }
}

pub(crate) struct ReportQuery {
    pub(crate) connection: Connection,
    pub(crate) large_selection: bool,
    pub(crate) materialization: Materialization,
    pub(crate) background_cancellation:
        Option<std::sync::Arc<crate::global_review_cancel::GlobalReviewCancellation>>,
    pub(crate) operations: String,
    pub(crate) activity_operations: String,
    pub(crate) operation_details: String,
    pub(crate) operation_statistics: String,
    pub(crate) retained_operation_statistics: String,
    pub(crate) lifetime_retained_operation_statistics: String,
    pub(crate) contributions: String,
    pub(crate) compressed_metrics: bool,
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
}

impl ReportQuery {
    pub(crate) fn new(
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Result<Self> {
        let connection = crate::duckdb_connection::open_read_in_memory(ReadBudget::Report)
            .map_err(query_error)?;
        Self::with_connection(
            reader,
            range,
            filter,
            connection,
            Materialization::Foreground,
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
        let check = || {
            background_cancellation.as_deref().map_or(
                Ok(()),
                crate::global_review_cancel::GlobalReviewCancellation::check,
            )
        };
        let execute = |sql: &str| {
            let stage = || connection.execute_batch(sql).map_err(query_error);
            match background_cancellation.as_deref() {
                Some(cancellation) => cancellation.run_stage(stage),
                None => stage(),
            }
        };
        check()?;
        let table = materialization.table();
        let inputs = batches::Inputs {
            connection: &connection,
            root: &reader.root,
            cancellation: background_cancellation.as_deref(),
        };
        let background = inputs.cancellation.is_some();
        let finite_report =
            range != TimeRange::all() && matches!(materialization, Materialization::Foreground);
        let large_selection = finite_report
            && reader.manifest.retired_observations != 0
            && reader.manifest.watermark > crate::review_state::REVIEW_PARTITION_SIZE;
        if large_selection || background {
            // Both paths retain the selected facts. Release file buffers
            // between batches, including during a long background build.
            execute("SET enable_external_file_cache = false")?;
        }
        if background {
            execute("CREATE SCHEMA report_slice")?;
        } else if large_selection {
            execute("ATTACH ':memory:' AS report_slice (COMPRESS)")?;
        }
        let profile = crate::report::ReportProfile::preparation();
        let descriptor = profile.stage("review_projection", || {
            load_review_projection(&reader.root, &reader.manifest)
        })?;
        let directory = reader.root.join("segments");
        let operation_columns = sql_columns(OPERATION_COLUMNS);
        let contribution_columns = sql_columns(CONTRIBUTION_COLUMNS);
        let classification_columns = sql_columns(CLASSIFICATION_COLUMNS);
        let mut operation_files = Vec::new();
        let mut contribution_files = Vec::new();
        let mut classification_files = Vec::new();
        let uncorrected =
            reader.manifest.correction_files.is_empty() && reader.corrections.is_empty();
        let hourly_contribution_source = if uncorrected
            && reader.manifest.review_retention_cutoff_at_ms.is_none()
            && !crate::review_compaction::has_index(&reader.root)
        {
            check()?;
            hourly_contribution_source(&connection, reader, range, filter)?
        } else {
            None
        };
        let mut complete_from_sequence = reader.manifest.watermark.saturating_add(1);
        if let Some(descriptor) = &descriptor {
            complete_from_sequence = descriptor.complete_from_sequence;
            check()?;
            operation_files = profile.stage("operation_selection", || {
                select_review_files(&reader.root, descriptor, range, filter)
            })?;
            if hourly_contribution_source.is_none() {
                check()?;
                contribution_files = profile.stage("review_contribution_selection", || {
                    select_review_contribution_files(&reader.root, descriptor, range, filter)
                })?;
                contribution_files.extend(descriptor.contribution_rollup_files.iter().cloned());
            }
            classification_files.clone_from(&descriptor.classification_files);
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
        // Even when older raw detail has retired, the exact ID index keeps
        // every observation at or after the admission cutoff. An older copy
        // of a reused ID is outside this scope before duplicate selection.
        let exact_record_ids = reader.manifest.retired_observations == 0
            || reader
                .manifest
                .raw_admission_cutoff_at_ms
                .is_some_and(|cutoff| range.start_ms() >= cutoff);
        let complete_contributions = reader.manifest.retired_review_contributions == 0
            && descriptor.as_ref().is_some_and(|value| {
                value.complete_from_sequence == 1
                    && value.retired_contribution_rows == 0
                    && value.contribution_rollup_files.is_empty()
            });
        let weighted_contributions = descriptor.as_ref().is_some_and(|value| {
            value.complete_from_sequence == 1
                && value.retired_contribution_rows > 0
                && value.retired_contribution_rows == reader.manifest.retired_review_contributions
                && !value.contribution_rollup_files.is_empty()
        });
        check()?;
        let tail = canonical_tail(reader, &connection)?;
        let operation_ids = tail
            .iter()
            .filter(|row| lifecycle(row).is_some())
            .filter_map(|row| row.operation_id.clone())
            .collect::<BTreeSet<_>>();
        let mut states = if let Some(descriptor) = &descriptor {
            check()?;
            load_review_operations_checked(
                &reader.root,
                descriptor,
                &operation_ids,
                &connection,
                check,
            )?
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
        // The large canonical path already scoped the merged states. Retain
        // the complete tail for the other paths' latest-state selection.
        let replacements = if batched_operations && let Some(descriptor) = &descriptor {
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
        let operation_tail =
            tail_tables.write("journal_tail_operations", &operation_columns, &states)?;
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
        let classifications = format!(
            "SELECT * FROM ({classification_source} UNION ALL {classification_tail}) \
             QUALIFY row_number() OVER (PARTITION BY operation_id ORDER BY source_sequence DESC) = 1"
        );
        profile.stage("selected_classifications", || {
            execute(&format!(
                "CREATE {table} selected_classifications AS {classifications}"
            ))
        })?;
        let predicate = dimension_predicate(filter);
        // Identity fields are first-write immutable after a lifecycle accepts
        // them. Push only those fields before latest-state selection; interval
        // predicates stay after latest so an older open state cannot reappear.
        let operation_tail = format!("SELECT * FROM ({operation_tail}) AS r WHERE {predicate}");
        let operation_batch = |files: &[String], first_batch: bool| -> Result<String> {
            let operation_source = if canonical_operations {
                parquet_source(&directory, files, &operation_columns)?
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
                let excluded = files
                    .iter()
                    .filter_map(|file| replacements.get(file.as_str()))
                    .flatten()
                    .map(u64::to_string)
                    .collect::<Vec<_>>();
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
            Ok(format!(
                "WITH latest AS ({latest}) \
                 SELECT r.* EXCLUDE (phase, activity, classification), \
                        COALESCE(c.phase,r.phase) phase, COALESCE(c.activity,r.activity) activity, \
                        COALESCE(c.classification,r.classification) classification \
                 FROM latest r LEFT JOIN selected_classifications c USING (operation_id) \
                 WHERE {predicate} AND (started_at_ms IS NULL OR started_at_ms < {}) \
                 AND (ended_at_ms IS NULL OR ended_at_ms > {} \
                      OR (started_at_ms = ended_at_ms AND ended_at_ms = {}))",
                range.end_ms(),
                range.start_ms(),
                range.start_ms()
            ))
        };
        let contribution_tail = tail_tables.write(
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
        let contribution_tail = scope(&contribution_tail);
        let batch_source = |files: &[String], first_batch: bool| -> Result<String> {
            if let Some(cancellation) = inputs.cancellation {
                cancellation.check_stage()?;
            }
            let mut rows = if let Some(hourly) = &hourly_contribution_source {
                scope(hourly)
            } else {
                scope(&parquet_source(&directory, files, &contribution_columns)?)
            };
            if first_batch {
                rows.push_str(" UNION ALL ");
                rows.push_str(&contribution_tail);
            }
            Ok(rows)
        };
        let batches = if background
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
        let mut selected_record_count = None;
        let mut complete_selection = complete_contributions && exact_record_ids;
        let mut repeated = false;
        // With exact IDs a narrow scope count suffices. Only older windows
        // require an independent uniqueness pass.
        if !complete_selection
            && (background || (complete_contributions || weighted_contributions) && finite_report)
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
                    corrected_price = crate::cost_rollup::corrected_provenance("r"),
                )
            };
            // Lifecycle-only events count towards the summary. All other report
            // queries consume only corrected token measurements and coverage gaps.
            if selected_record_count.is_some() || compressed_metrics {
                format!(
                    "SELECT * FROM ({contributions}) WHERE ({}) OR event='coverage_gap' \
                     OR missing_observations IS NOT NULL OR missing_observations_sum IS NOT NULL",
                    crate::review_aggregate::TOKEN_PREDICATE,
                )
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
        let operation_statistics = crate::review_aggregate::statistics_source(
            "SELECT * FROM selected_operations",
            &retained_operation_statistics,
            range,
            batched_operations,
        );
        // On this path all winners are resolved before insertion. Pages
        // provide their own order, so inserts need not buffer batches to
        // restore Parquet input order. Leave correction processing unchanged.
        let stream_inserts = batched_operations && compressed_metrics && uncorrected;
        if stream_inserts {
            execute("SET preserve_insertion_order = false")?;
        }
        // Materializing only the selected indexed slice avoids repeating Parquet
        // reads for the small aggregate and detail queries that form one report.
        let operation_details = if background && batched_operations {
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
            "SELECT * FROM selected_operations".into()
        } else if batched_operations {
            let operations = operation_batch(&operation_files, /*first_batch*/ true)?;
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
            "SELECT * FROM selected_operations".into()
        };
        // Detail-only statistics read the already selected operation table.
        // Keep immutable rollups materialized for reuse across report facets.
        let statistics = if matches!(materialization, Materialization::Foreground)
            && descriptor
                .as_ref()
                .is_none_or(|value| value.operation_rollup_files.is_empty())
        {
            "TEMP VIEW"
        } else {
            table
        };
        profile.stage("selected_operation_statistics", || {
            execute(&format!(
                "CREATE {statistics} selected_operation_statistics AS {operation_statistics}"
            ))
        })?;
        if compressed_metrics {
            selected_record_count = Some(profile.stage("selected_contributions", || {
                selection::materialize_contributions(
                    &connection,
                    &batches,
                    selected_record_count,
                    batch_source,
                    measurements,
                    inputs.cancellation,
                )
            })?);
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
        execute(&format!(
            "CREATE {table} work_operation_lookup AS {}",
            empty_source(&operation_columns)
        ))?;
        let links = if compressed_metrics && !background {
            profile.stage("operation_link_selection", || {
                selection::linked_operations(&connection)
            })?
        } else {
            selection::Links {
                operations: "SELECT * FROM selected_operations".into(),
                needs_lookup: true,
            }
        };
        if links.needs_lookup
            && let Some(descriptor) = &descriptor
        {
            check()?;
            profile.stage("work_operation_lookup", || {
                work_lookup::populate(
                    &reader.root,
                    descriptor,
                    &connection,
                    materialization,
                    background_cancellation.as_deref(),
                )
            })?;
        }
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
        let work_operations = format!(
            "SELECT {names} FROM ({}) UNION ALL \
             SELECT {names} FROM work_operation_lookup",
            links.operations
        );
        let work_operations = if states.is_empty() {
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
        };
        // Only a foreground summary can substitute review observations for
        // the raw summary. A background review never opens raw token rollups.
        let complete_observations = !background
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
        Ok(Self {
            connection,
            large_selection,
            materialization,
            background_cancellation,
            operations: "SELECT * FROM selected_operations".into(),
            activity_operations: links.operations,
            operation_details,
            operation_statistics: "SELECT * FROM selected_operation_statistics".into(),
            retained_operation_statistics,
            lifetime_retained_operation_statistics,
            contributions: "SELECT * FROM selected_contributions".into(),
            compressed_metrics,
            #[cfg(test)]
            contribution_batch_count: batches.len(),
            work_operations,
            complete_from_sequence,
            work_assignment_coverage,
            default_outcome_timings: OnceLock::new(),
            complete_observations,
            selected_record_count,
        })
    }

    /// Corrected live and retained token effort, linked only to captured work.
    pub(crate) fn work_contributions(&self) -> String {
        self.with_work_links(&self.contributions)
    }

    pub(crate) fn with_work_links(&self, source: &str) -> String {
        crate::review_aggregate::work_contribution_source(source, &self.work_operations)
    }
}

/// Read finite dimension contributions from the hourly membership index. The
/// immutable review contribution fragments are intentionally append-only and
/// broad, so scanning them for one repository would decode the full history.
/// Hourly segments retain the same facts with a much narrower file set.
fn hourly_contribution_source(
    connection: &Connection,
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
) -> Result<Option<String>> {
    if range == TimeRange::all()
        || filter.model.is_some()
        || filter.account_id.is_none()
            && filter.repository_id.is_none()
            && filter.thread_id.is_none()
            && filter.thread_ids.is_none()
        || reader.manifest.membership_files.is_empty() && reader.manifest.membership_file.is_none()
    {
        return Ok(None);
    }
    let files = matching_files(connection, reader, range, filter)?;
    if files.is_empty() {
        return Ok(Some(crate::reader_query::empty_source(&sql_columns(
            CONTRIBUTION_COLUMNS,
        ))));
    }
    let source = parquet_source(&reader.root.join("segments"), &files, RECORD_COLUMNS)?;
    let predicate = raw_dimension_predicate(filter);
    let observed_at_ms = milliseconds_expression("observed_at");
    let fields = [
        "id AS record_id".into(),
        format!("row_number() OVER (ORDER BY {observed_at_ms}, id)::UBIGINT AS source_sequence"),
        format!("{observed_at_ms} AS observed_at_ms"),
        "operation_id".into(),
        "response_id".into(),
        "account_id".into(),
        "thread_id".into(),
        "repository_id".into(),
        "model".into(),
        "tool".into(),
        "event".into(),
        "coverage".into(),
        "phase".into(),
        "activity".into(),
        "classification".into(),
        "input_tokens".into(),
        "cached_input_tokens".into(),
        "output_tokens".into(),
        "reasoning_output_tokens".into(),
        "provider_total_tokens".into(),
        "cache_write_input_tokens".into(),
        "missing_observations".into(),
        "NULL::UBIGINT observation_count".into(),
        "NULL::UBIGINT provider_total_unknowns".into(),
        "NULL::UBIGINT cache_write_unknowns".into(),
        "NULL::UBIGINT missing_observations_sum".into(),
        "attempt_number".into(),
        "rework_of_operation_id".into(),
        "NULL::VARCHAR work_native_project_id".into(),
        "NULL::VARCHAR workstream_id".into(),
        "NULL::VARCHAR work_outcome_id".into(),
        "context_size".into(),
        "cost_provenance".into(),
        "actual_billing_micros".into(),
    ]
    .join(", ");
    Ok(Some(format!(
        "SELECT * FROM (SELECT {fields} FROM ({source}) AS r WHERE {predicate}) AS facts \
         QUALIFY row_number() OVER (PARTITION BY record_id ORDER BY source_sequence) = 1"
    )))
}

fn raw_dimension_predicate(filter: &UsageFilter) -> String {
    let mut predicates = Vec::new();
    for (column, value) in [
        ("account_id", &filter.account_id),
        ("repository_id", &filter.repository_id),
        ("thread_id", &filter.thread_id),
    ] {
        if let Some(value) = value {
            predicates.push(format!("{column} = {}", quoted(value)));
        }
    }
    if let Some(threads) = &filter.thread_ids {
        predicates.push(if threads.is_empty() {
            "false".into()
        } else {
            format!(
                "thread_id IN ({})",
                threads
                    .iter()
                    .map(|id| quoted(id))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        });
    }
    if predicates.is_empty() {
        "true".into()
    } else {
        predicates.join(" AND ")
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
    if predicates.is_empty() {
        "true".into()
    } else {
        predicates.join(" AND ")
    }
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
