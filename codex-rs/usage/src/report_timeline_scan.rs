//! Stream one pinned chat's immutable operations without materializing the
//! expanded timeline. Journal replacements suppress their original address
//! even when the merged state falls outside this window.
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::io::Seek;
use std::path::Path;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayAccessor;
use arrow_array::BooleanArray;
use arrow_array::Int64Array;
use arrow_array::ListArray;
use arrow_array::StringArray;
use arrow_array::StructArray;
use arrow_array::UInt64Array;
use arrow_schema::ArrowError;
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowPredicateFn;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_reader::RowFilter;
use parquet::file::reader::ChunkReader;
use parquet::file::statistics::Statistics;

use super::selection::OPERATION_FACTS;
use crate::Result;
use crate::StorageError;
use crate::TimeRange;
use crate::read_cancel::check;
use crate::review_accelerator::is_clustered_file;
use crate::review_accelerator::read_ordered;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::invalid;
use crate::review_storage::MAX_PARQUET_FILES;
use crate::review_storage::segment_path;

const BATCH_ROWS: usize = 1024;
const MAX_BUFFERED_BYTES: u64 = 1 << 20;
const MAX_QUEUED_METADATA: usize = 4 << 20;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BorrowedOperation<'a> {
    pub(crate) kind: &'a str,
    pub(crate) thread_id: Option<&'a str>,
    pub(crate) repository_id: Option<&'a str>,
    pub(crate) tool: Option<&'a str>,
    pub(crate) phase: Option<&'a str>,
    pub(crate) activity: Option<&'a str>,
    pub(crate) classification: Option<&'a str>,
    pub(crate) outcome: Option<&'a str>,
    pub(crate) agent_id: Option<&'a str>,
    pub(crate) work_native_project_id: Option<&'a str>,
    pub(crate) workstream_id: Option<&'a str>,
    pub(crate) work_outcome_id: Option<&'a str>,
    pub(crate) operation_id: &'a str,
    pub(crate) response_id: Option<&'a str>,
    pub(crate) started_at_ms: Option<i64>,
    pub(crate) ended_at_ms: Option<i64>,
    pub(crate) terminal_observed: bool,
    pub(crate) attempt_number: Option<u64>,
    pub(crate) retry_of_operation_id: Option<&'a str>,
    pub(crate) rework_of_operation_id: Option<&'a str>,
}

#[derive(Clone, Copy)]
enum Source {
    Timeline,
    Partition,
}

struct Window<'a> {
    thread: Option<&'a str>,
    members: Option<Arc<BTreeSet<String>>>,
    excluded: &'a HashSet<u64>,
    range: TimeRange,
}

impl<'a> Window<'a> {
    fn new(filter: &'a crate::UsageFilter, excluded: &'a HashSet<u64>, range: TimeRange) -> Self {
        Self {
            thread: filter.thread_id.as_deref(),
            members: filter.thread_ids.clone().map(Arc::new),
            excluded,
            range,
        }
    }
}

struct Selection {
    metadata: ArrowReaderMetadata,
    thread_column: usize,
    groups: Vec<usize>,
}

enum Partition {
    Projected(File),
    Buffered(Bytes, Selection),
}

/// Filter the fresh partitions while restoring the saved timeline. Keep
/// Arrow batches in file order. Replacements, endpoints and classifications
/// still go through the ordinary expansion after the packed history.
pub(crate) struct Partitions<'a> {
    window: Window<'a>,
    files: &'a [String],
    rows: Vec<StructArray>,
}

impl<'a> Partitions<'a> {
    pub(crate) fn prepare(
        root: &Path,
        files: &'a [String],
        filter: &'a crate::UsageFilter,
        excluded: &'a HashSet<u64>,
        range: TimeRange,
        budget: usize,
    ) -> Result<Option<Self>> {
        if files.is_empty() || files.len() > MAX_PARQUET_FILES {
            return Ok(None);
        }
        let window = Window::new(filter, excluded, range);
        let mut rows = Vec::new();
        let mut remaining = Some(budget);
        let result = batches(root, files, &[], &window, |_, batch| {
            // Charge the buffers, array objects and spare vector capacity.
            let charge = batch.get_array_memory_size() + 2 * size_of::<StructArray>();
            remaining = remaining.and_then(|left| left.checked_sub(charge));
            if remaining.is_none() {
                return Err(invalid("operation read-ahead budget exhausted"));
            }
            rows.push(batch);
            Ok(())
        });
        if remaining.is_none() {
            check()?;
            return Ok(None);
        }
        result?;
        Ok(Some(Self {
            window,
            files,
            rows,
        }))
    }

    pub(crate) fn visit(
        self,
        files: &[String],
        mut visit: impl FnMut(BorrowedOperation<'_>) -> Result<()>,
    ) -> Result<()> {
        if files != self.files {
            return Err(invalid("operation read-ahead selection changed"));
        }
        for batch in self.rows {
            check()?;
            Window::expand(
                &batch,
                Source::Partition,
                Some(&self.window),
                &mut |_, row| visit(row),
            )?;
        }
        check()
    }
}

/// The caller retains the selection pins and applies classifications by
/// operation ID. Each timeline replaces exactly one clustered source.
pub(crate) fn scan(
    root: &Path,
    files: &[String],
    timeline_files: &[String],
    filter: &crate::UsageFilter,
    excluded: &HashSet<u64>,
    range: TimeRange,
    mut visit: impl FnMut(BorrowedOperation<'_>) -> Result<()>,
) -> Result<()> {
    let window = Window::new(filter, excluded, range);
    batches(root, files, timeline_files, &window, |source, batch| {
        Window::expand(&batch, source, Some(&window), &mut |_, row| visit(row))
    })
}

fn batches(
    root: &Path,
    files: &[String],
    timeline_files: &[String],
    window: &Window<'_>,
    mut visit: impl FnMut(Source, StructArray) -> Result<()>,
) -> Result<()> {
    check()?;
    let prefix = files
        .iter()
        .take_while(|file| is_clustered_file(file))
        .count();
    let fresh = &files[prefix..];
    if prefix != timeline_files.len() || fresh.iter().any(|file| is_clustered_file(file)) {
        return Err(invalid("incomplete operation timeline selection"));
    }
    if window.range.start_ms() >= window.range.end_ms() {
        return Ok(());
    }
    // Limit speculative I/O to the last 128 partitions. A short append needs
    // no worker threads, and larger files keep their normal projected reads.
    let ahead = if fresh.len() > 1 {
        fresh.len().min(MAX_PARQUET_FILES)
    } else {
        0
    };
    let (older, suffix) = fresh.split_at(fresh.len() - ahead);
    for (source, paths) in [
        (Source::Timeline, timeline_files),
        (Source::Partition, older),
    ] {
        for file in paths {
            check()?;
            let path = segment_path(root, file)?;
            window.read(File::open(path)?, source, &mut visit)?;
        }
    }
    if suffix.is_empty() {
        return check();
    }
    // Emit once per matching file. Each of eight readers can hold one 1 MiB
    // input while the caller decodes one more. Keep the exact Arrow predicate,
    // variable-width batches and cancellation checks on the caller's thread.
    read_ordered(
        suffix,
        |name, emit| {
            let mut file = File::open(segment_path(root, name)?)?;
            let before = file.metadata()?;
            if before.len() > MAX_BUFFERED_BYTES {
                return emit(Partition::Projected(file));
            }
            let buffered = match window.select(&file)? {
                // Parquet estimates heap use including shared schema data.
                // Avoid queuing unusually large decoded footers.
                Some(selection)
                    if selection.metadata.metadata().memory_size() > MAX_QUEUED_METADATA =>
                {
                    drop(selection);
                    return emit(Partition::Projected(file));
                }
                Some(selection) => {
                    // Footer reads can move the offset on this same handle.
                    file.rewind()?;
                    let mut bytes = vec![0; before.len() as usize];
                    file.read_exact(&mut bytes)?;
                    Some(Partition::Buffered(Bytes::from(bytes), selection))
                }
                None => None,
            };
            let after = file.metadata()?;
            if before.len() != after.len() || before.modified().ok() != after.modified().ok() {
                return Err(invalid("operation partition changed during read"));
            }
            if let Some(input) = buffered {
                emit(input)?;
            }
            Ok(())
        },
        |input| match input {
            Partition::Projected(file) => window.read(file, Source::Partition, &mut visit),
            Partition::Buffered(bytes, selection) => {
                window.decode(bytes, selection, Source::Partition, &mut visit)
            }
        },
    )
}

fn columnar(error: impl std::fmt::Display) -> StorageError {
    StorageError::Columnar(error.to_string())
}

impl Window<'_> {
    fn read(
        &self,
        file: File,
        source: Source,
        visit: &mut impl FnMut(Source, StructArray) -> Result<()>,
    ) -> Result<()> {
        let Some(selection) = self.select(&file)? else {
            return Ok(());
        };
        self.decode(file, selection, source, visit)
    }

    fn select(&self, file: &File) -> Result<Option<Selection>> {
        let metadata = ArrowReaderMetadata::load(file, Default::default()).map_err(columnar)?;
        let schema = metadata.parquet_schema();
        let thread_column = schema
            .columns()
            .iter()
            .position(|field| field.path().parts() == ["thread_id"])
            .ok_or_else(|| invalid("missing operation thread column"))?;
        let mut groups = Vec::new();
        for (index, group) in metadata.metadata().row_groups().iter().enumerate() {
            // Modern UTF-8 bounds use unsigned byte order. A truncated
            // bound is conservative. Old signed or missing stats cannot
            // establish absence, so let the exact predicate decide.
            if let Some(stats @ Statistics::ByteArray(_)) = group.column(thread_column).statistics()
                && !stats.is_min_max_deprecated()
                && let (Some(min), Some(max)) = (stats.min_bytes_opt(), stats.max_bytes_opt())
                && min <= max
                && self
                    .thread
                    .is_some_and(|id| id.as_bytes() < min || id.as_bytes() > max)
            {
                continue;
            }
            groups.push(index);
        }
        Ok((!groups.is_empty()).then_some(Selection {
            metadata,
            thread_column,
            groups,
        }))
    }

    fn decode(
        &self,
        input: impl ChunkReader + 'static,
        selection: Selection,
        source: Source,
        visit: &mut impl FnMut(Source, StructArray) -> Result<()>,
    ) -> Result<()> {
        let Selection {
            metadata,
            thread_column,
            groups,
        } = selection;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(input, metadata);
        let schema = builder.parquet_schema();
        let projected = OPERATION_FACTS
            .split(',')
            .map(str::trim)
            .filter(|field| self.thread.is_none() || *field != "thread_id")
            .chain(["first_sequence", "intervals", "operation_ids"]);
        let mask = ProjectionMask::columns(schema, projected);
        let thread_mask = ProjectionMask::leaves(schema, [thread_column]);
        let thread = self.thread.map(str::to_owned);
        let members = self.members.clone();
        let predicate = ArrowPredicateFn::new(thread_mask, move |batch| {
            check().map_err(|error| ArrowError::ExternalError(Box::new(error)))?;
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| ArrowError::CastError("invalid operation thread column".into()))?;
            Ok(BooleanArray::from_unary(values, |value| {
                thread.as_deref() == Some(value)
                    || members.as_ref().is_some_and(|ids| ids.contains(value))
            }))
        });
        let reader = builder
            .with_row_groups(groups)
            .with_row_filter(RowFilter::new(vec![Box::new(predicate)]))
            .with_projection(mask)
            .with_batch_size(BATCH_ROWS)
            .build()
            .map_err(columnar)?;
        for batch in reader {
            check()?;
            visit(source, StructArray::from(batch.map_err(columnar)?))?;
        }
        Ok(())
    }
}

fn column<'a, T: 'static>(row: &'a StructArray, name: &str) -> Result<&'a T> {
    row.column_by_name(name)
        .and_then(|values| values.as_any().downcast_ref())
        .ok_or_else(|| {
            StorageError::InvalidData(format!("missing or invalid operation column {name}"))
        })
}

// Match the optional fields normalized by reader_query::parquet_source
// for a fresh partition. A generated timeline has a fixed, complete schema.
fn optional<'a, T: 'static>(
    row: &'a StructArray,
    source: Source,
    name: &str,
) -> Result<Option<&'a T>> {
    if matches!(source, Source::Partition) && row.column_by_name(name).is_none() {
        return Ok(None);
    }
    column(row, name).map(Some)
}

fn value<A: ArrayAccessor>(values: A, row: usize) -> Option<A::Item> {
    values.is_valid(row).then(|| values.value(row))
}

struct Times<'a> {
    rows: &'a StructArray,
    sequence: &'a UInt64Array,
    start: Option<&'a Int64Array>,
    end: Option<&'a Int64Array>,
    terminal: &'a BooleanArray,
    attempt: &'a UInt64Array,
}

impl<'a> Times<'a> {
    fn new(rows: &'a StructArray, source: Source) -> Result<Self> {
        Ok(Self {
            rows,
            sequence: column(rows, "first_sequence")?,
            start: optional(rows, source, "started_at_ms")?,
            end: optional(rows, source, "ended_at_ms")?,
            terminal: column(rows, "terminal_observed")?,
            attempt: column(rows, "attempt_number")?,
        })
    }
}

struct Lists<'a> {
    intervals: &'a ListArray,
    operation_ids: &'a ListArray,
    times: Times<'a>,
    ids: &'a StringArray,
}

impl<'a> Lists<'a> {
    fn new(rows: &'a StructArray) -> Result<Self> {
        let intervals: &ListArray = column(rows, "intervals")?;
        let operation_ids: &ListArray = column(rows, "operation_ids")?;
        let spans = intervals
            .values()
            .as_any()
            .downcast_ref()
            .ok_or_else(|| invalid("invalid operation timeline intervals"))?;
        let ids = operation_ids
            .values()
            .as_any()
            .downcast_ref()
            .ok_or_else(|| invalid("invalid operation timeline IDs"))?;
        Ok(Self {
            intervals,
            operation_ids,
            times: Times::new(spans, Source::Timeline)?,
            ids,
        })
    }
}

/// Maintenance reads the entire pinned timeline, including open operations
/// and extreme timestamps. Limit the number of nested lists held at once.
pub(super) fn visit_timeline(
    source: &Path,
    mut visit: impl FnMut(u64, BorrowedOperation<'_>) -> Result<()>,
) -> Result<()> {
    check()?;
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(source)?).map_err(columnar)?;
    let projected = OPERATION_FACTS.split(',').map(str::trim).chain([
        "first_sequence",
        "intervals",
        "operation_ids",
    ]);
    let mask = ProjectionMask::columns(builder.parquet_schema(), projected);
    let mut remaining = usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| invalid("invalid timeline row count"))?;
    let reader = builder
        .with_projection(mask)
        .with_batch_size(32)
        .build()
        .map_err(columnar)?;
    for batch in reader {
        check()?;
        let rows = StructArray::from(batch.map_err(columnar)?);
        remaining = remaining
            .checked_sub(rows.len())
            .ok_or_else(|| invalid("extra timeline rows"))?;
        Window::expand(&rows, Source::Timeline, /*window*/ None, &mut visit)?;
    }
    if remaining != 0 {
        return Err(invalid("incomplete operation timeline"));
    }
    check()
}

pub(super) fn includes(
    excluded: &HashSet<u64>,
    range: TimeRange,
    first_sequence: u64,
    start: Option<i64>,
    end: Option<i64>,
) -> bool {
    (excluded.is_empty() || !excluded.contains(&first_sequence))
        && start.is_none_or(|value| value < range.end_ms())
        && end.is_none_or(|value| {
            value > range.start_ms() || (value == range.start_ms() && start == Some(value))
        })
}

impl Window<'_> {
    fn expand(
        rows: &StructArray,
        source: Source,
        window: Option<&Self>,
        visit: &mut impl FnMut(u64, BorrowedOperation<'_>) -> Result<()>,
    ) -> Result<()> {
        let selected = window.and_then(|w| w.thread);
        let threads = if selected.is_none() {
            Some(column::<StringArray>(rows, "thread_id")?)
        } else {
            None
        };
        let flat = Times::new(rows, source)?;
        let lists = match source {
            Source::Timeline => Some(Lists::new(rows)?),
            Source::Partition => None,
        };
        let ids: &StringArray = column(rows, "operation_id")?;
        let kinds: &StringArray = column(rows, "kind")?;
        let repositories: &StringArray = column(rows, "repository_id")?;
        let tools: &StringArray = column(rows, "tool")?;
        let phases: &StringArray = column(rows, "phase")?;
        let activities: &StringArray = column(rows, "activity")?;
        let classes: &StringArray = column(rows, "classification")?;
        let outcomes: &StringArray = column(rows, "outcome")?;
        let responses: &StringArray = column(rows, "response_id")?;
        let agents = optional::<StringArray>(rows, source, "agent_id")?;
        let projects = optional::<StringArray>(rows, source, "work_native_project_id")?;
        let streams = optional::<StringArray>(rows, source, "workstream_id")?;
        let work_outcomes = optional::<StringArray>(rows, source, "work_outcome_id")?;
        let retries = optional::<StringArray>(rows, source, "retry_of_operation_id")?;
        let rework = optional::<StringArray>(rows, source, "rework_of_operation_id")?;
        for row in 0..rows.len() {
            let Some(thread) = selected.or_else(|| threads.and_then(|values| value(values, row)))
            else {
                continue;
            };
            let kind = value(kinds, row).ok_or_else(|| invalid("missing operation kind"))?;
            let response_id = value(responses, row);
            let retry_of_operation_id = retries.and_then(|values| value(values, row));
            let rework_of_operation_id = rework.and_then(|values| value(values, row));
            let mut times = &flat;
            let mut operation_ids = ids;
            let mut spans = row..row + 1;
            let mut names = spans.clone();
            if let Some(lists) = &lists {
                let grouped = lists.intervals.is_valid(row);
                if grouped != lists.operation_ids.is_valid(row)
                    || grouped != flat.sequence.is_null(row)
                    || grouped != ids.is_null(row)
                {
                    return Err(invalid("inconsistent operation timeline row"));
                }
                if grouped {
                    // Slice offsets of the two arrays are independent. Read
                    // their child buffers directly, without copying a list.
                    let offsets = lists.intervals.value_offsets();
                    spans = offsets[row] as usize..offsets[row + 1] as usize;
                    let offsets = lists.operation_ids.value_offsets();
                    names = offsets[row] as usize..offsets[row + 1] as usize;
                    if spans.is_empty()
                        || spans.len() != names.len()
                        || spans.len() > REVIEW_PARTITION_SIZE as usize
                        || kind == "model_request"
                        || response_id.is_some()
                        || retry_of_operation_id.is_some()
                        || rework_of_operation_id.is_some()
                    {
                        return Err(invalid("invalid grouped operation timeline"));
                    }
                    times = &lists.times;
                    operation_ids = lists.ids;
                }
            }
            // These dimensions can describe thousands of spans. Resolve
            // the text and its validity bitmap only once for this group.
            let repository_id = value(repositories, row);
            let tool = value(tools, row);
            let phase = value(phases, row);
            let activity = value(activities, row);
            let classification = value(classes, row);
            let outcome = value(outcomes, row);
            let agent_id = agents.and_then(|values| value(values, row));
            let work_native_project_id = projects.and_then(|values| value(values, row));
            let workstream_id = streams.and_then(|values| value(values, row));
            let work_outcome_id = work_outcomes.and_then(|values| value(values, row));
            for (index, address) in spans.zip(names) {
                if index.is_multiple_of(BATCH_ROWS) {
                    check()?;
                }
                if times.rows.is_null(index) {
                    return Err(invalid("missing operation timeline entry"));
                }
                let first_sequence = value(times.sequence, index)
                    .filter(|sequence| *sequence != 0)
                    .ok_or_else(|| invalid("missing operation address"))?;
                let started_at_ms = times.start.and_then(|values| value(values, index));
                let ended_at_ms = times.end.and_then(|values| value(values, index));
                if let Some(window) = window
                    && !includes(
                        window.excluded,
                        window.range,
                        first_sequence,
                        started_at_ms,
                        ended_at_ms,
                    )
                {
                    continue;
                }
                visit(
                    first_sequence,
                    BorrowedOperation {
                        kind,
                        thread_id: Some(thread),
                        repository_id,
                        tool,
                        phase,
                        activity,
                        classification,
                        outcome,
                        agent_id,
                        work_native_project_id,
                        workstream_id,
                        work_outcome_id,
                        operation_id: value(operation_ids, address)
                            .ok_or_else(|| invalid("missing operation ID"))?,
                        response_id,
                        started_at_ms,
                        ended_at_ms,
                        terminal_observed: value(times.terminal, index)
                            .ok_or_else(|| invalid("missing operation terminal observation"))?,
                        attempt_number: value(times.attempt, index),
                        retry_of_operation_id,
                        rework_of_operation_id,
                    },
                )?;
            }
        }
        Ok(())
    }
}
