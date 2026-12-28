use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::btree_map::Entry;
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;

use arrow_array::StringArray;
use arrow_schema::DataType;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;

use crate::Result;
use crate::StorageError;
use crate::UsageManifest;
use crate::UsageRecord;
use crate::read_cancel::check;
use crate::storage_file;

/// Whether a task-tree query includes explicitly linked child threads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ThreadLineageScope {
    /// Return only the requested root, without opening lineage storage.
    RootOnly,
    /// Include all transitively linked children, validating the complete graph.
    Descendants,
}

/// Resolve explicit ancestry from one pinned sidecar and its complete hot tail.
/// Results are sorted and always include the requested root. Missing parent
/// facts remain unknown; record names, timing and operation ownership imply none.
pub fn read_descendant_threads(
    root: &Path,
    manifest: &UsageManifest,
    root_thread_id: &str,
    scope: ThreadLineageScope,
    tail: &[UsageRecord],
) -> Result<Vec<String>> {
    if scope == ThreadLineageScope::RootOnly {
        return Ok(vec![root_thread_id.to_string()]);
    }
    check()?;
    let mut graph = load_graph(root, manifest.lineage_file.as_deref())?;
    // Canonical record identity is first-write-wins, including within the tail.
    let mut records = BTreeMap::new();
    for record in tail {
        records.entry(record.id.as_str()).or_insert(record);
    }
    records.retain(|_, record| record.parent_thread_id.is_some());
    let existing = published_ids(root, manifest, records.keys().copied().collect())?;
    for (id, record) in records {
        if existing.contains(id) {
            continue;
        }
        let child = record
            .thread_id
            .as_deref()
            .ok_or_else(|| invalid("parent fact has no child thread id"))?;
        if let Some(parent) = record.parent_thread_id.as_deref() {
            add_edge(&mut graph, child, parent)?;
        }
    }
    validate_graph(&graph)?;
    check()?;
    let mut children = HashMap::<&str, Vec<&str>>::new();
    for (child, parent) in &graph {
        children.entry(parent).or_default().push(child);
    }
    let mut selected = BTreeSet::from([root_thread_id.to_string()]);
    let mut queue = VecDeque::from([root_thread_id]);
    while let Some(parent) = queue.pop_front() {
        if let Some(descendants) = children.get(parent) {
            for &child in descendants {
                if selected.insert(child.to_string()) {
                    queue.push_back(child);
                }
            }
        }
    }
    check()?;
    Ok(selected.into_iter().collect())
}

/// Merge only newly accepted facts; old operation segments are never scanned.
pub(crate) fn publish_thread_lineage(
    root: &Path,
    previous: Option<&str>,
    file: &str,
    additions: &[(String, String)],
) -> Result<Option<String>> {
    if additions.is_empty() {
        return Ok(previous.map(str::to_string));
    }
    storage_file::ensure_usage_directory(root)?;
    let mut graph = load_graph(root, previous)?;
    let before = graph.len();
    for (child, parent) in additions {
        add_edge(&mut graph, child, parent)?;
    }
    validate_graph(&graph)?;
    if graph.len() == before {
        return Ok(previous.map(str::to_string));
    }
    let values = graph
        .iter()
        .map(|(child, parent)| format!("({}, {})", quoted(child), quoted(parent)))
        .collect::<Vec<_>>()
        .join(", ");
    let path = lineage_path(root, file)?;
    let query = format!(
        "COPY (SELECT * FROM (VALUES {values}) AS lineage(child_thread_id, parent_thread_id) ORDER BY child_thread_id, parent_thread_id) TO {} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)",
        quoted(&path.to_string_lossy())
    );
    crate::duckdb_connection::open_in_memory()
        .map_err(query_error)?
        .execute_batch(&query)
        .map_err(query_error)?;
    storage_file::finish_generated(&path)?;
    Ok(Some(file.to_string()))
}

fn load_graph(root: &Path, file: Option<&str>) -> Result<BTreeMap<String, String>> {
    let mut graph = BTreeMap::new();
    let Some(file) = file else {
        return Ok(graph);
    };
    let path = lineage_path(root, file)?;
    storage_file::protect_existing(&path)?;
    if let Some(graph) = read_small_graph(&path)? {
        return Ok(graph);
    }
    check()?;
    let connection =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(query_error)?;
    let _registration = crate::read_cancel::register(&connection)?;
    let mut statement = connection.prepare(&format!("SELECT child_thread_id, parent_thread_id FROM read_parquet({}) ORDER BY child_thread_id, parent_thread_id", quoted(&path.to_string_lossy()))).map_err(query_error)?;
    let mut rows = statement.query([]).map_err(query_error)?;
    while let Some(row) = rows.next().map_err(query_error)? {
        let child: String = row.get(0).map_err(query_error)?;
        let parent: String = row.get(1).map_err(query_error)?;
        add_edge(&mut graph, &child, &parent)?;
    }
    Ok(graph)
}

/// Read the publisher's two string columns directly. The map already orders
/// the children. Larger or differently encoded inputs keep the bounded SQL
/// path. Never expose a partial graph or retry a rejected parent assignment.
fn read_small_graph(path: &Path) -> Result<Option<BTreeMap<String, String>>> {
    const COLUMN_BYTES: i64 = 16 << 20;
    let file = File::open(path)?;
    if file.metadata()?.len() > 4 << 20 {
        return Ok(None);
    }
    let malformed = || invalid("invalid thread lineage sidecar");
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|_| malformed())?;
    let fields = builder.schema().fields();
    let rows = builder.metadata().file_metadata().num_rows();
    let columns = builder.parquet_schema().columns();
    if rows == 0
        || rows > 65_536
        || fields.len() != 2
        || columns.len() != 2
        || columns[0].path().parts() != ["child_thread_id"]
        || columns[1].path().parts() != ["parent_thread_id"]
        || fields[0].name() != "child_thread_id"
        || fields[1].name() != "parent_thread_id"
        || fields
            .iter()
            .any(|field| field.data_type() != &DataType::Utf8)
    {
        return Ok(None);
    }
    let mut remaining = usize::try_from(rows).map_err(|_| malformed())?;
    let mut declared = remaining;
    let mut batch_rows = 1024;
    for group in builder.metadata().row_groups() {
        check()?;
        declared = declared
            .checked_sub(usize::try_from(group.num_rows()).map_err(|_| malformed())?)
            .ok_or_else(malformed)?;
        if group.columns().len() != 2 {
            return Err(malformed());
        }
        for column in group.columns() {
            if column.num_values() != group.num_rows() {
                return Err(malformed());
            }
            if !matches!(
                column.compression(),
                Compression::ZSTD(_) | Compression::UNCOMPRESSED
            ) || !(0..=COLUMN_BYTES).contains(&column.uncompressed_size())
                || !(0..=COLUMN_BYTES).contains(&column.compressed_size())
            {
                return Ok(None);
            }
            // A dictionary can expand its longest string once per row.
            batch_rows =
                batch_rows.min((COLUMN_BYTES / column.uncompressed_size().max(1)) as usize);
        }
    }
    if declared != 0 {
        return Err(malformed());
    }
    let batches = builder
        .with_batch_size(batch_rows)
        .build()
        .map_err(|_| malformed())?;
    let mut graph = BTreeMap::new();
    let mut remaining_bytes = COLUMN_BYTES as usize;
    for batch in batches {
        check()?;
        let batch = batch.map_err(|_| malformed())?;
        remaining = remaining
            .checked_sub(batch.num_rows())
            .ok_or_else(malformed)?;
        let strings = |index| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(malformed)
        };
        let children = strings(/*index*/ 0)?;
        let parents = strings(/*index*/ 1)?;
        for (child, parent) in children.iter().zip(parents.iter()) {
            let child = child.ok_or_else(malformed)?;
            let parent = parent.ok_or_else(malformed)?;
            let Some(left) = remaining_bytes.checked_sub(child.len() + parent.len()) else {
                return Ok(None);
            };
            remaining_bytes = left;
            add_edge(&mut graph, child, parent)?;
        }
    }
    if remaining != 0 {
        return Err(malformed());
    }
    check()?;
    Ok(Some(graph))
}

fn add_edge(graph: &mut BTreeMap<String, String>, child: &str, parent: &str) -> Result<()> {
    if child.is_empty() || parent.is_empty() || child == parent {
        return Err(invalid("invalid child/parent thread link"));
    }
    match graph.entry(child.to_owned()) {
        Entry::Occupied(previous) if previous.get() != parent => {
            return Err(invalid(&format!("conflicting parents for thread {child}")));
        }
        Entry::Occupied(_) => {}
        Entry::Vacant(slot) => {
            slot.insert(parent.to_owned());
        }
    }
    Ok(())
}

fn validate_graph(graph: &BTreeMap<String, String>) -> Result<()> {
    // Each child has at most one parent. Reaching an earlier walk joins a
    // validated chain. Reaching this same walk again identifies a cycle.
    let mut visited = HashMap::with_capacity(graph.len());
    for start in graph.keys() {
        let mut current = start.as_str();
        while let Some(parent) = graph.get(current) {
            if let Some(walk) = visited.insert(current, start) {
                if walk == start {
                    return Err(invalid(&format!("thread lineage cycle at {current}")));
                }
                break;
            }
            current = parent;
        }
    }
    Ok(())
}

fn published_ids(
    root: &Path,
    manifest: &UsageManifest,
    candidates: Vec<&str>,
) -> Result<BTreeSet<String>> {
    if candidates.is_empty() || manifest.segment_files.is_empty() {
        return Ok(BTreeSet::new());
    }
    let checkpoint = crate::JournalCheckpoint {
        sequence: manifest.watermark,
        byte_offset: manifest.journal_byte_offset,
    };
    if let Some(file) = manifest.id_index_file.as_deref()
        && let Ok(index) = crate::load_id_index(root, Some(file), checkpoint)
        && index.complete_from_sequence == 1
        && index.watermark == checkpoint
        && candidates.len().saturating_mul(index.runs.len()) <= 256
    {
        let ids = candidates.iter().copied().map(str::to_string).collect();
        // Below the retention frontier a missing ID is inconclusive. Keep
        // checking the pinned raw files for those older first writes.
        if let Ok(lookup) = crate::lookup_ids(root, &index, &ids)
            && (index.retained_from_at_ms.is_none() || lookup.found.len() == ids.len())
        {
            return Ok(lookup.found.into_keys().collect());
        }
    }
    let candidates = candidates
        .into_iter()
        .map(quoted)
        .collect::<Vec<_>>()
        .join(", ");
    let connection =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(query_error)?;
    let _registration = crate::read_cancel::register(&connection)?;
    let mut ids = BTreeSet::new();
    for batch in crate::review_storage::parquet_batches(
        root,
        &manifest.segment_files,
        crate::read_cancel::check,
    )? {
        crate::duckdb_connection::reset_external_file_cache(&connection)?;
        let source = crate::review_storage::parquet_source(root, batch)?;
        let mut statement = connection
            .prepare(&format!(
                "SELECT DISTINCT id FROM {source} WHERE id IN ({candidates})"
            ))
            .map_err(query_error)?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(query_error)?;
        for row in rows {
            ids.insert(row.map_err(query_error)?);
        }
    }
    Ok(ids)
}

fn lineage_path(root: &Path, file: &str) -> Result<PathBuf> {
    if Path::new(file).file_name().and_then(|name| name.to_str()) != Some(file) {
        return Err(invalid("lineage segment must be a file name"));
    }
    Ok(root.join("segments").join(file))
}

fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
fn invalid(message: &str) -> StorageError {
    StorageError::InvalidData(message.into())
}
fn query_error(error: duckdb::Error) -> StorageError {
    StorageError::Columnar(format!("DuckDB lineage query failed: {error}"))
}
