//! Persistent canonical-file reconciliation. Only additions/replacements are
//! decoded; immutable foreground publications never enumerate capture fragments.
use std::collections::HashMap;
use std::fs::File;
use std::fs::TryLockError;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use duckdb::Connection;
use duckdb::arrow::array::StringArray;
use duckdb::arrow::datatypes::DataType;
use duckdb::arrow::datatypes::Field;
use duckdb::arrow::datatypes::Schema;

use crate::JournalCheckpoint;
use crate::Result;
use crate::StorageError;
use crate::UsageHeadlineSnapshot;
use crate::UsageManifest;
use crate::headline::Descriptor;
use crate::headline::METRICS;
use crate::reader_query::milliseconds_expression;
use crate::reclamation::SnapshotPin;
use crate::review_state::invalid;
use crate::review_storage::quoted;
use crate::review_storage::segment_path;
use crate::storage_file;

const FILE_BATCH: usize = 64;
const RETIRE_BATCH: usize = 2_048;
const TABLES: [&str; 3] = ["observations", "corrections", "rollups"];
const DIMENSIONS: &str = "account_id, thread_id, repository_id, model";
const COMPONENTS: &[&str] = &[
    "input_tokens",
    "cached_input_tokens",
    "output_tokens",
    "reasoning_output_tokens",
];

fn query_error(stage: &'static str) -> impl Fn(duckdb::Error) -> StorageError {
    move |error| StorageError::Columnar(format!("headline {stage}: {error}"))
}

struct WriterLock {
    file: File,
}

impl Drop for WriterLock {
    fn drop(&mut self) {
        // A child process can briefly inherit the descriptor, so closing the
        // writer's copy alone does not always release its lock immediately.
        let _ = self.file.unlock();
    }
}

struct SpillDirectory(PathBuf);
impl Drop for SpillDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// Reopening the writer for small appends can leave thousands of tiny row
// groups in the indexed inventory. Reading even a few names per group then
// costs a block per group. Allow ordinary appends to accumulate between merges.
fn compact_file_inventory(connection: &mut Connection, expected: u64) -> Result<()> {
    const MIN_GROUPS: u64 = 32;
    const MIN_FILES_PER_GROUP: u64 = 1_024;

    if expected == 0 {
        return Ok(());
    }
    // Count the first data segment of each group once, regardless of string
    // compression, additional segments or separate validity vectors.
    let groups: u64 = connection
        .query_row(
            "SELECT count(*)::UBIGINT FROM pragma_storage_info('files') \
             WHERE column_name='file' AND segment_type='VARCHAR' AND segment_id=0",
            [],
            |row| row.get(0),
        )
        .map_err(query_error("inventory"))?;
    if groups < MIN_GROUPS || expected / groups >= MIN_FILES_PER_GROUP {
        return Ok(());
    }

    // Scan the fragmented table once. Preserve the primary key and swap the
    // inventory atomically without rewriting the much larger fact tables.
    let tx = connection.transaction().map_err(query_error("begin"))?;
    tx.execute_batch(
        "CREATE TABLE repacked_files(file VARCHAR PRIMARY KEY, kind VARCHAR); \
         INSERT INTO repacked_files SELECT file, kind FROM files",
    )
    .map_err(query_error("inventory"))?;
    let copied: u64 = tx
        .query_row("SELECT count(*)::UBIGINT FROM repacked_files", [], |row| {
            row.get(0)
        })
        .map_err(query_error("inventory"))?;
    if copied != expected {
        return Err(invalid(
            "incomplete compacted token headline file inventory",
        ));
    }
    tx.execute_batch("DROP TABLE files; ALTER TABLE repacked_files RENAME TO files")
        .map_err(query_error("inventory"))?;
    tx.commit().map_err(query_error("commit"))
}

// Borrow relative names from the manifest. Streaming the file inventory
// avoids indexing full paths and joining every historical fact to every
// candidate, even when the new prefix just appends a single file.
fn reconcile_files(
    connection: &mut Connection,
    root: &Path,
    manifest: &UsageManifest,
) -> Result<Vec<(String, &'static str)>> {
    let mut pending = HashMap::with_capacity(
        manifest.segment_files.len()
            + manifest.correction_files.len()
            + manifest.token_rollup_files.len(),
    );
    for (table, files) in [
        ("observations", &manifest.segment_files),
        ("corrections", &manifest.correction_files),
        ("rollups", &manifest.token_rollup_files),
    ] {
        for file in files {
            segment_path(root, file)?;
            if pending.insert(file.as_str(), table).is_some() {
                return Err(invalid("duplicate token headline source file"));
            }
        }
    }

    let mut retired = Vec::new();
    {
        let expected: u64 = connection
            .query_row("SELECT count(*)::UBIGINT FROM files", [], |row| row.get(0))
            .map_err(query_error("inventory"))?;
        compact_file_inventory(connection, expected)?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("file", DataType::Utf8, /*nullable*/ false),
            Field::new("kind", DataType::Utf8, /*nullable*/ true),
        ]));
        let mut statement = connection
            .prepare("SELECT file,kind FROM files")
            .map_err(query_error("inventory"))?;
        let stream = statement
            .stream_arrow([], schema)
            .map_err(query_error("inventory"))?;
        let mut consumed = 0_u64;
        for batch in stream {
            let column = |index| {
                batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| invalid("invalid token headline file index"))
            };
            let files = column(0)?;
            let tables = column(1)?;
            for (file, table) in files.iter().zip(tables.iter()) {
                let file = file.ok_or_else(|| invalid("missing token headline file name"))?;
                let table = TABLES
                    .into_iter()
                    .find(|name| Some(*name) == table)
                    .ok_or_else(|| invalid("invalid token headline file kind"))?;
                if pending.get(file) == Some(&table) {
                    pending.remove(file);
                } else {
                    retired.push((file.to_owned(), table));
                }
                consumed += 1;
            }
        }
        // DuckDB's Arrow stream can reach EOF on a fetch error.
        if consumed != expected {
            return Err(invalid("incomplete token headline file inventory"));
        }
    }
    // Retire facts and their file keys together. The old immutable publication
    // remains valid even when a catch-up is interrupted between transactions.
    for batch in retired.chunks(RETIRE_BATCH) {
        let names = batch
            .iter()
            .map(|(file, _)| quoted(file))
            .collect::<Vec<_>>()
            .join(",");
        let tx = connection.transaction().map_err(query_error("begin"))?;
        for table in TABLES {
            if batch.iter().any(|(_, kind)| *kind == table) {
                tx.execute_batch(&format!(
                    "DELETE FROM {table} WHERE source_file IN ({names})"
                ))
                .map_err(query_error("retire"))?;
            }
        }
        tx.execute_batch(&format!("DELETE FROM files WHERE file IN ({names})"))
            .map_err(query_error("retire"))?;
        tx.commit().map_err(query_error("commit"))?;
    }
    let mut pending = pending
        .into_iter()
        .map(|(file, kind)| (file.to_owned(), kind))
        .collect::<Vec<_>>();
    // Import old generations first, consuming the end without shifting the list.
    pending.sort_unstable_by(|a, b| b.0.cmp(&a.0));
    Ok(pending)
}

/// One resumable background reconciliation. Each step imports at most 64 source
/// files. Committed batches survive restart; only complete candidates publish.
pub struct UsageHeadlinePublisher {
    // Fields drop in declaration order so DuckDB closes and its spill files
    // are removed before the writer lock is released.
    connection: Connection,
    _spill: SpillDirectory,
    _writer: WriterLock,
    _pin: SnapshotPin,
    root: PathBuf,
    manifest: Arc<UsageManifest>,
    pending: Vec<(String, &'static str)>,
    source_manifest_identity: crate::metadata_cache::Identity,
    imported_files: usize,
}

impl UsageHeadlinePublisher {
    /// Return the operation and cause as fixed labels safe for diagnostics.
    /// Raw storage errors may include source paths, query text or record values.
    pub fn failure_diagnostic(error: &StorageError) -> (&'static str, &'static str) {
        match error {
            StorageError::Io(error) => (
                "storage",
                match error.kind() {
                    std::io::ErrorKind::StorageFull => "storage_full",
                    std::io::ErrorKind::PermissionDenied => "permission_denied",
                    std::io::ErrorKind::NotFound => "missing_file",
                    _ => "io",
                },
            ),
            StorageError::Json(_) => ("metadata", "invalid_json"),
            StorageError::InvalidData(_) => ("metadata", "invalid_data"),
            StorageError::OperationIndexAtCapacity => ("storage", "index_capacity"),
            StorageError::UnsupportedFormat(_) => ("storage", "unsupported_format"),
            StorageError::Columnar(message) => {
                let operation = [
                    "configure",
                    "open",
                    "initialize",
                    "inventory",
                    "applied",
                    "retire",
                    "begin",
                    "import",
                    "index",
                    "commit",
                    "export",
                    "checkpoint",
                ]
                .into_iter()
                .find(|stage| message.starts_with(&format!("headline {stage}:")))
                .unwrap_or("database");
                let category = if message.contains("max_temp_directory_size") {
                    "spill_limit"
                } else if message.contains("Out of Memory Error") {
                    "memory_limit"
                } else {
                    "database"
                };
                (operation, category)
            }
        }
    }

    /// None means another process owns the writer or this prefix is published.
    pub fn open_at(root: impl Into<PathBuf>) -> Result<Option<Self>> {
        let root = root.into();
        storage_file::ensure_usage_directory(&root)?;
        let file = storage_file::open_read_write(&root.join(".headline.lock"))?;
        let writer = match file.try_lock() {
            Ok(()) => WriterLock { file },
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        };
        drop(storage_file::open_read_write(
            &root.join("headline-segments").join(".private"),
        )?);
        reclaim_outputs(&root)?;
        let pin = SnapshotPin::segments_only(&root)?;
        let manifest_path = root.join("manifest.json");
        let source = crate::ManifestStore::new(&manifest_path).load_shared()?;
        let Some(source_manifest_identity) = source.identity else {
            return Ok(None);
        };
        if previous_descriptor(&root)?
            .is_some_and(|d| d.source_manifest_identity == format!("{source_manifest_identity:?}"))
        {
            return Ok(None);
        }
        // The opened inode fixes source identity even if publication atomically
        // replaces manifest.json during decoding. Its graph is protected by pin.
        let manifest = source.value;
        if manifest.format_version != crate::MANIFEST_FORMAT_VERSION {
            return Err(crate::StorageError::InvalidData(format!(
                "unsupported headline source manifest version {}",
                manifest.format_version
            )));
        }
        if manifest.snapshot_generation == 0 {
            return Ok(None);
        }
        // The writer lock proves no live build owns these crash leftovers.
        for entry in std::fs::read_dir(&root)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_str()
                .is_some_and(|s| s.starts_with("headline-spill-"))
                && entry.file_type()?.is_dir()
            {
                std::fs::remove_dir_all(entry.path())?;
            }
        }
        let spill = SpillDirectory(root.join(format!("headline-spill-{}", stamp())));
        drop(storage_file::open_read_write(&spill.0.join(".private"))?);
        let config = duckdb::Config::default()
            .enable_autoload_extension(/*enabled*/ false)
            .and_then(|config| config.threads(/*thread_num*/ 1))
            .and_then(|config| config.max_memory("128MB"))
            .and_then(|config| config.with("temp_directory", spill.0.to_string_lossy()))
            .and_then(|config| config.with("max_temp_directory_size", "256MB"))
            .map_err(query_error("configure"))?;
        let path = root.join("headline-writer.duckdb");
        let mut connection =
            Connection::open_with_flags(&path, config).map_err(query_error("open"))?;
        storage_file::protect_existing(&path)?;
        connection.execute_batch(
            "SET preserve_insertion_order=false; SET wal_autocheckpoint='16MB'; \
             CREATE TABLE IF NOT EXISTS files(file VARCHAR PRIMARY KEY, kind VARCHAR); \
             CREATE TABLE IF NOT EXISTS observations(source_file VARCHAR NOT NULL, id VARCHAR, at_ms BIGINT, \
                account_id VARCHAR, thread_id VARCHAR, repository_id VARCHAR, model VARCHAR, event VARCHAR, \
                input_tokens HUGEINT, cached_input_tokens HUGEINT, output_tokens HUGEINT, reasoning_output_tokens HUGEINT, \
                provider_total_tokens UBIGINT, cache_write_input_tokens UBIGINT, missing_observations UBIGINT); \
             CREATE TABLE IF NOT EXISTS corrections(source_file VARCHAR NOT NULL, id VARCHAR, record_id VARCHAR, \
                input_tokens_delta BIGINT, cached_input_tokens_delta BIGINT, output_tokens_delta BIGINT, reasoning_output_tokens_delta BIGINT); \
             CREATE TABLE IF NOT EXISTS rollups(source_file VARCHAR NOT NULL, first_at_ms BIGINT, last_at_ms BIGINT, \
                account_id VARCHAR, thread_id VARCHAR, repository_id VARCHAR, model VARCHAR, \
                input_tokens HUGEINT, cached_input_tokens HUGEINT, output_tokens HUGEINT, reasoning_output_tokens HUGEINT, \
                token_observations UBIGINT, known_provider_total_tokens HUGEINT, provider_total_unknowns UBIGINT, \
                known_cache_write_input_tokens HUGEINT, cache_write_unknowns UBIGINT, missing_observations UBIGINT); \
             ALTER TABLE observations ADD COLUMN IF NOT EXISTS worktree_key VARCHAR; \
             ALTER TABLE rollups ADD COLUMN IF NOT EXISTS worktree_key VARCHAR; \
             CREATE TEMP TABLE applied(id VARCHAR NOT NULL);"
        ).map_err(query_error("initialize"))?;
        let pending = reconcile_files(&mut connection, &root, &manifest)?;
        {
            let mut appender = connection
                .appender_to_catalog_and_db("applied", "temp", "main")
                .map_err(query_error("applied"))?;
            for id in &manifest.applied_correction_ids {
                appender
                    .append_row([id.as_str()])
                    .map_err(query_error("applied"))?;
            }
            appender.flush().map_err(query_error("applied"))?;
        }
        Ok(Some(Self {
            connection,
            _spill: spill,
            _writer: writer,
            _pin: pin,
            root,
            manifest,
            pending,
            source_manifest_identity,
            imported_files: 0,
        }))
    }

    /// Number of source files decoded by this candidate, excluding reused state.
    pub fn imported_files(&self) -> usize {
        self.imported_files
    }

    /// Returns true only after the complete immutable candidate is installed.
    pub fn step(&mut self) -> Result<bool> {
        if self.pending.is_empty() {
            self.publish()?;
            return Ok(true);
        }
        let start = self.pending.len().saturating_sub(FILE_BATCH);
        let files = &self.pending[start..];
        // The writer holds one database through the entire catch-up. Clear
        // paths only between committed imports, before opening the next one.
        crate::duckdb_connection::reset_external_file_cache(&self.connection)?;
        let tx = self
            .connection
            .transaction()
            .map_err(query_error("begin"))?;
        for (kind, columns) in [
            (
                "observations",
                format!(
                    "w.file,id,{} AS at_ms,{DIMENSIONS},event,{},provider_total_tokens,cache_write_input_tokens,missing_observations,worktree_key",
                    milliseconds_expression("observed_at"),
                    COMPONENTS.join(",")
                ),
            ),
            (
                "corrections",
                format!(
                    "w.file,id,record_id,{}",
                    COMPONENTS
                        .iter()
                        .map(|name| format!("{name}_delta"))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
            ),
            (
                "rollups",
                format!(
                    "w.file,first_at_ms,last_at_ms,{DIMENSIONS},{},token_observations,COALESCE(provider_total_tokens,0),provider_total_unknowns,COALESCE(cache_write_input_tokens,0),cache_write_unknowns,COALESCE(missing_observations,0),worktree_key",
                    COMPONENTS.join(",")
                ),
            ),
        ] {
            // Map only this batch's absolute paths to stable, relative
            // identities. An unmatched filename violates source_file NOT NULL.
            let mut paths = Vec::new();
            let mut routing = Vec::new();
            for (file, table) in files {
                if *table == kind {
                    let path = quoted(&segment_path(&self.root, file)?.to_string_lossy());
                    routing.push(format!("({path},{})", quoted(file)));
                    paths.push(path);
                }
            }
            if paths.is_empty() {
                continue;
            }
            let source = format!(
                "read_parquet([{}], filename=true, union_by_name=true)",
                paths.join(",")
            );
            let source = crate::review_storage::with_worktree_column(&source);
            let routes = routing.join(",");
            tx.execute_batch(&format!(
                "INSERT INTO {kind} SELECT {columns} FROM {source} p \
                     LEFT JOIN (VALUES {routes}) w(path,file) ON p.filename=w.path"
            ))
            .map_err(query_error("import"))?;
        }
        {
            let mut appender = tx.appender("files").map_err(query_error("index"))?;
            for (file, kind) in files {
                appender
                    .append_row([file.as_str(), *kind])
                    .map_err(query_error("index"))?;
            }
            appender.flush().map_err(query_error("index"))?;
        }
        tx.commit().map_err(query_error("commit"))?;
        self.imported_files += files.len();
        self.pending.truncate(start);
        Ok(false)
    }

    fn publish(&self) -> Result<()> {
        let connection = &self.connection;
        // Long-lived reader pins may defer global reclamation. Keep publication
        // fanout bounded while capture and private incremental reconciliation continue.
        let mut outputs = 0;
        for entry in std::fs::read_dir(self.root.join("headline-segments"))? {
            if entry?
                .path()
                .extension()
                .is_some_and(|extension| extension == "parquet")
            {
                outputs += 1;
            }
        }
        if outputs >= 16 {
            return Err(crate::StorageError::InvalidData(
                "headline publication awaits pinned-file reclamation".into(),
            ));
        }
        let deltas = COMPONENTS
            .iter()
            .map(|name| format!("sum({name}_delta::HUGEINT) {name}_delta"))
            .collect::<Vec<_>>()
            .join(",");
        let corrected = COMPONENTS
            .iter()
            .map(|name| format!("o.{name}+COALESCE(c.{name}_delta,0) AS {name}"))
            .collect::<Vec<_>>()
            .join(",");
        let token = crate::review_aggregate::TOKEN_PREDICATE;
        // DuckDB writes HUGEINT as Parquet DOUBLE. Keep checked integer output
        // types so large provider-reported values never lose low-order bits.
        let metrics = METRICS
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let kind = if index < 4 { "BIGINT" } else { "UBIGINT" };
                format!("{name}::{kind} AS {name}")
            })
            .collect::<Vec<_>>()
            .join(",");
        let meaningful = METRICS
            .iter()
            .map(|name| format!("{name}<>0"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let query = format!(
            "WITH corrected AS (SELECT o.* EXCLUDE(input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens),{corrected} \
             FROM observations o LEFT JOIN (SELECT record_id,{deltas} FROM corrections JOIN applied USING(id) GROUP BY record_id) c ON o.id=c.record_id), \
             tokens AS (SELECT *,({token}) AS is_token FROM corrected), \
             exact AS (SELECT at_ms first_at_ms,at_ms last_at_ms,{DIMENSIONS}, \
                input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens, \
                (is_token IS TRUE)::UBIGINT token_observations,COALESCE(provider_total_tokens,0) known_provider_total_tokens, \
                (is_token IS TRUE AND provider_total_tokens IS NULL)::UBIGINT provider_total_unknowns, \
                COALESCE(cache_write_input_tokens,0) known_cache_write_input_tokens, \
                (is_token IS TRUE AND cache_write_input_tokens IS NULL)::UBIGINT cache_write_unknowns, \
                COALESCE(missing_observations,0) missing_observations,worktree_key \
                FROM tokens WHERE is_token OR cache_write_input_tokens IS NOT NULL OR missing_observations>0) \
             SELECT first_at_ms,last_at_ms,{DIMENSIONS},{metrics},worktree_key FROM \
                (SELECT * FROM exact UNION ALL SELECT * EXCLUDE(source_file) FROM rollups WHERE {meaningful}) \
             ORDER BY repository_id,first_at_ms"
        );
        let manifest = &self.manifest;
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let id = format!(
            "g{}-w{}-{nonce}",
            manifest.snapshot_generation, manifest.watermark
        );
        let file = format!("headline-{id}.parquet");
        let target = crate::headline::data_path(&self.root, &file)?;
        connection
            .execute_batch(&format!(
                "COPY ({query}) TO {} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)",
                quoted(&target.to_string_lossy())
            ))
            .map_err(query_error("export"))?;
        storage_file::finish_generated(&target)?;
        // Reclaim deleted pages for reuse and bound the private writer's WAL
        // before advancing the last successfully published source identity.
        connection
            .execute_batch("CHECKPOINT")
            .map_err(query_error("checkpoint"))?;
        let snapshot = UsageHeadlineSnapshot {
            snapshot_id: id.clone(),
            source_snapshot_generation: manifest.snapshot_generation,
            source_watermark: JournalCheckpoint {
                sequence: manifest.watermark,
                byte_offset: manifest.journal_byte_offset,
            },
            source_watermark_at_ms: manifest.watermark_at_ms,
            source_freshness: manifest.freshness,
            published_at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(i64::MAX as u128) as i64,
            pending_corrections: manifest.pending_corrections.len() as u64,
            retired_observations: manifest.retired_observations,
            raw_admission_cutoff_at_ms: manifest.raw_admission_cutoff_at_ms,
            unapplied_retention_records: manifest.unapplied_retention_records,
            unapplied_retention_corrections: manifest.unapplied_retention_corrections,
            latest_journal_watermark: manifest.watermark,
            pending_entries: 0,
            freshness: manifest.freshness,
        };
        let temporary = self.root.join(format!("headline-{id}.tmp"));
        let mut output = storage_file::create_new(&temporary)?;
        output.write_all(&serde_json::to_vec(&Descriptor {
            version: crate::headline::DESCRIPTOR_VERSION,
            data_file: file,
            source_manifest_identity: format!("{:?}", self.source_manifest_identity),
            snapshot,
        })?)?;
        output.sync_all()?;
        drop(output);
        #[cfg(unix)]
        File::open(self.root.join("headline-segments"))?.sync_all()?;
        std::fs::rename(&temporary, self.root.join("headline.json"))?;
        #[cfg(unix)]
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

/// Called while holding the headline writer lock. Admission closes only while
/// old file pins are checked; long-lived views never block unrelated outputs.
fn reclaim_outputs(root: &Path) -> Result<()> {
    let admission = storage_file::open_read_write(&root.join(".headline-readers.lock"))?;
    match admission.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(()),
        Err(TryLockError::Error(error)) => return Err(error.into()),
    }
    // A malformed pointer admits no new readers. Existing cached readers still
    // own individual pins, so collecting only unpinned outputs also permits
    // repair when the bounded directory already contains sixteen outputs.
    let current = previous_descriptor(root)?.map(|descriptor| descriptor.data_file);
    for entry in std::fs::read_dir(root.join("headline-segments"))? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.ends_with(".parquet") || current.as_deref() == Some(name) {
            continue;
        }
        let path = crate::headline::data_path(root, name)?;
        let pin_path = path.with_extension("pin");
        let pin = storage_file::open_read_write(&pin_path)?;
        match pin.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => continue,
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        std::fs::remove_file(path)?;
        drop(pin);
        std::fs::remove_file(pin_path)?;
    }
    Ok(())
}

fn previous_descriptor(root: &Path) -> Result<Option<Descriptor>> {
    match crate::headline::descriptor(root) {
        Ok(value) => Ok(value),
        Err(
            StorageError::Json(_)
            | StorageError::InvalidData(_)
            | StorageError::UnsupportedFormat(_),
        ) => Ok(None),
        Err(
            error @ (StorageError::Io(_)
            | StorageError::Columnar(_)
            | StorageError::OperationIndexAtCapacity),
        ) => Err(error),
    }
}

fn stamp() -> String {
    format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    )
}

enum Publication {
    Skipped,
    Published,
}

// Neither a busy writer nor shutdown proves the failed refresh recovered.
fn new_failure(
    previous: &mut Option<(&'static str, &'static str)>,
    result: Result<Publication>,
) -> Option<(&'static str, &'static str)> {
    match result {
        Ok(Publication::Skipped) => None,
        Ok(Publication::Published) => {
            if previous.take().is_some() {
                tracing::info!("usage token headline publication recovered");
            }
            None
        }
        Err(error) => {
            let failure = UsageHeadlinePublisher::failure_diagnostic(&error);
            (previous.replace(failure) != Some(failure)).then_some(failure)
        }
    }
}

pub(crate) fn run(root: PathBuf, receiver: mpsc::Receiver<()>) {
    let mut pending = false;
    let mut previous = None;
    loop {
        if !pending
            && matches!(
                receiver.recv_timeout(Duration::from_secs(30)),
                Err(mpsc::RecvTimeoutError::Disconnected)
            )
        {
            return;
        }
        pending = false;
        // A fixed coalescing window bounds exports during continuous capture.
        let until = std::time::Instant::now() + Duration::from_secs(1);
        while let Some(wait) = until.checked_duration_since(std::time::Instant::now()) {
            if matches!(
                receiver.recv_timeout(wait),
                Err(mpsc::RecvTimeoutError::Disconnected)
            ) {
                return;
            }
        }
        let result = (|| -> Result<Publication> {
            let Some(mut build) = UsageHeadlinePublisher::open_at(&root)? else {
                return Ok(Publication::Skipped);
            };
            loop {
                match receiver.try_recv() {
                    Ok(()) => pending = true,
                    Err(mpsc::TryRecvError::Disconnected) => return Ok(Publication::Skipped),
                    Err(mpsc::TryRecvError::Empty) => {}
                }
                if build.step()? {
                    return Ok(Publication::Published);
                }
            }
        })();
        if let Some((operation, category)) = new_failure(&mut previous, result) {
            tracing::warn!(
                operation,
                category,
                "usage token headline publication failed"
            );
        }
    }
}

#[cfg(all(test, unix))]
#[path = "headline_store_tests.rs"]
mod tests;
