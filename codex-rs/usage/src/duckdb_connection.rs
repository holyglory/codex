use std::path::Path;

use duckdb::Config;
use duckdb::Connection;

/// Foreground reads receive independent, bounded query-engine resources.
pub(crate) enum ReadBudget {
    Report,
    Raw,
    TokenHeadline,
}

/// DuckDB 1.4 registers a path on every open, even with caching disabled.
/// Reapplying the setting clears those entries. Restrict this to a private
/// database between batches, after all preceding file handles have closed.
pub(crate) fn reset_external_file_cache(connection: &Connection) -> crate::Result<()> {
    crate::read_cancel::check()?;
    connection
        .execute_batch("SET enable_external_file_cache = false")
        .map_err(|error| crate::StorageError::Columnar(format!("reset DuckDB file cache: {error}")))
}

/// Apply the read budget before DuckDB initializes its worker pool and buffers.
/// The memory bound covers DuckDB-managed memory; reads never spill to disk.
pub(crate) fn open_read_in_memory(budget: ReadBudget) -> duckdb::Result<Connection> {
    let (threads, memory) = match budget {
        ReadBudget::Report => (2, "512MiB"),
        ReadBudget::Raw | ReadBudget::TokenHeadline => (1, "64MiB"),
    };
    let config = Config::default()
        .enable_autoload_extension(/*enabled*/ false)?
        .threads(threads)?
        .max_memory(memory)?
        .with("temp_directory", "")?
        .with("max_temp_directory_size", "0B")?;
    // Raw history spans many short-lived statements. Keeping previous files
    // in the external cache defeats the per-batch working set.
    let config = match budget {
        ReadBudget::Raw => config.with("enable_external_file_cache", "false")?,
        ReadBudget::Report | ReadBudget::TokenHeadline => config,
    };
    Connection::open_in_memory_with_flags(config)
}

/// Background-only report construction. The publisher owns and cleans up both
/// private paths; ordinary database tables can evict buffers within this budget.
pub(crate) fn open_background_report(database: &Path, spill: &Path) -> duckdb::Result<Connection> {
    let config = Config::default()
        .enable_autoload_extension(/*enabled*/ false)?
        .threads(/*thread_num*/ 1)?
        .max_memory("512MiB")?
        .with("temp_directory", spill.to_string_lossy())?
        .with("max_temp_directory_size", "8GiB")?;
    Connection::open_with_flags(database, config)
}

/// One publication or retention step can touch many short-lived Parquet
/// batches. Never keep file blocks from earlier batches until the step ends.
pub(crate) fn open_maintenance() -> duckdb::Result<Connection> {
    let config = Config::default()
        .enable_autoload_extension(/*enabled*/ false)?
        .threads(/*thread_num*/ 1)?
        .max_memory("512MiB")?
        .with("enable_external_file_cache", "false")?;
    Connection::open_in_memory_with_flags(config)
}

/// Use the bundled JSON and Parquet support without downloading extensions.
pub(crate) fn open_in_memory() -> duckdb::Result<Connection> {
    let config = Config::default().enable_autoload_extension(/*enabled*/ false)?;
    // Keep external access available for the local immutable Parquet files.
    Connection::open_in_memory_with_flags(config)
}
