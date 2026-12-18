//! Keep Parquet readers local to one statement on a private query or publication database.
use std::path::Path;

use duckdb::Connection;

use crate::Result;
use crate::global_review_cancel::GlobalReviewCancellation;
use crate::reader_query::parquet_source;
use crate::reader_query::query_error;
use crate::review_state::invalid;
use crate::review_storage::parquet_batches;

pub(super) struct Inputs<'a> {
    pub(super) connection: &'a Connection,
    pub(super) root: &'a Path,
    pub(super) cancellation: Option<&'a GlobalReviewCancellation>,
}

impl Inputs<'_> {
    /// Gather a side input before applying any global winners, deltas or
    /// rollup predicates. Keep small foreground inputs lazy.
    pub(super) fn source(
        &self,
        table: &str,
        files: &[String],
        columns: &[(&str, &str)],
    ) -> Result<String> {
        let directory = self.root.join("segments");
        // Even a single correction file could consume the whole metadata
        // budget. Close its reader before joining any contribution batch.
        if !files.is_empty()
            && (self.cancellation.is_some()
                || files.len() > crate::review_storage::MAX_PARQUET_FILES)
        {
            let batches = parquet_batches(self.root, files, || {
                self.cancellation
                    .map_or_else(crate::read_cancel::check, GlobalReviewCancellation::check)
            })?;
            self.materialize(table, &batches, |batch, _| {
                parquet_source(&directory, batch, columns)
            })?;
            return Ok(format!("SELECT * FROM {table}"));
        }
        parquet_source(&directory, files, columns)
    }

    /// Materialize only after the caller has resolved any cross-batch
    /// dependencies. The first batch owns the journal overlay, even if the
    /// immutable input is empty. CTAS affected-row counts are unreliable.
    pub(super) fn materialize(
        &self,
        table: &str,
        batches: &[&[String]],
        source: impl Fn(&[String], bool) -> Result<String>,
    ) -> Result<()> {
        let check = || {
            self.cancellation.map_or_else(
                crate::read_cancel::check,
                GlobalReviewCancellation::check_stage,
            )
        };
        let count = |name| {
            check()?;
            self.connection
                .query_row(&format!("SELECT count(*) FROM {name}"), [], |row| {
                    row.get::<_, u64>(0)
                })
                .map_err(query_error)
        };
        let mut expected = 0_u64;
        for (index, batch) in batches.iter().enumerate() {
            check()?;
            if batches.len() > 1 && !batch.is_empty() {
                crate::duckdb_connection::reset_external_file_cache(self.connection)?;
            }
            let rows = source(batch, index == 0)?;
            self.connection
                .execute_batch(&format!("CREATE TEMP TABLE input_batch AS {rows}"))
                .map_err(query_error)?;
            expected = expected
                .checked_add(count("input_batch")?)
                .ok_or_else(|| invalid("report input row count overflow"))?;
            let write = if index == 0 {
                format!("CREATE TABLE {table} AS")
            } else {
                format!("INSERT INTO {table} BY NAME")
            };
            check()?;
            self.connection
                .execute_batch(&format!(
                    "{write} SELECT * FROM input_batch; DROP TABLE input_batch"
                ))
                .map_err(query_error)?;
        }
        if count(table)? != expected {
            return Err(invalid("incomplete report input"));
        }
        Ok(())
    }
}
