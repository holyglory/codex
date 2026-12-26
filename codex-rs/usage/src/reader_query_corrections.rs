//! Resolve correction identities globally before joining any target records.
use std::path::Path;

use duckdb::Connection;

use super::CORRECTION_COLUMNS;
use super::key_windows;
use super::parquet_batches;
use super::parquet_source;
use super::query_error;
use crate::Result;
use crate::UsageCorrection;
use crate::UsageManifest;

/// Raw and Corrected each include the base observation exactly once.
/// AdditionalDeltas carries only changes from another correction window.
pub(crate) enum Contribution {
    Raw,
    Corrected,
    AdditionalDeltas,
}

/// Visit one bounded batch of signed corrections at a time. Except for Raw,
/// the visitor can join the temporary deltas table by record_id. The table
/// exists only for this invocation and includes one sum per target.
pub(crate) fn for_each_correction_batch(
    root: &Path,
    connection: &Connection,
    manifest: &UsageManifest,
    tail: &[UsageCorrection],
    mut visit: impl FnMut(Contribution) -> Result<()>,
) -> Result<()> {
    let files = &manifest.correction_files;
    if files.is_empty() && tail.is_empty() {
        return visit(Contribution::Raw);
    }
    let batches = parquet_batches(root, files, crate::read_cancel::check)?;
    let mut contribution = Contribution::Corrected;
    key_windows(
        |window| {
            let mut add = |correction: UsageCorrection| {
                if !manifest.expired_correction_ids.contains(&correction.id) {
                    let bytes = correction.id.capacity()
                        + correction.record_id.capacity()
                        + correction.reason.capacity();
                    window.insert(correction.id.clone(), correction, bytes, |old, new| {
                        new.observed_at < old.observed_at
                    });
                }
            };
            for files in &batches {
                crate::duckdb_connection::reset_external_file_cache(connection)?;
                let sql = parquet_source(&root.join("segments"), files, CORRECTION_COLUMNS)?;
                let mut statement = connection.prepare(&sql).map_err(query_error)?;
                let rows = statement
                    .query_map([], |row| {
                        Ok(UsageCorrection {
                            id: row.get(0)?,
                            record_id: row.get(1)?,
                            observed_at: row.get(2)?,
                            input_tokens_delta: row.get(3)?,
                            cached_input_tokens_delta: row.get(4)?,
                            output_tokens_delta: row.get(5)?,
                            reasoning_output_tokens_delta: row.get(6)?,
                            reason: String::new(),
                        })
                    })
                    .map_err(query_error)?;
                for (index, row) in rows.enumerate() {
                    if index % 1024 == 0 {
                        crate::read_cancel::check()?;
                    }
                    add(row.map_err(query_error)?);
                }
            }
            for correction in tail {
                add(correction.clone());
            }
            Ok(())
        },
        |winners| {
            if winners.is_empty() {
                return visit(Contribution::Raw);
            }
            let rows = winners
                .into_values()
                .map(|(row, _)| row)
                .collect::<Vec<_>>();
            let source = crate::report_query::foreground_tail(
                connection,
                "raw_corrections",
                CORRECTION_COLUMNS,
                &rows,
            )?;
            drop(rows);
            crate::read_cancel::check()?;
            connection.execute_batch(&format!(
                    "CREATE TEMP TABLE deltas AS SELECT record_id, sum(input_tokens_delta) input_tokens, \
                     sum(cached_input_tokens_delta) cached_input_tokens, sum(output_tokens_delta) output_tokens, \
                     sum(reasoning_output_tokens_delta) reasoning_output_tokens FROM ({source}) \
                     GROUP BY record_id; DROP TABLE raw_corrections"
                )).map_err(query_error)?;
            visit(std::mem::replace(
                &mut contribution,
                Contribution::AdditionalDeltas,
            ))?;
            connection
                .execute_batch("DROP TABLE deltas")
                .map_err(query_error)?;
            Ok(())
        },
    )
}

/// Accumulate only the targets in the one fragment about to be retired.
/// A target can have distinct adjustments in multiple ID windows.
pub(crate) fn retirement_deltas(
    root: &Path,
    connection: &Connection,
    manifest: &UsageManifest,
    targets: &str,
) -> Result<()> {
    connection
        .execute_batch(&format!(
            "CREATE TEMP TABLE retirement_deltas AS SELECT DISTINCT record_id, \
         0::HUGEINT i, 0::HUGEINT c, 0::HUGEINT o, 0::HUGEINT r FROM ({targets}) WHERE {}",
            !manifest.correction_files.is_empty()
        ))
        .map_err(query_error)?;
    // Deduplicate by correction ID *before* selecting targets. The earliest
    // copy may be in another batch and name a different record.
    for_each_correction_batch(root, connection, manifest, &[], |contribution| {
        if !matches!(contribution, Contribution::Raw) {
            connection.execute_batch(
                "UPDATE retirement_deltas AS t SET i=t.i+d.input_tokens, c=t.c+d.cached_input_tokens, \
                 o=t.o+d.output_tokens, r=t.r+d.reasoning_output_tokens \
                 FROM deltas d WHERE t.record_id=d.record_id"
            ).map_err(query_error)?;
        }
        Ok(())
    })
}
