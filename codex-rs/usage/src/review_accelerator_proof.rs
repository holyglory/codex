//! A proof belongs to the immutable contribution runs in the checksummed
//! index. Removing whole runs preserves uniqueness. Adding rows must either
//! extend the proof or discard it before publishing the new index.
use std::collections::BTreeMap;
use std::path::Path;

use duckdb::Connection;
use serde::Deserialize;
use serde::Serialize;

use super::Fragment;
use super::Run;
use super::Selection;
use crate::JournalCheckpoint;
use crate::RecordIdEntry;
use crate::UsageManifest;
use crate::UsageReader;
use crate::id_hash;
use crate::id_index::ID_HASH_VERSION;
use crate::id_index::exact_id_lookup;
use crate::review_storage::MAX_PARQUET_FILES;
use crate::review_storage::parquet_source;

const MAX_OLD_IDS: usize = 16_384;
const MAX_APPEND_ROWS: usize = 16_384;
const MAX_ID_BYTES: usize = 1_024;
// Admission advances even during idle periods. Prove a little extra history
// so that the next small advance need not invalidate an otherwise useful run.
const LOOKAHEAD_MS: i64 = 5 * 60 * 1_000;

#[derive(Deserialize, Serialize)]
pub(super) struct Proof {
    pub(super) through: i64,
    hash_version: u32,
    // Hashes can only rule out a collision. A hit always falls back to exact
    // duplicate selection, even if it is merely a routing hash collision.
    hashes: Vec<u64>,
}

pub(super) struct Selected {
    proof: Proof,
    append_start: usize,
}

impl Proof {
    pub(super) fn covers(&self, cutoff: i64) -> bool {
        self.hash_version == ID_HASH_VERSION && self.through >= cutoff
    }

    pub(super) fn build(
        root: &Path,
        manifest: &UsageManifest,
        runs: &[Run],
        cutoff: i64,
    ) -> Option<Self> {
        let through = cutoff.saturating_add(LOOKAHEAD_MS);
        let files = runs
            .iter()
            .filter(|run| run.first < through)
            .map(|run| run.file.clone())
            .collect::<Vec<_>>();
        let mut old = BTreeMap::new();
        if !files.is_empty() {
            let db = crate::duckdb_connection::open_maintenance().ok()?;
            for batch in files.chunks(MAX_PARQUET_FILES) {
                let source = parquet_source(root, batch).ok()?;
                let limit = MAX_OLD_IDS + 1 - old.len();
                let mut statement = db.prepare(&format!(
                    "SELECT CASE WHEN octet_length(encode(record_id)) <= {MAX_ID_BYTES} \
                            THEN record_id END, source_sequence \
                     FROM {source} WHERE observed_at_ms < {through} LIMIT {limit}"
                )).ok()?;
                let mut rows = statement.query([]).ok()?;
                while let Some(row) = rows.next().ok()? {
                    let id = row.get::<_, String>(0).ok()?;
                    let sequence = row.get::<_, u64>(1).ok()?;
                    if old.len() == MAX_OLD_IDS || old.insert(id, sequence).is_some() {
                        return None;
                    }
                }
            }
        }
        // Every newer observation still has its exact ID in this pinned
        // raw index. A retained old row can also still be there, but only
        // at its own sequence. A different sequence proves ID reuse.
        if !old.is_empty() {
            let checkpoint = JournalCheckpoint {
                sequence: manifest.watermark,
                byte_offset: manifest.journal_byte_offset,
            };
            let raw = crate::load_id_index(root, manifest.id_index_file.as_deref(), checkpoint).ok()?;
            // The manifest owns this exact run list. Correction-only or
            // replay-only batches can advance its journal checkpoint without
            // adding observations or replacing the raw index descriptor.
            if raw.complete_from_sequence != 1
                || raw.retained_from_at_ms.is_some_and(|floor| floor > cutoff)
                || raw.runs.iter().any(|run| run.retained_from_at_ms.is_some_and(|floor| floor > cutoff))
            {
                return None;
            }
            let found = exact_id_lookup::lookup::<RecordIdEntry>(
                root,
                &raw.runs,
                &old.keys().cloned().collect(),
                id_hash,
                exact_id_lookup::Duplicates::Reject,
                |_| Ok(true),
            ).ok()?;
            if found.iter().any(|(id, entry)| old.get(id) != Some(&entry.first_sequence)) {
                return None;
            }
        }
        let mut hashes = old.keys().map(|id| id_hash(id)).collect::<Vec<_>>();
        hashes.sort_unstable();
        Some(Self { through, hash_version: ID_HASH_VERSION, hashes })
    }

    pub(super) fn select(mut self, append_start: usize, tail: &[Fragment]) -> Selected {
        // Appends need to be on the admitted side of the *reader's* floor.
        // A late observation outside it would need a new proof of its own.
        for fragment in tail {
            self.through = self.through.min(fragment.min_observed_at_ms);
        }
        Selected { proof: self, append_start }
    }

    fn excludes(&self, id: &str) -> bool {
        self.hashes.binary_search(&id_hash(id)).is_err()
    }

    pub(super) fn excludes_append(&self, root: &Path, db: &Connection, files: &[String]) -> Option<()> {
        if files.is_empty() || self.hashes.is_empty() {
            return Some(());
        }
        let source = parquet_source(root, files).ok()?;
        let limit = MAX_APPEND_ROWS + 1;
        let mut statement = db.prepare(&format!(
            "SELECT CASE WHEN octet_length(encode(record_id)) <= {MAX_ID_BYTES} \
                    THEN record_id END FROM {source} LIMIT {limit}"
        )).ok()?;
        let mut rows = statement.query([]).ok()?;
        let mut count = 0;
        while let Some(row) = rows.next().ok()? {
            count += 1;
            if count > MAX_APPEND_ROWS || !self.excludes(&row.get::<_, String>(0).ok()?) {
                return None;
            }
        }
        Some(())
    }
}

/// Check the still-unclustered suffix and the already reconciled journal
/// before ReportQuery takes the selected file vectors. Never use a partial
/// proof to suppress the normal first-write winner selection.
pub(crate) fn exact_record_ids(reader: &UsageReader, selected: &Selection, db: &Connection) -> bool {
    let Some(Selected { proof, append_start }) = &selected.proof else {
        return false;
    };
    let Some(cutoff) = reader.manifest.raw_admission_cutoff_at_ms else {
        return false;
    };
    proof.covers(cutoff)
        && reader.records.iter().all(|row| proof.excludes(&row.id))
        && selected.contributions.get(*append_start..).is_some_and(|files| {
            proof.excludes_append(&reader.root, db, files).is_some()
        })
}
