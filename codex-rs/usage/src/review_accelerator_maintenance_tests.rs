use pretty_assertions::assert_eq;

use super::*;

#[test]
fn medium_merges_preserve_page_coverage_order_and_pinned_inputs() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    let mut writer = Writer::acquire(root)?.unwrap();
    let family = Family::Contributions;
    let quarter = family.max_rows() / MEDIUM_FAN_IN as u64;
    let first = MEDIUM_THRESHOLD - MEDIUM_FAN_IN - 2;
    let suffix = first + MEDIUM_FAN_IN;
    let mut index = Index {
        prefix: Some(Prefix {
            pages: vec!["committed-page".into()],
            last_rows: 1,
            tail: Vec::new(),
        }),
        ..Index::default()
    };
    let db =
        crate::duckdb_connection::open_read_in_memory(ReadBudget::Report).map_err(query_error)?;
    // Exactly four maximum-share appends between larger history and the
    // pending small suffix. Keep the fixture narrow and highly compressible.
    for i in 0..MEDIUM_THRESHOLD {
        let count = if i < first {
            quarter + 1
        } else if i < suffix {
            quarter
        } else {
            1
        };
        let timestamp = (MEDIUM_THRESHOLD - i) as i64;
        let run = writer.write_run(
            storage::Contents::Parquet,
            &mut [format!("source-{i:03}.parquet")],
            count,
            timestamp,
            timestamp,
            |path| {
                let path = quoted(&path.to_string_lossy());
                db.execute_batch(&format!(
                    "COPY (SELECT true has_measurement, 'thread' thread_id,
                        {timestamp}::BIGINT observed_at_ms FROM range({count}))
                     TO {path} (FORMAT PARQUET, COMPRESSION ZSTD)"
                ))
                .map_err(query_error)?;
                Ok(())
            },
        )?;
        index.contributions.push(run);
    }

    assert!(merge_inputs(&index.contributions[..MEDIUM_THRESHOLD - 1], family).is_none());
    let mut blocked = index.contributions.clone();
    blocked[first].source_count = MAX_SOURCES / MEDIUM_FAN_IN + 1;
    assert!(merge_inputs(&blocked, family).is_none());
    blocked[first] = writer.write_run(
        storage::Contents::Parquet,
        &mut ["oversized.parquet".into()],
        quarter,
        /*first*/ 1,
        /*last*/ 1,
        |path| {
            crate::storage_file::create_new(path)?
                .set_len(family.batch_bytes() / MEDIUM_FAN_IN as u64 + 1)?;
            Ok(())
        },
    )?;
    assert!(merge_inputs(&blocked, family).is_none());

    writer.publish(&mut index)?;
    let previous = storage::load(root).unwrap();
    let old = &previous.contributions[first];
    let pin = old.pin(root).unwrap();
    let old_path = segment_path(root, &old.file)?;
    let mut builder = Builder {
        writer,
        index,
        connection: Some(db),
        started: Instant::now(),
        covered: HashSet::new(),
        publication: Publication::OnCompletion { staged: 0 },
    };
    assert!(!builder.coalesce(family)?);
    assert_eq!(
        storage::digest(&storage::load(root).unwrap())?,
        storage::digest(&previous)?
    );
    builder.checkpoint()?;
    let published = storage::load(root).unwrap();
    let runs = &published.contributions;
    assert!(merge_inputs(runs, family).is_none());
    let merged = &runs[first];
    // The full page commitment, large history and trailing small runs
    // must be unchanged in the published generation.
    let mut expected = previous;
    expected
        .contributions
        .splice(first..suffix, [merged.clone()]);
    assert_eq!(storage::digest(&published)?, storage::digest(&expected)?);
    let sources = (first..suffix)
        .map(|i| format!("source-{i:03}.parquet"))
        .collect::<Vec<_>>();
    assert_eq!(merged.sources(root)?, sources);
    assert_eq!(
        (merged.rows, merged.first, merged.last),
        (family.max_rows(), 3, 6)
    );
    let path = quoted(&segment_path(root, &merged.file)?.to_string_lossy());
    let misplaced: u64 = builder
        .connection
        .as_ref()
        .unwrap()
        .query_row(
            &format!(
                "SELECT count(*) FROM read_parquet({path}, file_row_number=true)
                  WHERE observed_at_ms != 3 + file_row_number // {quarter}"
            ),
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    assert_eq!(misplaced, 0);
    drop(builder.connection.take());
    builder.writer.sweep(&published)?;
    assert_eq!(rows(&old_path)?, quarter);
    drop(pin);
    builder.writer.sweep(&published)?;
    assert!(!old_path.exists());
    Ok(())
}
