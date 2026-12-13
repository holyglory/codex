use pretty_assertions::assert_eq;
use tempfile::tempdir;

use super::*;
use crate::UsageJournal;
use crate::UsageReader;
use crate::UsageRecord;
use crate::UsageTotals;

#[test]
fn publication_and_shutdown_progress_while_retention_and_readers_are_outstanding() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let event = |index| {
        UsageRecord::new(
            format!("usage-{index}"),
            index,
            /*input_tokens*/ 1,
            /*output_tokens*/ 0,
        )
    };
    journal.append_record(event(/*index*/ 1))?;
    UsagePublisher::open_at(root)?.publish_batch(PUBLICATION_LIMITS)?;
    let first = UsageReader::open_at(root)?;
    journal.append_record(event(/*index*/ 2))?;

    std::thread::scope(|scope| -> Result<()> {
        let (wake, receiver) = mpsc::sync_channel(/*bound*/ 1);
        let (warm, _ready) = mpsc::channel();
        let (maintenance, requests) = mpsc::sync_channel(/*bound*/ 1);
        let (headline, published) = mpsc::sync_channel(/*bound*/ 1);
        let (global, _globals) = mpsc::sync_channel(/*bound*/ 1);
        let (stopped, shutdown) = mpsc::channel();
        let worker = scope.spawn(move || {
            publish_until_shutdown(
                root.to_path_buf(),
                receiver,
                warm,
                maintenance,
                headline,
                global,
                Instant::now(),
            );
            let _ = stopped.send(());
        });
        let timeout = Duration::from_secs(/*secs*/ 10);
        // Hold the real handoff open until shutdown. Neither a slow retention
        // scan nor a pinned old generation may gate the next publication.
        let retention = requests.recv_timeout(timeout).expect("retention requested");
        assert_eq!(retention.kind, MaintenanceKind::Retention);
        published
            .recv_timeout(timeout)
            .expect("initial publication");
        let second = UsageReader::open_at(root)?;

        let (stop, ending) = mpsc::channel::<()>();
        let notify = wake.clone();
        let events = &journal;
        let capture = scope.spawn(move || -> Result<()> {
            for index in 3..=4_096 {
                events.append_record(event(index))?;
                let _ = notify.try_send(());
                if ending.recv_timeout(Duration::from_millis(/*millis*/ 5))
                    != Err(mpsc::RecvTimeoutError::Timeout)
                {
                    break;
                }
            }
            Ok(())
        });
        let progress = published.recv_timeout(timeout);
        drop(stop);
        capture.join().expect("capture stopped")?;
        progress.expect("publication during continuous capture");

        let target = journal.checkpoint()?;
        let deadline = Instant::now() + timeout;
        let latest = loop {
            let reader = UsageReader::open_at(root)?;
            if reader.manifest().watermark == target.sequence {
                break reader;
            }
            published
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("drain acknowledged events");
        };
        drop(wake);
        let joined = shutdown.recv_timeout(timeout);
        drop(retention);
        worker.join().expect("publisher joined");
        joined.expect("shutdown independent of retention completion");

        assert!(target.sequence > 2);
        for (reader, records) in [(&first, 1), (&second, 2), (&latest, target.sequence)] {
            let projection =
                crate::review_projection::load_review_projection(root, reader.manifest())?
                    .expect("pinned projection");
            assert_eq!(projection.watermark.sequence, records);
            assert_eq!(
                reader.totals(crate::TimeRange::all(), &crate::UsageFilter::default())?,
                UsageTotals {
                    records,
                    input_tokens: records as i64,
                    ..UsageTotals::default()
                }
            );
        }
        Ok(())
    })
}
