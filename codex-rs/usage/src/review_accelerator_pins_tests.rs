use std::fs;
use std::process::Command;

use pretty_assertions::assert_eq;
use rustix::fs::inotify;

use super::*;
use crate::Result;
use crate::review_accelerator::storage;

#[test]
fn overlapping_leases_share_the_process_pin_budget() -> Result<()> {
    // The limit and live registry are process-wide. Isolate this pressure
    // test from other reports without changing the runner's file limits.
    const CHILD: &str = "CODEX_USAGE_TEST_REVIEW_PINS";
    if std::env::var_os(CHILD).is_none() {
        let name =
            "review_accelerator::pins::tests::overlapping_leases_share_the_process_pin_budget";
        let result = Command::new(std::env::current_exe()?)
            .args(["--exact", name])
            .env(CHILD, "1")
            .output()?;
        assert!(
            result.status.success() && String::from_utf8_lossy(&result.stdout).contains(name),
            "{result:?}"
        );
        return Ok(());
    }

    let soft = inherited_limit().unwrap().min(1_024);
    let budget = lease_budget(soft);
    let count = if soft == 1_024 { 768 } else { soft / 2 };
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    let mut writer = storage::Writer::acquire(root)?.unwrap();
    let mut index = Index::default();
    for i in 0..=count {
        index.contributions.push(writer.write_run(
            storage::Contents::Parquet,
            &mut [format!("source-{i}")],
            /*rows*/ 1,
            /*first*/ 0,
            /*last*/ 1,
            |path| {
                fs::write(path, b"data")?;
                Ok(())
            },
        )?);
    }
    let replacement = index.contributions.pop().unwrap();
    let retired = root.join("segments").join(&index.contributions[0].file);
    let mut readers = Vec::new();
    for _ in 0..4 {
        let mut active = Primaries::new();
        for (i, run) in index.contributions.iter().enumerate() {
            let (pin, sources) = run.pin_sources(root).unwrap();
            assert_eq!(sources, vec![format!("source-{i}")]);
            active.insert(run.file.clone(), pin);
        }
        // The first selection already opened and verified these markers.
        // A second open would return the same Arc on Unix, so watch the I/O.
        let watch = inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC)
            .expect("watch primary pins");
        inotify::add_watch(
            &watch,
            root.join("clustered-review"),
            inotify::WatchFlags::OPEN,
        )
        .expect("watch marker opens");
        let lease = PinnedIndex::retain_with_budget(root, index.clone(), &active, budget).unwrap();
        assert_eq!(
            rustix::io::read(&watch, &mut [0_u8; 1024]),
            Err(rustix::io::Errno::AGAIN)
        );
        for (run, lock) in index.runs().zip(&lease.pins) {
            assert!(Arc::ptr_eq(&active[&run.file], lock));
        }
        readers.push(lease);
    }
    // A replacement still serves a fresh query. It cannot consume the
    // reserve as a new lease until the last owner of the old pin is gone.
    index.contributions[0] = replacement;
    let retain = || PinnedIndex::retain_with_budget(root, index.clone(), &Primaries::new(), budget);
    assert!(retain().is_none());
    let (active, _) = index.contributions[0].pin_sources(root).unwrap();
    readers.truncate(1);
    assert!(retain().is_none());
    // Reusing every verified lock must still respect the tighter budget
    // while a lease for the previous generation holds the retired file.
    let selected = index
        .runs()
        .map(|run| (run.file.clone(), run.pin_sources(root).unwrap().0))
        .collect();
    assert!(PinnedIndex::retain_with_budget(root, index.clone(), &selected, budget).is_none());
    drop(selected);
    writer.sweep(&index)?;
    assert!(retired.is_file());
    drop(readers);
    let new = retain().unwrap();
    assert!(Arc::ptr_eq(&active, &new.pins[0]));
    writer.sweep(&index)?;
    assert!(!retired.exists());
    drop(active);
    drop(new);
    assert!(LIVE.lock().unwrap().is_empty());
    Ok(())
}
