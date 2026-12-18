//! The real child binary, with a shorter private deadline for deterministic
//! failure injection. No simulated memory pressure in the serving process.
use super::*;
use codex_app_server_protocol::ServerDiagnosticsParams;
use codex_app_server_protocol::ServerDiagnosticsResponse;
use pretty_assertions::assert_eq;
use std::process::Stdio;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::process::ChildStdin;
use tokio::process::ChildStdout;
use tokio::process::Command;

pub(super) async fn local_process(server: &mut TestAppServer) -> Result<PathBuf> {
    let diagnostics: ServerDiagnosticsResponse = server
        .request(|request_id| ClientRequest::ServerDiagnostics {
            request_id,
            params: ServerDiagnosticsParams::default(),
        })
        .await?;
    let pid = diagnostics.process.id;
    for task in std::fs::read_dir(format!("/proc/{pid}/task"))? {
        let Ok(children) = std::fs::read_to_string(task?.path().join("children")) else {
            continue;
        };
        for id in children.split_ascii_whitespace() {
            let path = PathBuf::from(format!("/proc/{id}"));
            if let Ok(cmdline) = std::fs::read(path.join("cmdline"))
                && cmdline.ends_with(b"\0--codex-internal-usage-worker\0local\0")
            {
                return Ok(path);
            }
        }
    }
    anyhow::bail!("no isolated local usage worker for the live response")
}

#[tokio::test]
async fn review_worker_enforces_memory_deadline_and_abandoned_pipe() -> Result<()> {
    let home = TempDir::new()?;
    let mut store = UsageStore::open(home.path())?;
    for id in 0..96 {
        let fact = fixture_fact(
            &format!("op-{id}"),
            "agent",
            "turn",
            "repo",
            /*base*/ 100,
            /*tokens*/ 1,
        )
        .with_activity(format!("activity-{id}"), "implementation");
        store.append_record(fact)?;
    }
    UsagePublisher::open_at(store.root())?.publish_batch(JournalReadLimits {
        max_bytes: 1024 * 1024,
        max_entries: 128,
    })?;
    let pin = store.root().join(".readers.lock");
    drop(store);
    let issue = async |input: &mut ChildStdin,
                       budget: Duration,
                       cursor: Option<&str>|
           -> Result<()> {
        let args =
            json!({"action":"performance_review","scope":"current_chat","outcome_cursor":cursor});
        let home = home.path().as_os_str();
        let bytes = serde_json::to_vec(&(home, home, "agent", 12_000, args))?;
        input.write_u64(u64::try_from(budget.as_nanos())?).await?;
        input.write_u32(u32::try_from(bytes.len())?).await?;
        input.write_all(&bytes).await?;
        Ok(())
    };
    let reply = async |out: &mut ChildStdout| -> Result<Value> {
        let length = out.read_u32().await?;
        anyhow::ensure!((1..=12_064).contains(&length), "invalid review frame");
        let mut bytes = vec![0; length as usize];
        out.read_exact(&mut bytes).await?;
        let result: Result<Value, String> = serde_json::from_slice(&bytes)?;
        result.map_err(anyhow::Error::msg)
    };
    let timeout_budget = Duration::from_secs(15);
    for exit in [124, 0] {
        let mut child = Command::new(codex_utils_cargo_bin::cargo_bin("codex-app-server")?)
            .args(["--codex-internal-usage-worker", "tool"])
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut input = child.stdin.take().context("missing worker stdin")?;
        let mut output = child.stdout.take().context("missing worker stdout")?;
        issue(&mut input, timeout_budget, /*cursor*/ None).await?;
        let first = timeout(timeout_budget, reply(&mut output)).await??;
        let next = first["outcomes"]["nextCursor"]
            .as_str()
            .context("multi-page review")?;
        let pid = child.id().context("worker exited early")?;
        let limits = std::fs::read_to_string(format!("/proc/{pid}/limits"))?;
        let address_space = limits
            .lines()
            .find_map(|line| line.strip_prefix("Max address space"))
            .context("worker address-space limit")?;
        let bounds = address_space
            .split_ascii_whitespace()
            .take(2)
            .map(str::parse::<u64>)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(bounds.len(), 2);
        assert!(bounds.iter().all(|bytes| *bytes <= 8 * 1024 * 1024 * 1024));

        // A continuation only copies the frozen result. A new review must
        // open a reader and block behind this same exclusive lock.
        let lock = std::fs::File::options().read(true).write(true).open(&pin)?;
        lock.try_lock()
            .context("a materialized review retained a source pin")?;
        issue(&mut input, timeout_budget, Some(next)).await?;
        let second = timeout(timeout_budget, reply(&mut output)).await??;
        assert_ne!(
            second["outcomes"]["nextCursor"],
            first["outcomes"]["nextCursor"]
        );
        if exit == 124 {
            issue(&mut input, Duration::from_millis(200), /*cursor*/ None).await?;
        } else {
            issue(&mut input, timeout_budget, /*cursor*/ None).await?;
            drop(input);
        }
        assert_eq!(
            timeout(Duration::from_secs(5), child.wait()).await??.code(),
            Some(exit)
        );
    }
    Ok(())
}
