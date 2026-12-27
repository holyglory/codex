use super::TailReader;
use super::interrupted_turn_context;
use codex_protocol::protocol::TurnContextItem;
use pretty_assertions::assert_eq;
use serde_json::json;
use std::io;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;

// Model a multi-GiB file without allocating it. The daemon journey can prove that
// a turn resumed, but only a guarded reader can detect a read of the old prefix.
struct LargeHistory(io::Cursor<Vec<u8>>);

impl Read for LargeHistory {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

impl Seek for LargeHistory {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        const PREFIX: u64 = 12 * 1024 * 1024 * 1024;
        let pos = match pos {
            SeekFrom::Start(offset) => SeekFrom::Start(
                offset
                    .checked_sub(PREFIX)
                    .expect("read before recent history"),
            ),
            other => other,
        };
        Ok(PREFIX + self.0.seek(pos)?)
    }
}

#[test]
fn daemon_continuation_reads_only_the_latest_turn_across_a_checkpoint() -> anyhow::Result<()> {
    let context: TurnContextItem = serde_json::from_value(json!({
        "turn_id":"original", "root_turn_id":"root", "cwd":std::env::current_dir()?,
        "approval_policy":"never", "sandbox_policy":{"type":"read-only"}, "model":"mock"
    }))?;
    let mut tail = vec![b'\n'; 256 * 1024];
    serde_json::to_writer(
        &mut tail,
        &json!({
            "timestamp":"2026-01-01T00:00:00Z", "type":"event_msg",
            "payload":{"type":"task_started","turn_id":"original"}
        }),
    )?;
    tail.push(b'\n');
    let after_start = tail.len();
    for (kind, payload) in [
        ("turn_context", serde_json::to_value(&context)?),
        (
            "compacted",
            json!({
                "message":"x".repeat(80_000),"replacement_history":[], "window_number":1
            }),
        ),
        (
            "event_msg",
            json!({"type":"turn_aborted","turn_id":"older","reason":"interrupted"}),
        ),
    ] {
        serde_json::to_writer(
            &mut tail,
            &json!({
                "timestamp":"2026-01-01T00:00:00Z", "type":kind, "payload":payload
            }),
        )?;
        tail.push(b'\n');
    }
    let mut reader = TailReader {
        inner: LargeHistory(io::Cursor::new(tail)),
        bytes_read: 0,
    };
    assert_eq!(
        interrupted_turn_context(&mut reader, "original")?,
        Some(context)
    );
    assert!(reader.bytes_read <= 256 * 1024);

    // Neither a newer context nor a complete checkpoint can prove what happened
    // before it. Reject a schema error and a torn record spanning scanner chunks.
    let (start, suffix) = reader.inner.0.get_ref().split_at(after_start);
    let mut torn_abort = json!({
        "timestamp":"2026-01-01T00:00:00Z", "type":"event_msg",
        "payload":{"type":"turn_aborted","turn_id":"original","reason":"interrupted"},
        "padding":"x".repeat(80_000)
    })
    .to_string();
    torn_abort.pop();
    for corrupt in [
        json!({
            "timestamp":"2026-01-01T00:00:00Z", "type":"event_msg",
            "payload":{"type":"task_complete","turn_id":42}
        })
        .to_string(),
        torn_abort,
    ] {
        let bytes = [start, corrupt.as_bytes(), b"\n", suffix].concat();
        let broken = LargeHistory(io::Cursor::new(bytes));
        assert!(interrupted_turn_context(broken, "original").is_err());
    }

    // A torn final record could conceal a stop. Never fall through to the older start.
    reader.inner.0.get_mut().extend_from_slice(b"{");
    assert!(interrupted_turn_context(&mut reader, "original").is_err());
    Ok(())
}
