#!/usr/bin/env bash
# Invoke inside run_isolated_workspace_tests.sh after entering the test namespace.
set -eu
set -o pipefail
# Cargo test binaries run in debug/deps. Supply their packaged fallback for
# Linux environments where the system helper cannot be used.
cargo build --manifest-path codex-rs/Cargo.toml --locked -p codex-bwrap --bin bwrap
helper="$CARGO_TARGET_DIR/debug/bwrap"
resources="$CARGO_TARGET_DIR/debug/codex-resources"
"$helper" --help | grep -F -- --as-pid-1 >/dev/null
mkdir -- "$resources"
ln -- "$helper" "$resources/bwrap"
fixture=$(stat -c '%d:%i' -- "$resources/bwrap")
cleanup_sandbox_fixture() {
    if [[ $(stat -c '%d:%i' -- "$resources/bwrap") == "$fixture" ]]; then
        unlink -- "$resources/bwrap"
        rmdir -- "$resources"
    fi
}
trap cleanup_sandbox_fixture EXIT
python3 scripts/run_multi1_verified_tests.py --locked --retries 0 --test-threads 4 "$@"
