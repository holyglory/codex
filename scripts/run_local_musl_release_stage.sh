#!/usr/bin/env bash
# Run one stage of the existing source-bound native release pipeline.
set -euo pipefail

stage=${1:?expected compile, verify, or seal}
repo=$(git rev-parse --show-toplevel)
commit=$(git rev-parse HEAD)
work=${CODEX_NATIVE_RELEASE_DIR:?set the unused native release directory}
target=${TARGET:?set the native target triple}
common=(--source-root "$repo" --commit "$commit" --target "$target")
driver=(python3 "$repo/scripts/local_native_release.py")

case "$stage" in
  compile)
    exec "${driver[@]}" compile "${common[@]}" \
      --cargo-target-dir "${CARGO_TARGET_DIR:?}" --musl-cache "${CODEX_MUSL_CACHE:?}" \
      --zig "${CODEX_MUSL_ZIG:?}" --strip-tool "${CODEX_NATIVE_STRIP:?}" \
      --v8-handoff "${V8_HANDOFF_DIR:?}" --output "$work/compiled"
    ;;
  verify|seal)
    manifest=$(sha256sum "$work/compiled/build-manifest.json")
    common+=(--input "$work/compiled" --manifest-sha256 "${manifest%% *}")
    if [[ "$stage" == verify ]]; then
      exec "${driver[@]}" verify "${common[@]}" --output "$work/verified"
    fi
    verification=$(sha256sum "$work/verified/verification.json")
    if [[ -n "${CODEX_RELEASE_REMINDER_PROOF:-}" ]]; then
      common+=(--reminder-proof "$CODEX_RELEASE_REMINDER_PROOF")
    fi
    exec "${driver[@]}" seal "${common[@]}" \
      --verification "$work/verified" --verification-sha256 "${verification%% *}" \
      --output "$work/sealed"
    ;;
  *)
    echo "Expected compile, verify, or seal, got $stage" >&2
    exit 2
    ;;
esac
