"""Select sandboxed native V8 inputs for a Cargo build."""

import os
import sys

# The pinned Windows packaging workflow imports this separately for ARM64.
from .published_v8 import fetch_codex_v8_artifacts as fetch_codex_v8_artifacts
from .targets import REPO_ROOT

sys.path.insert(0, str(REPO_ROOT / "codex-rs/scripts"))

import build_cargo_v8


def cargo_v8_env(target: str) -> dict[str, str]:
    if os.environ.get("V8_FROM_SOURCE") in {"true", "1", "yes"}:
        return {}

    archive = os.environ.get("RUSTY_V8_ARCHIVE")
    binding = os.environ.get("RUSTY_V8_SRC_BINDING_PATH")
    if bool(archive) != bool(binding):
        raise RuntimeError(
            "Set RUSTY_V8_ARCHIVE and RUSTY_V8_SRC_BINDING_PATH together."
        )
    if os.environ.get("RUSTY_V8_SKIP_DOWNLOAD") in {"true", "1", "yes"}:
        raise RuntimeError("Unset RUSTY_V8_SKIP_DOWNLOAD to link the selected archive.")
    if archive:
        return {}
    return build_cargo_v8.cargo_env(target)
