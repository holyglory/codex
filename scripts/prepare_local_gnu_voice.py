#!/usr/bin/env python3
"""Build and copy the voice SDK and runtime for local GNU release tests."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

from local_native_artifacts import require, source_identity


ROOT = Path(__file__).resolve().parents[1]
TARGET = "x86_64-unknown-linux-gnu"
RUNTIME = "native_runtime_linux_x86_64"
SDK = f"{RUNTIME}_sdk"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    output = parser.parse_args().output.resolve()
    require(not output.exists(), "Preserve the previous GNU voice handoff")
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    source = source_identity(ROOT, commit)
    subprocess.run(
        [
            sys.executable,
            ".github/scripts/run_bazel.py",
            "--batch",
            "build",
            "--config=ci",
            "--config=release",
            "--remote_download_toplevel",
            "//third_party/voice:native_sdk",
            "//third_party/voice:native_runtime",
        ],
        cwd=ROOT,
        check=True,
    )
    bazel_outputs = ROOT / "bazel-bin/third_party/voice"
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="gnu-voice-", dir=output.parent) as temp:
        handoff = Path(temp) / "handoff"
        shutil.copytree(bazel_outputs / SDK, handoff / SDK)
        shutil.copytree(bazel_outputs / RUNTIME, handoff / RUNTIME)
        subprocess.run(
            [
                sys.executable,
                "third_party/voice/cargo_ci.py",
                "stage",
                "--target",
                TARGET,
                "--sdk",
                str(handoff / SDK),
                "--runtime",
                str(handoff / RUNTIME),
                "--output",
                str(Path(temp) / "verified"),
            ],
            cwd=ROOT,
            env={**os.environ, "GITHUB_SHA": commit},
            check=True,
        )
        require(
            source_identity(ROOT, commit) == source, "Voice producer source changed"
        )
        handoff.rename(output)


if __name__ == "__main__":
    main()
