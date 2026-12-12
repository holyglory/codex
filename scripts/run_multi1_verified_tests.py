"""Run GNU release tests with verified native inputs."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import uuid

import build_multi1_local_package as package
from release_identity import v8_input_manifest


@contextmanager
def preparation_lock(path: Path):
    import fcntl

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def prepare_test_v8(environment: dict[str, str], version: str) -> dict:
    inputs = v8_input_manifest(package.git("rev-parse", "HEAD"))
    if package.git("status", "--porcelain", "--", *inputs["paths"]):
        raise RuntimeError("V8 source inputs must match the committed producer inputs")
    environment.pop("V8_FROM_SOURCE", None)
    selected = environment.get("V8_HANDOFF_DIR")
    if selected:
        handoff = Path(selected)
        if not handoff.is_absolute():
            raise RuntimeError(
                "V8_HANDOFF_DIR must be an absolute release handoff path"
            )
        with preparation_lock(handoff.parent / f".{handoff.name}.prepare.lock"):
            return package.prepare_v8(environment, version)

    target = Path(environment.get("CARGO_TARGET_DIR", package.ROOT / "codex-rs/target"))
    cache = target.resolve() / "multi1-test-v8" / package.TARGET / inputs["sha256"]
    current = cache / "current"
    with preparation_lock(cache / ".prepare.lock"):
        if current.is_symlink() and current.resolve().is_dir():
            candidate = {**environment, "V8_HANDOFF_DIR": str(current.resolve())}
            try:
                proof = package.prepare_v8(candidate, version)
            except (
                OSError,
                ValueError,
                KeyError,
                RuntimeError,
                subprocess.CalledProcessError,
            ):
                print(
                    f"Retained invalid V8 test handoff: {current.resolve()}",
                    file=sys.stderr,
                )
            else:
                environment.update(candidate)
                return proof
        elif current.exists() and not current.is_symlink():
            raise RuntimeError("preserve unexpected V8 cache marker")

        # Published generations keep their absolute paths while other tests use
        # them. Failed or invalid generations remain available for diagnosis.
        handoff = cache / f"handoff-{uuid.uuid4().hex}"
        print(f"Preparing source-built GNU V8 test handoff: {handoff}", flush=True)
        candidate = {**environment, "V8_HANDOFF_DIR": str(handoff)}
        proof = package.prepare_v8(candidate, version)
        link = cache / f".current-{uuid.uuid4().hex}"
        link.symlink_to(handoff.name, target_is_directory=True)
        link.replace(current)
        environment.update(candidate)
        return proof


def configure_test_voice(environment: dict[str, str], scratch: Path) -> dict:
    selected = environment.get("GNU_VOICE_INPUTS_DIR")
    if not selected:
        return {}
    source = (package.ROOT / selected).resolve(strict=True)
    runtime = source / "native_runtime_linux_x86_64"
    sdk = source / "native_runtime_linux_x86_64_sdk"
    receipt = json.loads((runtime / "runtime.json").read_text())
    producer = receipt["sourceCommit"]
    source_paths = (
        "third_party/voice",
        ".bazelversion",
        ".bazelrc",
        "BUILD.bazel",
        "MODULE.bazel",
        "MODULE.bazel.lock",
        "scripts/workspace-status.sh",
    )
    if (
        not re.fullmatch(r"[0-9a-f]{40}", producer)
        or package.git("status", "--porcelain", "--", *source_paths)
        or any(
            package.git("rev-parse", f"{producer}:{path}")
            != package.git("rev-parse", f"HEAD:{path}")
            for path in source_paths
        )
    ):
        raise ValueError("GNU voice producer and candidate inputs differ")

    script = package.ROOT / "third_party/voice/cargo_ci.py"
    inputs = scratch / "voice"
    env_file = scratch / "voice.env"
    stage_env = {**environment, "GITHUB_SHA": producer, "GITHUB_ENV": str(env_file)}
    for action, args in (
        (
            "stage",
            ["--sdk", str(sdk), "--runtime", str(runtime), "--output", str(inputs)],
        ),
        ("configure", ["--root", str(inputs)]),
    ):
        subprocess.run(
            [sys.executable, str(script), action, "--target", package.TARGET, *args],
            env=stage_env,
            check=True,
        )
    values = dict(line.split("=", 1) for line in env_file.read_text().splitlines())
    # Local tests can load the staged libraries without changing Cargo's compiler flags.
    values.pop(f"CARGO_TARGET_{package.TARGET.upper().replace('-', '_')}_RUSTFLAGS")
    environment.update(values)
    runtime_lib = str(inputs / "runtime/lib")
    if existing := environment.get("LD_LIBRARY_PATH"):
        runtime_lib += os.pathsep + existing
    environment["LD_LIBRARY_PATH"] = runtime_lib
    return {
        "voice_native_producer": producer,
        "voice_sources_sha256": receipt["sourceManifestSha256"],
    }


def main(arguments: list[str] | None = None) -> None:
    environment = dict(os.environ)
    proof = prepare_test_v8(environment, package.source_version())
    with TemporaryDirectory(prefix="codex-release-tests-") as directory:
        voice = configure_test_voice(environment, Path(directory))
        print(
            json.dumps(
                {
                    "v8_handoff": proof["handoff_dir"],
                    "v8_receipt_sha256": proof["receipt_sha256"],
                    **voice,
                }
            ),
            flush=True,
        )
        subprocess.run(
            ["just", "test", *(sys.argv[1:] if arguments is None else arguments)],
            cwd=package.ROOT,
            env=environment,
            check=True,
        )
    if package.verify_v8_pair(environment)["receipt_sha256"] != proof["receipt_sha256"]:
        raise RuntimeError("V8 pair receipt changed during the test run")


if __name__ == "__main__":
    main()
