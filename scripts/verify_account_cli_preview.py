"""Build an isolated Linux account CLI preview without changing the installed daemon."""

import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time

from local_deploy_owner import digest
from qualify_local_delivery import authoritative_source_sha256, governed_worktree_id

ROOT = Path(__file__).resolve().parents[1]
ARTIFACT = "account-cli-preview"
OUTPUT = ROOT / "codex-rs/target" / ARTIFACT


def smoke(executable):
    """Exercise the standalone binary against a private, signed-out profile."""
    with TemporaryDirectory() as home:
        environment = dict(os.environ, HOME=home, CODEX_HOME=home)
        directory = Path(home) / "accounts"
        directory.mkdir(mode=0o700)
        profile = {
            "id": "acct_00000000000000000000000000000001",
            "alias": "local-check",
            "authMode": "chatgpt",
            "enabled": False,
            "priority": 1000,
            "createdAt": "2026-01-01T00:00:00Z",
        }
        registry = {
            "version": 1,
            "generation": 1,
            "autoSelection": {"enabled": False, "policy": "priority"},
            "accounts": [profile],
        }
        index = directory / "index.json"
        index.write_text(json.dumps(registry))
        index.chmod(0o600)
        config = Path(home) / "config.toml"
        config.write_text('cli_auth_credentials_store = "file"\n')

        def account(*arguments):
            return subprocess.check_output(
                [executable, "account", *arguments],
                cwd=home,
                env=environment,
                timeout=60,
                text=True,
            )

        listing = account("list")
        print(listing, flush=True)
        for column in [
            "TURN SUCCESS",
            "USAGE HOUR(DAY)",
            "WAV",
            "SAFETY BUFFERING",
            "OVERLOADED",
            "PENALTY",
        ]:
            if column not in listing:
                raise RuntimeError(f"Missing account column {column}")
        report = json.loads(account("info", "local-check", "--json"))
        (entry,) = report["accounts"]
        if not (
            entry["alias"] == "local-check"
            and entry["health"]["lifetime"]["requests"] == 0
            and entry["health"]["last24h"]["overloads"] == 0
            and entry["health"]["weekly"]["dayPercent"] is None
            and report["wavDiagnostic"] is True
            and report["overloadRetryThresholdSeconds"] == 100
            and report["overloadPenaltySeconds"] == 3600
        ):
            raise RuntimeError("Account details did not match a new signed-out profile")
        with config.open("a") as stream:
            stream.write(
                "[account_routing]\nwav_diagnostic = false\n"
                "overload_retry_threshold_seconds = 42\noverload_penalty_seconds = 120\n"
            )
        report = json.loads(account("info", "--json"))
        if not (
            report["wavDiagnostic"] is False
            and report["overloadRetryThresholdSeconds"] == 42
            and report["overloadPenaltySeconds"] == 120
        ):
            raise RuntimeError("The preview did not use the configured health policy")


def main():
    run = os.environ["DEVCOORDINATOR_RUN_ID"]
    check = os.environ["DEVCOORDINATOR_CHECK_NAME"]
    repository = json.loads(
        subprocess.check_output(
            [
                "devcoordinator2",
                "call",
                "repository.status",
                "--params",
                json.dumps({"path": str(ROOT)}),
            ],
            text=True,
            timeout=45,
        )
    )
    worktree = governed_worktree_id(repository["data"]["worktree_id"])
    source = authoritative_source_sha256(ROOT)
    binary = Path(os.environ["CARGO_TARGET_DIR"]) / "debug/codex"
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=OUTPUT.parent) as temp:
        folder = Path(temp)
        executable = folder / "codex"
        subprocess.run(["strip", "-o", executable, binary], check=True)
        executable.chmod(0o700)
        observed = digest(executable)
        smoke(executable)
        if observed != digest(executable) or source != authoritative_source_sha256(
            ROOT
        ):
            raise RuntimeError(
                "Source or executable changed during preview verification"
            )
        completion = {
            "schema_version": 1,
            "claim": "preliminary",
            "source_sha256": source,
            "capabilities": [
                {
                    "id": "account-health-cli",
                    "scope": "product",
                    "state": "real_e2e",
                    "expected_result": "The standalone CLI lists account health and reads diagnostic and overload settings in a private local account store.",
                    "evidence_refs": [f"run/{run}/{check}"],
                }
            ],
        }
        delivery = {
            "version": 1,
            "kind": "local-executable",
            "target": "x86_64-unknown-linux-gnu",
            "source_sha256": source,
            "file": "codex",
            "observed_sha256": observed,
            "checked_at_ms": time.time_ns() // 1_000_000,
            "access": f"artifact://{worktree}/{run}/{check}/{ARTIFACT}/codex",
            "observation": "executable_smoke_passed",
        }
        for name, value in [("completion", completion), ("delivery", delivery)]:
            (folder / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n")
        OUTPUT.mkdir(mode=0o700, exist_ok=True)
        for name in ("codex", "completion.json", "delivery.json"):
            (folder / name).replace(OUTPUT / name)
        print(f"Account CLI preview verified {observed}", flush=True)


if __name__ == "__main__":
    main()
