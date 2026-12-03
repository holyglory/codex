"""Verify the three-account messaging journey on the installed, owner-operated daemon."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from local_deploy_owner import digest, peer
from local_deploy_rpc import Rpc
from qualify_local_delivery import authoritative_source_sha256

ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = ROOT / "codex-rs/target/multi5-local"
OUTPUT = ROOT / "codex-rs/target/routing-delivery"
TARGET = "holyglory-local-daemon"
ARTIFACT = "routing-local-executable"


def main():
    home = Path(os.environ["CODEXMULTI_ROUTING_LIVE_HOME"])
    socket = home / "app-server-control/app-server-control.sock"
    plan = json.loads((ROOT / "codex-rs/target/multi5-local-plan.json").read_text())
    if home != Path(plan["codexHome"]):
        raise RuntimeError("local verification home does not match the activation plan")
    proof = json.loads((PACKAGE_ROOT / "package-proof.json").read_text())
    state = Path(plan["state"])
    receipt = json.loads((state / "receipt.json").read_text())
    serving = peer(socket)
    if (
        receipt["result"] != "passed"
        or not serving
        or serving != receipt["serving"]
        or serving["executableSha256"] != proof["executable_sha256"]
        or receipt["packageSha256"] != proof["package_sha256"]
        or plan["sourceCommit"] != proof["source_commit"]
        or subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip()
        != proof["source_commit"]
    ):
        raise RuntimeError(
            "live owner, package, and source must match the verified handover"
        )

    rpc = Rpc(socket)
    try:
        info = rpc.call(
            "initialize",
            {
                "clientInfo": {"name": "local_routing_verification", "version": "1"},
                "capabilities": {"experimentalApi": True},
            },
        )
        rpc.send({"method": "initialized", "params": {}})
        if Path(info["codexHome"]) != home or proof["version"] not in info["userAgent"]:
            raise RuntimeError("wrong server for the live routing check")
        config = rpc.call("config/read", {"includeLayers": False})["config"]
        if (config.get("account_routing") or {}).get("max_accounts") != 3:
            write = rpc.call(
                "config/value/write",
                {
                    "keyPath": "account_routing.max_accounts",
                    "value": 3,
                    "mergeStrategy": "replace",
                },
            )
            if write["status"] != "ok":
                raise RuntimeError("the account pool setting is overridden")
        effective = rpc.call("config/read", {"includeLayers": False})["config"][
            "account_routing"
        ]
        if effective["max_accounts"] != 3:
            raise RuntimeError("the daemon did not read back the three-account setting")
    finally:
        rpc.connection.close()

    subprocess.run(
        [
            "just",
            "test",
            "--locked",
            "-p",
            "codex-tui",
            "--lib",
            "--no-tests=fail",
            "--run-ignored",
            "only",
            "-E",
            "test(installed_daemon_exchanges_account_messages)",
            "--retries",
            "0",
        ],
        cwd=ROOT,
        check=True,
    )
    if peer(socket) != serving:
        raise RuntimeError(
            "the serving executable changed during the live messaging check"
        )
    source = authoritative_source_sha256(ROOT)
    run = os.environ["DEVCOORDINATOR_RUN_ID"]
    check = os.environ["DEVCOORDINATOR_CHECK_NAME"]
    worktree = os.environ["DEVCOORDINATOR_WORKTREE_ID"]
    OUTPUT.mkdir(parents=True, exist_ok=True)
    file = "codex"
    shutil.copy2(Path(proof["package_dir"]) / "bin/codex", OUTPUT / file)
    observed = digest(OUTPUT / file)
    if observed != serving["executableSha256"]:
        raise RuntimeError("retained executable does not match the live peer")
    evidence = f"run/{run}/{check}"
    completion = {
        "schema_version": 1,
        "claim": "complete",
        "source_sha256": source,
        "capabilities": [
            {
                "id": "local-account-routing",
                "scope": "product",
                "state": "real_e2e",
                "expected_result": "Three concurrent local chats use three distinct eligible profiles and retain their assignments across subsequent turns.",
                "evidence_refs": [evidence],
            },
            {
                "id": "cross-account-chat-messaging",
                "scope": "product",
                "state": "real_e2e",
                "expected_result": "Every ordered pair of three chats delivers a uniquely addressed message and its recipient returns the matching acknowledgement under its own profile.",
                "evidence_refs": [evidence],
            },
        ],
    }
    verification = {
        "version": 1,
        "kind": "local-executable",
        "target": TARGET,
        "source_sha256": source,
        "file": file,
        "observed_sha256": observed,
        "checked_at_ms": time.time_ns() // 1_000_000,
        "access": f"artifact://{worktree}/{run}/{check}/{ARTIFACT}/{file}",
        "observation": "executable_smoke_passed",
    }
    for name, value in [("completion", completion), ("delivery", verification)]:
        (OUTPUT / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n")
    print(
        f"{proof['version']}: three profiles, six delivered messages and acknowledgements"
    )


if __name__ == "__main__":
    main()
