"""Verify the three-account messaging journey on the installed, owner-operated daemon."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from local_deploy_owner import digest, peer
from local_deploy_rpc import read_account_health_settings
from qualify_local_delivery import authoritative_source_sha256, governed_worktree_id

ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = ROOT / "codex-rs/target/stable180-0-local-gnu"
OUTPUT = ROOT / "codex-rs/target/routing-delivery"
TARGET = "holyglory-local-daemon"
ARTIFACT = "routing-local-executable"
# A cold daemon may need time to install the package and open the operator's store.
SERVING_RECEIPT_TIMEOUT = 20 * 60


def wait_for_serving_receipt(path, package_sha):
    deadline = time.monotonic() + SERVING_RECEIPT_TIMEOUT
    while True:
        try:
            receipt = json.loads(path.read_text())
        except FileNotFoundError:
            pass
        else:
            if receipt["packageSha256"] != package_sha:
                raise RuntimeError("serving receipt belongs to a different package")
            if receipt["result"] == "passed":
                return receipt
            if receipt["result"] != "incomplete":
                raise RuntimeError(
                    "the deployment owner did not verify the serving daemon"
                )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                "timed out waiting for the deployment owner's serving receipt"
            )
        time.sleep(min(1, remaining))


def main():
    worktree = governed_worktree_id()
    run = os.environ["DEVCOORDINATOR_RUN_ID"]
    check = os.environ["DEVCOORDINATOR_CHECK_NAME"]
    home = Path(os.environ["CODEXMULTI_ROUTING_LIVE_HOME"])
    socket = home / "app-server-control/app-server-control.sock"
    plan = json.loads(
        (ROOT / "codex-rs/target/stable180-0-local-gnu-plan.json").read_text()
    )
    if home != Path(plan["codexHome"]):
        raise RuntimeError("local verification home does not match the activation plan")
    proof = json.loads((PACKAGE_ROOT / "package-proof.json").read_text())
    settings = plan["accountHealthSettings"]
    if (
        not isinstance(settings, dict)
        or plan.get("preserveAccountRouting") is not True
        or plan["version"] != proof["version"]
        or plan["packageSha256"] != proof["package_sha256"]
        or plan["executableSha256"] != proof["executable_sha256"]
        or plan["sourceCommit"] != proof["source_commit"]
        or subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip()
        != proof["source_commit"]
    ):
        raise RuntimeError("the source and account routing plan must match the package")
    receipt = wait_for_serving_receipt(
        Path(plan["state"]) / "receipt.json", plan["packageSha256"]
    )
    serving = receipt["serving"]
    if (
        serving["executableSha256"] != proof["executable_sha256"]
        or peer(socket) != serving
    ):
        raise RuntimeError("the live peer does not match the verified handover")
    if (
        read_account_health_settings(socket, home, serving, proof["version"])
        != settings
    ):
        raise RuntimeError("the installed account health settings changed")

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
    if (
        read_account_health_settings(socket, home, serving, proof["version"])
        != settings
    ):
        raise RuntimeError("the installed account health settings changed")
    source = authoritative_source_sha256(ROOT)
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
                "expected_result": "The installed daemon preserves health settings. Three concurrent local chats use distinct eligible profiles and retain their assignments across subsequent turns.",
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
        f"{proof['version']} verified account health settings, three profiles, "
        "and six delivered messages with acknowledgements"
    )


if __name__ == "__main__":
    main()
