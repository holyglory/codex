"""Prepare an identity-bound plan for the governed local 0.177.3+multi.1 activation."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

from local_deploy_owner import peer
from local_deploy_rpc import planned_account_pool

ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = ROOT / "codex-rs/target/stable177-3-local-gnu"
SOCKET = Path("/home/holyglory/.codex/app-server-control/app-server-control.sock")
STATE_ROOT = Path("/mnt/build-storage/codex/state")


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


proof = json.loads((PACKAGE_ROOT / "package-proof.json").read_text())
if proof["version"] != "0.177.3+multi.1":
    raise RuntimeError("package proof is not 0.177.3+multi.1")
commit = subprocess.check_output(
    ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
).strip()
if commit != proof["source_commit"] or re.fullmatch(r"[0-9a-f]{40}", commit) is None:
    raise RuntimeError("package proof source changed")
run_id = os.environ["DEVCOORDINATOR_RUN_ID"]
if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", run_id):
    raise RuntimeError("invalid activation-plan run identifier")
state = STATE_ROOT / f"stable177-3-multi1-gnu-{run_id}"
if state.exists():
    raise RuntimeError("this plan already has activation evidence")
old = peer(SOCKET)
if not old or old["uid"] != 1000 or old["noNewPrivileges"] != 0:
    raise RuntimeError("serving peer does not match the local daemon owner")
policy = "canonical-matching-managed"
if not old["managed"]:
    # Desktop may have reconnected to the standalone package after the previous handover.
    # Only replace the exact executable currently selected for this operator.
    installed = Path("/home/holyglory/.codex/packages/standalone/current/bin/codex")
    if digest(installed) != old["executableSha256"]:
        raise RuntimeError(
            "live unmanaged peer differs from the selected standalone release"
        )
    policy = "force-matching-unmanaged"
plan = {
    "package": proof["package_dir"],
    "packageSha256": proof["package_sha256"],
    "executableSha256": proof["executable_sha256"],
    "sourceCommit": commit,
    "version": proof["version"],
    "state": str(state),
    "codexHome": "/home/holyglory/.codex",
    "ownerHome": "/home/holyglory",
    "ownerUid": 1000,
    "accountRoutingMaxAccounts": planned_account_pool(SOCKET, SOCKET.parents[1], old),
    "preserveAccountRouting": True,
    "verificationCwd": str(ROOT),
    "verification": "rpc-only",
    "requireSparseBindings": False,
    "restartPolicy": policy,
    "drainSeconds": 30,
    "old": old,
}
output = ROOT / "codex-rs/target/stable177-3-local-gnu-plan.json"
if output.exists():
    raise RuntimeError("preserve prior activation plan")
output.write_text(json.dumps(plan, indent=2) + "\n")
output.chmod(0o600)
print(json.dumps({"commit": commit, "old": old, "plan": str(output)}))
