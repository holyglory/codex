#!/usr/bin/env python3
"""Prepare and verify a local activation from the sealed Linux x64 package."""

import argparse
import json
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import tempfile
import time

from local_deploy_owner import digest, package_digest, peer
from local_deploy_rpc import read_account_health_settings
from local_native_artifacts import (
    REMINDER_RESTART_TEST,
    file_info,
    load_json,
    require,
    safe_extract,
    source_identity,
    verify_reminder_restart,
)
from qualify_local_delivery import (
    RUN_PATTERN,
    authoritative_source_sha256,
    governed_worktree_id,
)


ROOT = Path(__file__).resolve().parents[1]
TARGET = "x86_64-unknown-linux-musl"
OWNER_HOME = Path("/home/holyglory")
STATE_ROOT = Path("/mnt/build-storage/codex/state")
NOFILE = 524288
ACCOUNT_OUTCOME_TEST = (
    "one_long_overload_switches_immediately_and_keeps_the_replacement"
)


def run_reminder_restart(executable, source, run_id):
    executable = executable.resolve(strict=True)
    executable_sha256 = digest(executable)
    environment = {
        **os.environ,
        "CODEX_REMINDER_TEST_EXECUTABLE": str(executable),
        "CODEX_ACCOUNT_TEST_EXECUTABLE": str(executable),
        "CODEX_REPO_ROOT": str(ROOT),
        "INSTA_UPDATE": "no",
    }
    # The isolation wrapper sets TMPDIR to /tmp. Keep packaged fixture homes
    # in the managed release storage so the CLI can set up its helper binaries.
    with tempfile.TemporaryDirectory(
        prefix="codex-release-home-", dir=STATE_ROOT
    ) as home_parent:
        environment["CODEX_PACKAGED_TEST_HOME_PARENT"] = home_parent
        for test_name in (REMINDER_RESTART_TEST, ACCOUNT_OUTCOME_TEST):
            subprocess.run(
                [
                    "bash",
                    "scripts/run_isolated_workspace_tests.sh",
                    "/mnt/build-storage/codex/rebase173-tmp",
                    "just",
                    "test",
                    "--locked",
                    "-p",
                    "codex-app-server",
                    "--test",
                    "all",
                    "-E",
                    f"test({test_name})",
                    "--no-tests=fail",
                    "--retries",
                    "0",
                ],
                cwd=ROOT,
                env=environment,
                check=True,
                timeout=1700,
            )
    require(digest(executable) == executable_sha256, "Tested executable changed")
    require(
        source_identity(ROOT, source["source_commit"]) == source,
        "Reminder restart source changed during verification",
    )
    return {
        **source,
        "status": "passed",
        "test": REMINDER_RESTART_TEST,
        "account_turn_outcomes_test": ACCOUNT_OUTCOME_TEST,
        "executable_sha256": executable_sha256,
        "run_id": run_id,
    }


def prepare(args, run_id):
    require(not args.plan.exists(), "Preserve the previous activation plan")
    commit = subprocess.check_output(
        ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
    ).strip()
    source = source_identity(ROOT, commit)
    native = load_json(args.sealed / "native-manifest.json")
    expected = {
        **source,
        "target": TARGET,
        "status": "success",
        "runtime_executed": True,
    }
    require(
        {key: native.get(key) for key in expected} == expected,
        "Sealed native proof does not match the candidate",
    )
    archive = args.sealed / f"codex-package-{TARGET}.tar.gz"
    reminder_proof = args.sealed / "reminder-restart.json"
    require(
        file_info(archive) == native["archives"].get(archive.name)
        and digest(args.sealed / "build-manifest.json")
        == native["build_manifest_sha256"]
        and digest(args.sealed / "verification.json") == native["verification_sha256"]
        and digest(reminder_proof) == native["reminder_restart_sha256"],
        "Sealed archive or its evidence changed",
    )

    codex_home = OWNER_HOME / ".codex"
    endpoint = codex_home / "app-server-control/app-server-control.sock"
    old = peer(endpoint)
    require(
        old and old["uid"] == OWNER_HOME.stat().st_uid and old["noNewPrivileges"] == 0,
        "Serving socket peer does not match the local operator",
    )
    package = args.plan.resolve().parent / "local-musl" / run_id / "package"
    safe_extract(archive, package)
    require(
        file_info(archive) == native["archives"][archive.name],
        "Sealed archive changed during extraction",
    )
    metadata = load_json(package / "codex-package.json")
    require(
        metadata.get("version") == source["version"]
        and metadata.get("target") == TARGET,
        "Packaged version or target differs from the native proof",
    )
    executable_sha256 = digest(package / "bin/codex")
    verify_reminder_restart(reminder_proof, source, package / "bin/codex")
    if args.repair_desktop:
        require(
            not old["managed"] and old["executableSha256"] == executable_sha256,
            "Desktop repair requires the current same-package Desktop peer",
        )
        policy = "adopt-restarted-desktop"
    elif old["managed"]:
        policy = "canonical-matching-managed"
    else:
        previous = codex_home / "packages/standalone/current/bin/codex"
        require(
            old["executableSha256"] == digest(previous),
            "Desktop serving process differs from the selected standalone release",
        )
        policy = "force-matching-unmanaged"
    require(
        resource.prlimit(old["pid"], resource.RLIMIT_NOFILE)[1] == NOFILE
        and peer(endpoint) == old,
        "Serving peer or its expected open-file hard limit changed",
    )
    state = STATE_ROOT / f"{source['version']}-activation-{run_id}"
    require(not state.exists(), "Preserve the previous activation evidence")
    plan = {
        "package": str(package),
        "packageSha256": package_digest(package),
        "executableSha256": executable_sha256,
        "sourceCommit": commit,
        "version": source["version"],
        "state": str(state),
        "codexHome": str(codex_home),
        "ownerHome": str(OWNER_HOME),
        "ownerUid": old["uid"],
        "accountHealthSettings": read_account_health_settings(
            endpoint, codex_home, old
        ),
        "preserveAccountRouting": True,
        "raiseNofileToHardLimit": True,
        "verificationCwd": str(ROOT),
        "verification": "rpc-only",
        "requireSparseBindings": False,
        "restartPolicy": policy,
        "drainSeconds": 30,
        "old": old,
    }
    with tempfile.NamedTemporaryFile(mode="w", dir=args.plan.parent) as stream:
        json.dump(plan, stream, indent=2)
        stream.write("\n")
        stream.flush()
        os.link(stream.name, args.plan)
    print(
        json.dumps(
            {"plan": str(args.plan.resolve()), "state": str(state), "policy": policy}
        )
    )


def qualify(args, run_id):
    plan = load_json(args.plan)
    source = source_identity(ROOT, plan["sourceCommit"])
    owner = load_json(Path(plan["state"]) / "receipt.json")
    serving = owner["serving"]
    codex_home = Path(plan["codexHome"])
    endpoint = codex_home / "app-server-control/app-server-control.sock"
    executable_sha256 = plan["executableSha256"]
    require(
        plan.get("preserveAccountRouting") is True
        and owner.get("result") == "passed"
        and owner.get("packageSha256") == plan["packageSha256"]
        and owner.get("servingNofile") == {"soft": NOFILE, "hard": NOFILE}
        and serving["executableSha256"] == executable_sha256
        and serving["uid"] == plan["ownerUid"]
        and serving["noNewPrivileges"] == 0
        and peer(endpoint) == serving,
        "Activation evidence does not match the current serving process",
    )
    selected = codex_home / "packages/standalone/current/bin/codex"
    require(digest(selected) == executable_sha256, "Selected executable changed")
    reminder_proof = run_reminder_restart(selected, source, run_id)
    require(
        reminder_proof["executable_sha256"] == executable_sha256,
        "Reminder restart was checked on a different executable",
    )
    settings = read_account_health_settings(
        endpoint, codex_home, serving, source["version"]
    )
    require(
        settings == plan["accountHealthSettings"],
        "Effective account health settings changed during handover",
    )
    list_command = [selected, "account", "list"]
    list_env = {**os.environ, "CODEX_HOME": str(codex_home), "NO_COLOR": "1"}
    listed = json.loads(
        subprocess.check_output([*list_command, "--json"], env=list_env, timeout=150)
    )["accounts"]
    require(len(listed) > 0, "The installed CLI listed no accounts")
    for row in listed:
        rate = row.get("turnSuccessRate") or {}
        success, total, percentage = (
            rate.get(key) for key in ("success", "total", "percentage")
        )
        require(
            type(total) is int
            and type(success) is int
            and 0 <= success <= total
            and (
                (total == 0 and percentage is None)
                or (
                    total > 0
                    and isinstance(percentage, (int, float))
                    and abs(percentage - 100 * success / total) <= 0.050001
                )
            ),
            "An installed account has an invalid turn success rate",
        )
    table = subprocess.check_output(
        list_command, env=list_env, text=True, timeout=150
    ).splitlines()
    require(
        len(table) == len(listed) + 1
        and re.split(r" {2,}", table[0])[-8:]
        == [
            "RESET IN",
            "PLAN",
            "TURN SUCCESS",
            "USAGE HOUR(DAY)",
            "WAV",
            "SAFETY BUFFERING",
            "OVERLOADED",
            "PENALTY",
        ]
        and all(
            len(re.split(r" {2,}", line.strip())) >= 8
            and re.fullmatch(
                r"\d+/\d+,(?:\d+(?:\.\d+)?%|n/a)", re.split(r" {2,}", line.strip())[-6]
            )
            for line in table[1:]
        )
        and all(
            isinstance(row.get("health", {}).get("last24h"), dict)
            and isinstance(row.get("penalties"), list)
            for row in listed
        ),
        "The installed CLI did not display turn success and account health on each row",
    )
    info = json.loads(
        subprocess.check_output(
            [selected, "account", "info", "--json"], env=list_env, timeout=150
        )
    )
    require(
        sorted(entry["alias"] for entry in info["accounts"])
        == sorted(row["alias"] for row in listed)
        and all(
            isinstance(entry["health"]["lifetime"], dict) for entry in info["accounts"]
        ),
        "Account info did not return lifetime health for every profile",
    )
    require(
        resource.prlimit(serving["pid"], resource.RLIMIT_NOFILE) == (NOFILE, NOFILE)
        and peer(endpoint) == serving
        and digest(selected) == executable_sha256,
        "Serving file limit, process, or selected package changed",
    )
    source_sha256 = authoritative_source_sha256(ROOT)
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
            timeout=30,
        )
    )
    worktree_id = governed_worktree_id(repository["data"]["worktree_id"])
    check = os.environ["DEVCOORDINATOR_CHECK_NAME"]
    output = args.output.resolve()
    output.mkdir(parents=True)
    shutil.copytree(Path(plan["package"]), output / "package")
    require(
        package_digest(output / "package") == plan["packageSha256"]
        and digest(output / "package/bin/codex") == executable_sha256,
        "Retained package differs from the verified activation",
    )
    records = {
        "qualification.json": {
            **source,
            "serving": serving,
            "serving_nofile": owner["servingNofile"],
            "account_health_settings": settings,
            "accounts_with_turn_success_rate": len(listed),
            "accounts_with_plan_column": len(table) - 1,
            "accounts_with_health": len(info["accounts"]),
        },
        "reminder-restart.json": reminder_proof,
        "completion.json": {
            "schema_version": 1,
            "claim": "complete",
            "source_sha256": source_sha256,
            "capabilities": [
                {
                    "id": "local-musl-daemon-activation",
                    "scope": "product",
                    "state": "real_e2e",
                    "expected_result": (
                        "The installed daemon serves the release with 524288 open files "
                        "and preserves the account health settings. The installed CLI displays "
                        "plan, turn success and account health for every profile."
                    ),
                    "evidence_refs": [f"run/{run_id}/{check}"],
                },
                {
                    "id": "installed-reminder-restart",
                    "scope": "test_only",
                    "state": "fixture_only",
                    "expected_result": (
                        "The installed executable resumes overdue review and delivery reminders "
                        "only in their owning test chat after a restart."
                    ),
                    "evidence_refs": [f"run/{run_id}/{check}"],
                },
            ],
        },
        "delivery.json": {
            "version": 1,
            "kind": "local-executable",
            "target": TARGET,
            "source_sha256": source_sha256,
            "file": "package/bin/codex",
            "observed_sha256": executable_sha256,
            "checked_at_ms": time.time_ns() // 1_000_000,
            "access": f"artifact://{worktree_id}/{run_id}/{check}/{args.artifact}/package/bin/codex",
            "observation": "executable_smoke_passed",
        },
    }
    for name, record in records.items():
        (output / name).write_text(json.dumps(record, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("prepare")
    plan.add_argument("--sealed", type=Path, required=True)
    plan.add_argument("--plan", type=Path, required=True)
    plan.add_argument("--repair-desktop", action="store_true")
    reminders = commands.add_parser("reminders")
    reminders.add_argument("--executable", type=Path, required=True)
    reminders.add_argument("--output", type=Path, required=True)
    verification = commands.add_parser("qualify")
    verification.add_argument("--plan", type=Path, required=True)
    verification.add_argument("--artifact", required=True)
    verification.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run_id = (
        os.environ.get("CODEX_LOCAL_RELEASE_RUN_ID")
        or os.environ["DEVCOORDINATOR_RUN_ID"]
    )
    require(
        RUN_PATTERN.fullmatch(run_id), "Expected a local release or governed run ID"
    )
    if args.command == "prepare":
        prepare(args, run_id)
    elif args.command == "reminders":
        commit = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
        ).strip()
        source = source_identity(ROOT, commit)
        evidence = run_reminder_restart(args.executable, source, run_id)
        with args.output.open("x") as stream:
            json.dump(evidence, stream, indent=2)
            stream.write("\n")
    else:
        qualify(args, run_id)


if __name__ == "__main__":
    main()
