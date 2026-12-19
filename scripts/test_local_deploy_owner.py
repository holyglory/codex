"""Exercise privilege refusal through the real Linux activation entrypoint."""

import json
import os
from pathlib import Path
import resource
import select
import signal
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

RESTRICT = "import ctypes; assert ctypes.CDLL(None).prctl(38, 1, 0, 0, 0) == 0; "
OWNER = Path(__file__).with_name("local_deploy_owner.py")
QUALIFIER = Path(__file__).with_name("qualify_local_delivery.py")


class ServingReceiptWaitTests(unittest.TestCase):
    def test_delivery_uses_declared_worktree_when_executor_exports_only_run_and_check(
        self,
    ):
        from qualify_local_delivery import governed_worktree_id

        worktree = "w0123456789abcdef"
        with patch.dict(
            os.environ, {"CODEX_MULTI_NATIVE_WORKTREE_ID": worktree}, clear=True
        ):
            self.assertEqual(governed_worktree_id(), worktree)

    def test_immutable_package_match_requires_package_and_executable_digests(self):
        from local_deploy_owner import digest, immutable_package_matches, package_digest

        with tempfile.TemporaryDirectory(
            prefix="immutable-package-", dir="/tmp"
        ) as temporary:
            package = Path(temporary)
            (package / "bin").mkdir()
            executable = package / "bin/codex"
            executable.write_bytes(b"candidate")
            (package / "codex-package.json").write_text('{"entrypoint":"bin/codex"}\n')
            package_sha = package_digest(package)
            executable_sha = digest(executable)
            self.assertTrue(
                immutable_package_matches(package, package_sha, executable_sha)
            )
            self.assertFalse(immutable_package_matches(package, package_sha, "other"))
            alias = package / "codex"
            alias.symlink_to("bin/codex")
            self.assertTrue(
                immutable_package_matches(package, package_sha, executable_sha)
            )
            with self.assertRaisesRegex(RuntimeError, "package-symlink-not-supported"):
                package_digest(package)
            alias.unlink()
            alias.symlink_to("codex-package.json")
            with self.assertRaisesRegex(RuntimeError, "package-symlink-not-supported"):
                immutable_package_matches(package, package_sha, executable_sha)
            alias.unlink()
            candidate = package / "next"
            candidate.mkdir()
            (candidate / "codex-package.json").write_text('{"version":"next"}')
            with patch("local_deploy_owner.package_digest") as full_digest:
                self.assertFalse(
                    immutable_package_matches(
                        package, package_sha, executable_sha, candidate=candidate
                    )
                )
                full_digest.assert_not_called()
            (candidate / "codex-package.json").unlink()
            candidate.rmdir()
            (package / "codex-package.json").write_text(
                '{"entrypoint":"bin/codex","changed":true}\n'
            )
            self.assertFalse(
                immutable_package_matches(package, package_sha, executable_sha)
            )

    @unittest.skipUnless(sys.platform == "linux", "Linux pidfd")
    def test_canonical_readiness_error_waits_only_for_the_original_live_child(self):
        import local_deploy_owner

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            owner = object.__new__(local_deploy_owner.Owner)
            owner.state = owner.task_codex_home = root
            owner.endpoint = root / "control.sock"
            owner.receipt = {"owner": {"cgroup": "owner-cgroup"}, "events": []}
            binary = root / "packages/app-server-daemon/current/bin/codex"
            binary.parent.mkdir(parents=True)
            binary.write_text(
                "#!/bin/sh\n"
                'echo "Error: app server did not become ready on $TEST_ENDPOINT" >&2\n'
                "echo 'Caused by: Connection refused (os error 111)' >&2\n"
                "exit 1\n"
            )
            binary.chmod(0o700)
            owner.env = {"TEST_ENDPOINT": str(owner.endpoint)}
            observed = {
                **local_deploy_owner.identity(os.getpid()),
                "executableSha256": local_deploy_owner.digest(binary),
                "managed": True,
                "cgroup": "owner-cgroup",
                "noNewPrivileges": 0,
            }
            owner.plan = {
                "ownerUid": observed["uid"],
                "executableSha256": observed["executableSha256"],
            }
            record = root / "app-server-daemon/daemon.pid"
            record.parent.mkdir()
            record.write_text(
                json.dumps(
                    {
                        "pid": observed["pid"],
                        "processIdentity": {
                            "bootId": Path("/proc/sys/kernel/random/boot_id")
                            .read_text()
                            .strip(),
                            "startTicks": int(observed["startTicks"]),
                        },
                    }
                )
            )
            with patch.object(local_deploy_owner, "identity", return_value=observed):
                with (
                    patch.object(
                        local_deploy_owner, "peer", side_effect=[None, observed]
                    ),
                    patch.object(
                        local_deploy_owner, "exited", return_value=False
                    ) as waited,
                ):
                    self.assertEqual(
                        owner.start_canonical_daemon(str(binary)), observed
                    )
                    waited.assert_called_once()
                with (
                    patch.object(local_deploy_owner, "peer", return_value=None),
                    patch.object(local_deploy_owner, "exited", return_value=True),
                    self.assertRaisesRegex(RuntimeError, "child-exited-before-ready"),
                ):
                    owner.start_canonical_daemon(str(binary))
                with (
                    patch.object(
                        local_deploy_owner, "peer", return_value={**observed, "pid": 1}
                    ),
                    self.assertRaisesRegex(RuntimeError, "endpoint-identity-mismatch"),
                ):
                    owner.start_canonical_daemon(str(binary))

    def test_waits_through_missing_and_incomplete_receipts_for_the_same_package(self):
        from verify_local_account_routing import wait_for_serving_receipt

        passed = {
            "result": "passed",
            "packageSha256": "expected",
            "serving": {"pid": 42},
        }
        path = Mock()
        path.read_text.side_effect = [
            FileNotFoundError(),
            json.dumps({"result": "incomplete", "packageSha256": "expected"}),
            json.dumps(passed),
        ]
        with patch("verify_local_account_routing.time") as clock:
            clock.monotonic.side_effect = [0, 1, 2]
            self.assertEqual(wait_for_serving_receipt(path, "expected"), passed)
        self.assertEqual(clock.sleep.call_count, 2)

    def test_wait_fails_after_the_serving_receipt_deadline(self):
        from verify_local_account_routing import (
            SERVING_RECEIPT_TIMEOUT,
            wait_for_serving_receipt,
        )

        path = Mock()
        path.read_text.side_effect = FileNotFoundError()
        with patch("verify_local_account_routing.time") as clock:
            clock.monotonic.side_effect = [0, SERVING_RECEIPT_TIMEOUT]
            with self.assertRaisesRegex(RuntimeError, "timed out waiting"):
                wait_for_serving_receipt(path, "expected")
        clock.sleep.assert_not_called()


@unittest.skipUnless(sys.platform == "linux", "Linux /proc and NoNewPrivs contract")
class PrivilegeRefusalTests(unittest.TestCase):
    def test_restricted_launcher_preserves_running_server_and_selection(self):
        self.check_refusal(False, "owner-no-new-privileges-must-be-zero")

    def test_restricted_existing_candidate_is_not_accepted(self):
        self.check_refusal(True, "serving-no-new-privileges-must-be-zero")

    def check_refusal(self, matches_candidate, expected_reason):
        from local_deploy_owner import digest, identity, package_digest

        # The control socket must fit Linux's sockaddr_un path bound even when
        # the test runner supplies a deeply nested TMPDIR.
        with tempfile.TemporaryDirectory(prefix="cxmp-", dir="/tmp") as temporary:
            root = Path(temporary)
            home = root / "home"
            home.mkdir()
            credential = home / "auth.json"
            credential.write_text('{"canary":"preserve"}\n')
            control = home / "app-server-control"
            control.mkdir()
            endpoint = control / "app-server-control.sock"
            standalone = home / "packages/standalone"
            previous = standalone / "releases/previous"
            previous.mkdir(parents=True)
            (standalone / "current").symlink_to(previous)
            candidate = root / "candidate"
            (candidate / "bin").mkdir(parents=True)
            binary = candidate / "bin/codex"
            if matches_candidate:
                shutil.copy2(sys.executable, binary)
            else:
                binary.write_text("#!/bin/sh\nexit 97\n")
                binary.chmod(0o755)
            (candidate / "codex-package.json").write_text(
                json.dumps({"entrypoint": "bin/codex", "target": "test-linux"})
            )
            server = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    RESTRICT
                    + "import socket,sys; s=socket.socket(socket.AF_UNIX); "
                    + "s.bind(sys.argv[1]); s.listen(); print('ready',flush=True); "
                    + "exec('while True: s.accept()[0].close()')",
                    str(endpoint),
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                self.assertTrue(select.select([server.stdout], [], [], 10)[0])
                ready = server.stdout.readline()
                if ready != b"ready\n":
                    self.fail(
                        "fixture server did not start: "
                        + server.stderr.read(4096).decode(errors="replace")
                    )
                before = identity(server.pid)
                self.assertEqual(before["noNewPrivileges"], 1)
                plan = root / "plan.json"
                plan.write_text(
                    json.dumps(
                        {
                            "state": str(root / "state"),
                            "package": str(candidate),
                            "packageSha256": package_digest(candidate),
                            "executableSha256": digest(binary),
                            "ownerUid": os.getuid(),
                            "ownerHome": str(root),
                            "accountRoutingMaxAccounts": 5,
                            "codexHome": str(home),
                            "restartPolicy": "force-matching-unmanaged",
                            "old": before,
                        }
                    )
                )
                result = subprocess.run(
                    [
                        sys.executable,
                        "-c",
                        RESTRICT
                        + "import runpy,sys; sys.argv=sys.argv[1:]; "
                        + "runpy.run_path(sys.argv[0],run_name='__main__')",
                        str(OWNER),
                        str(plan),
                    ],
                    capture_output=True,
                    timeout=20,
                    check=False,
                )
                self.assertEqual(result.returncode, 1, result.stderr.decode())
                receipt = json.loads((root / "state/receipt.json").read_text())
                self.assertEqual(receipt["result"], "failed")
                self.assertEqual(receipt["events"][-1]["reason"], expected_reason)
                self.assertFalse(
                    any(
                        "stop-requested" in event["phase"]
                        for event in receipt["events"]
                    )
                )
                self.assertIsNone(server.poll())
                self.assertEqual(identity(server.pid), before)
                self.assertEqual((standalone / "current").resolve(), previous)
                self.assertEqual(credential.read_text(), '{"canary":"preserve"}\n')
            finally:
                if server.poll() is None:
                    server.terminate()
                server.wait(timeout=10)
                server.stdout.close()
                server.stderr.close()


@unittest.skipUnless(sys.platform == "linux", "Linux /proc and Unix peer contract")
class PostDeploymentQualificationTests(unittest.TestCase):
    """Helper contracts with only NoNewPrivs modeled as unrestricted.

    Governed test children inherit NoNewPrivs=1. These fixtures keep real
    process/socket identities and executable hashes, but cannot prove an
    unrestricted launch. The real privilege-refusal tests above and live
    post-deployment NoNewPrivs=0 qualification remain separate requirements.
    """

    def start_server(self, endpoint):
        server = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import os,signal,socket,sys,time\n"
                "s=socket.socket(socket.AF_UNIX)\n"
                "s.bind(sys.argv[1]); s.listen()\n"
                "def release(*_):\n"
                " s.close(); os.unlink(sys.argv[1]); print('released',flush=True)\n"
                "signal.signal(signal.SIGUSR1, release)\n"
                "print('ready',flush=True); time.sleep(120)\n",
                str(endpoint),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.assertTrue(select.select([server.stdout], [], [], 10)[0])
        self.assertEqual(server.stdout.readline(), b"ready\n")
        return server

    def test_nofile_opt_in_checks_existing_and_replacement_peers(self):
        import local_deploy_owner as launcher

        inherited = resource.getrlimit(resource.RLIMIT_NOFILE)
        hard = inherited[1]
        if hard <= 1024:
            self.skipTest("requires a hard descriptor limit above 1,024")
        native_identity = launcher.identity
        native_exited = launcher.exited

        def fixture_identity(pid):
            return {**native_identity(pid), "noNewPrivileges": 0}

        cases = {
            "adequate": None,
            "replacement": None,
            "desktop-during-start": None,
            "external-low": None,
            "adopt-desktop": None,
            "adopt-wrong-process": "desktop-nofile-requires-pinned-replacement",
            "wrong-pin": "old-endpoint-identity-mismatch",
            "unpinned": "nofile-restart-requires-explicit-old-identity",
        }
        for case, refusal in cases.items():
            with (
                self.subTest(case=case),
                tempfile.TemporaryDirectory(prefix="cxmp-nofile-", dir="/tmp") as temp,
                patch.object(launcher, "identity", side_effect=fixture_identity),
                patch.object(
                    launcher,
                    "exited",
                    side_effect=lambda fd, seconds=None: (
                        seconds is None or native_exited(fd, seconds)
                    ),
                ),
            ):
                root = Path(temp)
                home = root / "home"
                endpoint = home / "app-server-control/app-server-control.sock"
                endpoint.parent.mkdir(parents=True)
                package = root / "candidate"
                binary = package / "bin/codex"
                binary.parent.mkdir(parents=True)
                shutil.copy2(sys.executable, binary)
                (package / "codex-package.json").write_text(
                    '{"entrypoint":"bin/codex","target":"test-linux"}'
                )
                children = []
                owner = None
                try:
                    resource.setrlimit(resource.RLIMIT_NOFILE, (1024, hard))
                    old = self.start_server(endpoint)
                    children.append(old)
                    if case == "adequate":
                        resource.prlimit(old.pid, resource.RLIMIT_NOFILE, (hard, hard))
                    pinned = launcher.peer(endpoint)
                    if case in {"wrong-pin", "adopt-wrong-process"}:
                        pinned["startTicks"] = "wrong"
                    plan = {
                        "package": str(package),
                        "packageSha256": launcher.package_digest(package),
                        "executableSha256": launcher.digest(binary),
                        "ownerUid": os.getuid(),
                        "ownerHome": str(root),
                        "codexHome": str(home),
                        "state": str(root / "state"),
                        "restartPolicy": "single-graceful-matching-unmanaged",
                        "drainSeconds": 5,
                        "raiseNofileToHardLimit": True,
                    }
                    if case in {"adopt-desktop", "adopt-wrong-process"}:
                        plan["restartPolicy"] = "adopt-restarted-desktop"
                    if case != "unpinned":
                        plan["old"] = pinned
                    plan_path = root / "plan.json"
                    launcher.save(plan_path, plan)
                    owner = launcher.Owner(plan_path)
                    record_event = owner.event

                    def start_replacement(_=None):
                        self.assertEqual(old.poll(), -signal.SIGTERM)
                        endpoint.unlink()
                        replacement = self.start_server(endpoint)
                        children.append(replacement)
                        if case == "external-low":
                            resource.prlimit(
                                replacement.pid, resource.RLIMIT_NOFILE, (1024, hard)
                            )
                        return launcher.peer(endpoint)

                    def record_and_launch_external(phase, **fields):
                        record_event(phase, **fields)
                        if phase == "old-exited" and case == "external-low":
                            start_replacement()

                    def successful_start(*_):
                        start_replacement()
                        return SimpleNamespace(returncode=0)

                    start = owner.start_canonical_daemon
                    with (
                        patch.object(owner, "command") as command,
                        patch.object(
                            owner, "command_result", side_effect=successful_start
                        ),
                        patch.object(
                            owner, "event", side_effect=record_and_launch_external
                        ),
                        patch.object(
                            owner,
                            "start_canonical_daemon",
                            side_effect=(
                                start
                                if case == "desktop-during-start"
                                else start_replacement
                            ),
                        ) as launch,
                    ):
                        with self.assertRaisesRegex(
                            RuntimeError, refusal or "serving-child-exited"
                        ):
                            owner.activate()
                        if refusal:
                            self.assertIsNone(old.poll())
                            self.assertEqual(
                                resource.prlimit(old.pid, resource.RLIMIT_NOFILE),
                                (1024, hard),
                            )
                            launch.assert_not_called()
                            command.assert_not_called()
                            continue
                        self.assertEqual(
                            owner.receipt["serving"]["pid"], children[-1].pid
                        )
                        self.assertEqual(
                            owner.receipt["servingNofile"],
                            {
                                "soft": 1024 if case == "external-low" else hard,
                                "hard": hard,
                            },
                        )
                        if case == "external-low":
                            self.assertEqual(owner.receipt["result"], "failed")
                            self.assertEqual(
                                owner.receipt["events"][-1]["reason"],
                                "serving-nofile-limit-mismatch",
                            )
                            launch.assert_not_called()
                            command.assert_not_called()
                        else:
                            self.assertEqual(owner.receipt["result"], "passed")
                            self.assertEqual(
                                launch.call_count,
                                int(case in {"replacement", "desktop-during-start"}),
                            )
                            command.assert_called_once()
                            if case in {"desktop-during-start", "adopt-desktop"}:
                                import verify_large_usage_reviews as review

                                self.assertEqual(
                                    owner.receipt["ownershipMode"], "desktop-owned"
                                )
                                serving = launcher.peer(endpoint)
                                with (
                                    patch.object(review, "NOFILE", hard),
                                    patch.object(review, "identity", fixture_identity),
                                ):
                                    self.assertEqual(
                                        review.verify_review_server(plan, serving),
                                        owner.receipt["owner"],
                                    )
                                    with self.assertRaisesRegex(RuntimeError, "pinned"):
                                        review.verify_review_server(
                                            plan, {**serving, "startTicks": "changed"}
                                        )
                            if case == "desktop-during-start":
                                self.assertIn(
                                    "desktop-won-canonical-start",
                                    [
                                        event["phase"]
                                        for event in owner.receipt["events"]
                                    ],
                                )
                finally:
                    if owner is not None and hasattr(owner, "install_lock"):
                        owner.install_lock.close()
                    resource.setrlimit(resource.RLIMIT_NOFILE, inherited)
                    for child in children:
                        if child.poll() is None:
                            child.terminate()
                        child.wait(timeout=10)
                        child.stdout.close()
                        child.stderr.close()

    def make_fixture(self, root, server, checked_at_ms=None):
        from local_deploy_owner import identity, package_digest

        package_root = root / "package-root"
        package = package_root / "package"
        (package / "bin").mkdir(parents=True)
        shutil.copy2(sys.executable, package / "bin/codex")
        (package / "resources").mkdir()
        (package / "resources/rg").write_bytes(b"companion-resource")
        (package / "codex-package.json").write_text(
            json.dumps(
                {
                    "entrypoint": "bin/codex",
                    "target": "x86_64-unknown-linux-gnu",
                    "version": "fixture-version",
                }
            )
        )
        source_sha = "a" * 64
        (package_root / "source.json").write_text(
            json.dumps({"source_sha256": source_sha})
        )
        (package_root / "completion.json").write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "claim": "preliminary",
                    "source_sha256": source_sha,
                    "capabilities": [
                        {
                            "id": "native-linux-package",
                            "state": "real_e2e",
                            "evidence_refs": ["run/earlier-package/package-smoke"],
                        },
                        {
                            "id": "live-sparse-job-attribution",
                            "state": "fixture_only",
                            "evidence_refs": [],
                        },
                        {
                            "id": "account-routing-and-cli",
                            "state": "fixture_only",
                            "evidence_refs": [],
                        },
                        {
                            "id": "accepted-account-cli-output",
                            "state": "fixture_only",
                            "evidence_refs": [],
                        },
                        {
                            "id": "local-usage-capability",
                            "state": "fixture_only",
                            "evidence_refs": [],
                        },
                        {
                            "id": "desktop-profile-authentication",
                            "state": "fixture_only",
                            "evidence_refs": [],
                        },
                        {
                            "id": "unknown-capability",
                            "state": "fixture_only",
                            "evidence_refs": [],
                        },
                    ],
                }
            )
        )
        serving = {**identity(server.pid), "noNewPrivileges": 0}
        now = int(time.time() * 1000)
        owner = {
            "result": "passed",
            "packageSha256": package_digest(package),
            "ownershipMode": "managed",
            "serving": serving,
            "events": [
                {"phase": "verify-rpc", "atMs": now - 1000},
                {"phase": "serving-verified", "atMs": now + 60_000},
            ],
        }
        owner_path = root / "owner-receipt.json"
        owner_path.write_text(json.dumps(owner))
        rpc_path = root / "rpc-proof.json"
        rpc_path.write_text(
            json.dumps(
                {
                    "result": "passed",
                    "checkedAtMs": checked_at_ms or now,
                    "realModelTurn": True,
                    "usageSparseControlCapability": True,
                    "sparseJourney": True,
                    "sparseReportVerified": True,
                    "sparseDeclarationsObserved": 3,
                    "sparseThreadId": "fixture-thread",
                    "sparseBoundOperations": 2,
                    "sparseUnattributedOperations": 1,
                    "sparseOutcomeRows": ["fixture-outcome-a", "fixture-outcome-b"],
                    "accountAuthStatusAgrees": True,
                    "accountToolRequested": True,
                    "localUsageCapability": True,
                    "localUsageRepositoryIdentity": True,
                    "localUsageSummary": True,
                    "originalChatResumed": True,
                    "secondClientReattached": True,
                }
            )
        )
        return package_root, owner_path, rpc_path, source_sha, serving

    def qualify_args(self, package_root, owner, rpc, source_root, output, home):
        return SimpleNamespace(
            package_root=str(package_root),
            owner_receipt=str(owner),
            rpc_proof=str(rpc),
            source_root=str(source_root),
            output=str(output),
            artifact="native-linux-gnu",
            target="x86_64-unknown-linux-gnu",
            worktree_id="w0123456789abcdef",
            run_id="t20261111T150000Z-abc123",
            check="qualify-local",
            codex_home=str(home),
        )

    def run_qualifier(self, arguments):
        import local_deploy_owner
        import qualify_local_delivery

        actual_identity = local_deploy_owner.identity

        def contract_identity(pid):
            return {**actual_identity(pid), "noNewPrivileges": 0}

        with (
            patch.object(
                qualify_local_delivery, "identity", side_effect=contract_identity
            ),
            # peer() resolves identity in its defining module. Normalize only
            # this field there too, preserving actual Unix peer credentials.
            patch.object(local_deploy_owner, "identity", side_effect=contract_identity),
            patch.object(
                qualify_local_delivery,
                "authoritative_source_sha256",
                return_value="a" * 64,
            ),
            patch.object(
                qualify_local_delivery.subprocess,
                "run",
                return_value=SimpleNamespace(stdout="codex-cli fixture-version\n"),
            ),
        ):
            qualify_local_delivery.qualify(arguments)

    def test_success_retains_actual_package_and_exact_delivery_contract(self):
        from local_deploy_owner import digest

        with tempfile.TemporaryDirectory(prefix="qualify-", dir="/tmp") as temporary:
            root = Path(temporary)
            home = root / "home"
            endpoint = home / "app-server-control/app-server-control.sock"
            endpoint.parent.mkdir(parents=True)
            server = self.start_server(endpoint)
            try:
                package_root, owner, rpc, _, _ = self.make_fixture(root, server)
                output = root / "qualified"
                self.run_qualifier(
                    self.qualify_args(package_root, owner, rpc, root, output, home)
                )
                delivery = json.loads((output / "delivery.json").read_text())
                self.assertEqual(delivery["kind"], "local-executable")
                self.assertEqual(delivery["file"], "package/bin/codex")
                self.assertEqual(delivery["observation"], "executable_smoke_passed")
                self.assertEqual(
                    delivery["access"],
                    "artifact://w0123456789abcdef/t20261111T150000Z-abc123/qualify-local/native-linux-gnu/package/bin/codex",
                )
                self.assertEqual(
                    delivery["observed_sha256"], digest(output / "package/bin/codex")
                )
                self.assertEqual(
                    (output / "package/resources/rg").read_bytes(),
                    b"companion-resource",
                )
                completion = json.loads((output / "completion.json").read_text())
                self.assertEqual(completion["claim"], "preliminary")
                states = {
                    item["id"]: item["state"] for item in completion["capabilities"]
                }
                self.assertEqual(
                    states,
                    {
                        "native-linux-package": "real_e2e",
                        "live-sparse-job-attribution": "real_e2e",
                        "account-routing-and-cli": "fixture_only",
                        "accepted-account-cli-output": "fixture_only",
                        "local-usage-capability": "real_e2e",
                        "desktop-profile-authentication": "real_e2e",
                        "unknown-capability": "fixture_only",
                    },
                )
                for capability in completion["capabilities"]:
                    if capability["state"] == "real_e2e":
                        self.assertEqual(
                            capability["evidence_refs"][-1],
                            "run/t20261111T150000Z-abc123/qualify-local",
                        )
                        self.assertNotIn("pending", capability["expected_result"])
            finally:
                server.terminate()
                server.wait(timeout=10)
                server.stdout.close()
                server.stderr.close()

    def test_stale_rpc_proof_rejected_while_old_serving_process_lives(self):
        with tempfile.TemporaryDirectory(
            prefix="qualify-stale-", dir="/tmp"
        ) as temporary:
            root = Path(temporary)
            home = root / "home"
            endpoint = home / "app-server-control/app-server-control.sock"
            endpoint.parent.mkdir(parents=True)
            server = self.start_server(endpoint)
            try:
                package_root, owner, rpc, _, _ = self.make_fixture(
                    root, server, checked_at_ms=int(time.time() * 1000) - 16 * 60 * 1000
                )
                with self.assertRaisesRegex(RuntimeError, "sparse-proof-stale"):
                    self.run_qualifier(
                        self.qualify_args(
                            package_root, owner, rpc, root, root / "out", home
                        )
                    )
                self.assertIsNone(server.poll())
            finally:
                server.terminate()
                server.wait(timeout=10)
                server.stdout.close()
                server.stderr.close()

    def test_changed_current_peer_rejected_even_when_old_pid_remains_alive(self):
        from local_deploy_owner import identity

        with tempfile.TemporaryDirectory(
            prefix="qualify-peer-", dir="/tmp"
        ) as temporary:
            root = Path(temporary)
            home = root / "home"
            endpoint = home / "app-server-control/app-server-control.sock"
            endpoint.parent.mkdir(parents=True)
            old = self.start_server(endpoint)
            replacement = None
            try:
                package_root, owner, rpc, _, old_identity = self.make_fixture(root, old)
                old.send_signal(signal.SIGUSR1)
                self.assertTrue(select.select([old.stdout], [], [], 10)[0])
                self.assertEqual(old.stdout.readline(), b"released\n")
                self.assertIsNone(old.poll())
                replacement = self.start_server(endpoint)
                self.assertNotEqual(
                    old_identity["pid"], identity(replacement.pid)["pid"]
                )
                with self.assertRaisesRegex(
                    RuntimeError, "serving-control-peer-identity-mismatch"
                ):
                    self.run_qualifier(
                        self.qualify_args(
                            package_root, owner, rpc, root, root / "out", home
                        )
                    )
            finally:
                if replacement is not None:
                    replacement.terminate()
                    replacement.wait(timeout=10)
                    replacement.stdout.close()
                    replacement.stderr.close()
                if old.poll() is None:
                    old.terminate()
                    old.wait(timeout=10)
                old.stdout.close()
                old.stderr.close()


if __name__ == "__main__":
    unittest.main()
