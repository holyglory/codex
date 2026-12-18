#!/usr/bin/env python3
"""Measure public local reviews on large chats without exporting their contents."""

import argparse
import json
import os
from pathlib import Path
import resource
import time

from local_deploy_owner import connected_peer
from local_deploy_rpc import Rpc, valid_cost


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def status(pid, field):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith(field + ":"):
            return int(line.split()[1])
    raise RuntimeError("missing process measurement")


def review_process(pid):
    # A worker can be a child of any thread in the serving process.
    for children in Path(f"/proc/{pid}/task").glob("*/children"):
        try:
            candidates = children.read_text().split()
        except FileNotFoundError:
            continue
        for child in candidates:
            try:
                args = Path(f"/proc/{child}/cmdline").read_bytes().split(b"\0")
                if args[1:3] != [b"--codex-internal-usage-worker", b"local"]:
                    continue
                soft, hard = resource.prlimit(int(child), resource.RLIMIT_AS)
                require(0 < soft <= hard <= 7 << 30, "worker ceiling missing")
                return int(child), status(child, "VmHWM")
            except (FileNotFoundError, ProcessLookupError):
                continue
    raise RuntimeError("isolated local review process missing")


def validate(result, thread, finish):
    report = result["report"]
    review = result["review"]
    require(report["scope"] == {"type": "thread", "id": thread}, "wrong chat")
    require(report["timeRange"] == {"startMs": 0, "endMs": finish}, "wrong range")
    totals = review["totals"]
    activities = review["activities"]
    operations = totals["operations"]
    require(operations > 0, "empty historical selection")
    require(sum(row["operations"] for row in activities) == operations, "activity gap")
    require(
        valid_cost(totals["cost"], totals["model_requests"], source=True), "cost gap"
    )
    outcomes = review["outcomes"]
    require(len(outcomes["rows"]) == outcomes["totalRows"], "outcome gap")
    return operations, len(activities), len(outcomes["rows"])


def measure(plan, rounds):
    home = Path(plan["codexHome"])
    server = Rpc(home / "app-server-control/app-server-control.sock")
    try:
        peer = connected_peer(server.connection)
        pid = peer["pid"]
        require(
            peer["managed"]
            and peer["uid"] == os.getuid()
            and peer["executableSha256"] == plan["executableSha256"]
            and pid
            == json.loads((home / "app-server-daemon/daemon.pid").read_bytes())["pid"],
            "unexpected serving process",
        )
        server.connection.settimeout(65)
        server.call(
            "initialize",
            {
                "clientInfo": {"name": "local_review_latency", "version": "1"},
                "capabilities": {"experimentalApi": True},
            },
        )
        server.send({"method": "initialized", "params": {}})
        root = home / "usage-v2"
        totals = json.loads((root / "manifest.json").read_bytes())["threadTotals"]
        chats = sorted(totals, key=lambda k: totals[k]["records"], reverse=True)[:5]
        require(len(chats) == 5, "large-chat corpus unavailable")
        current = os.environ.get("CODEX_THREAD_ID")
        if current in totals and current not in chats:
            chats.append(current)
        before = status(pid, "VmRSS")
        samples = []
        workers = set()
        for iteration in range(rounds):
            # One immutable view per pass. The server guarantees four active
            # views and permits additional scopes against an existing one.
            finish = time.time_ns() // 1_000_000
            snapshot = None
            for rank, thread in enumerate(chats, 1):
                start = time.perf_counter_ns()
                result = server.call(
                    "localUsage/summary",
                    {
                        "fromAtMs": 0,
                        "toAtMs": finish,
                        "threadId": thread,
                        "includeReview": True,
                        "expectedSnapshot": snapshot,
                    },
                )
                elapsed = (time.perf_counter_ns() - start) / 1_000_000
                actual = result["snapshot"]["sourceWatermark"]
                require(
                    snapshot is None or snapshot == actual,
                    "snapshot changed within a pass",
                )
                snapshot = actual
                operations, groups, rows = validate(result, thread, finish)
                worker, peak = review_process(pid)
                workers.add(worker)
                samples.append(elapsed)
                print(
                    json.dumps(
                        {
                            "pass": iteration + 1,
                            "rank": rank,
                            "records": totals[thread]["records"],
                            "operations": operations,
                            "activities": groups,
                            "outcomes": rows,
                            "elapsedMs": round(elapsed, 2),
                            "workerPeakKiB": peak,
                        }
                    ),
                    flush=True,
                )
        require(
            connected_peer(server.connection) == peer, "daemon changed during review"
        )
        samples.sort()
        print(
            json.dumps(
                {
                    "samples": len(samples),
                    "maxMs": round(samples[-1], 2),
                    "medianMs": round(samples[len(samples) // 2], 2),
                    "workers": len(workers),
                    "daemonRssDeltaKiB": status(pid, "VmRSS") - before,
                }
            ),
            flush=True,
        )
        require(max(samples) < 1000, "large-chat review exceeded one second")
    finally:
        server.connection.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=3, choices=range(1, 5))
    args = parser.parse_args()
    measure(json.loads(args.plan.read_bytes()), args.rounds)
