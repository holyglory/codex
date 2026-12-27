#!/usr/bin/env python3
"""Measure complete usage_stats reviews on Linux, including all continuation pages."""

import argparse
import json
import os
import resource
import struct
import subprocess
import time
from pathlib import Path

from local_deploy_owner import digest, peer
from verify_large_usage_reviews import require, status

PAGE_BYTES = 24_000
TARGET = Path("codex-rs/target")


def executable(candidate, home):
    if candidate is None:
        binary = home / "packages/standalone/current/bin/codex"
        serving = peer(home / "app-server-control/app-server-control.sock")
        require(serving and serving["uid"] == os.getuid(), "wrong daemon owner")
        expected = serving["executableSha256"]
    else:
        binary = candidate / "verified/package/bin/codex"
        manifest = json.loads((candidate / "sealed/native-manifest.json").read_bytes())
        proof = candidate / "sealed/verification.json"
        require(
            digest(proof) == manifest["verification_sha256"], "verification changed"
        )
        receipt = json.loads(proof.read_bytes())
        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip()
        require(
            receipt["source_commit"] == manifest["commit"] == commit
            and receipt["runtime_executed"]
            and receipt["status"] == manifest["status"] == "success",
            "candidate mismatch",
        )
        expected = receipt["executable_sha256"]
    require(digest(binary) == expected, "wrong executable")
    print(subprocess.check_output([binary, "--version"], text=True).strip(), flush=True)
    return binary


def append_section(report, section, progress):
    path = section["path"]
    require(path.startswith("/"), "invalid section pointer")
    keys = [k.replace("~1", "/").replace("~0", "~") for k in path[1:].split("/")]
    key = keys.pop()
    parent = report
    for part in keys:
        parent = parent[int(part) if isinstance(parent, list) else part]
    if isinstance(parent, list):
        key = int(key)
        require(
            0 <= key < len(parent) and "value" not in section, "invalid array target"
        )
    elif "value" in section:
        require(key not in parent and path not in progress, "duplicate section")
        parent[key] = section["value"]
        progress[path] = (1, 1)
        return
    offset, total = progress.get(path, (0, section["total"]))
    require((offset, total) == (section["offset"], section["total"]), "section gap")
    if "items" in section:
        if isinstance(parent, dict):
            parent.setdefault(key, [])
        parent[key].extend(section["items"])
        offset += len(section["items"])
    else:
        if isinstance(parent, dict):
            parent.setdefault(key, "")
        parent[key] += section["text"]
        offset += len(section["text"].encode())
    require(offset <= total, "oversized section")
    progress[path] = (offset, total)


def validate(pages, finish, descendants):
    report = pages[0].copy()
    require(
        report["kind"] == "performanceReview"
        and report["window"] == {"fromAtMs": 0, "toAtMs": finish}
        and report["includeDescendants"] is descendants,
        "wrong review scope",
    )
    outcomes = report["outcomes"] = dict(report["outcomes"], rows=[])
    progress = {}
    for page in pages:
        for key in (
            "snapshotGeneration",
            "journalWatermark",
            "window",
            "includeDescendants",
        ):
            require(page[key] == report[key], "changed snapshot")
        require(
            page["outcomes"]["totalRows"] == outcomes["totalRows"], "changed totals"
        )
        outcomes["rows"].extend(page["outcomes"]["rows"])
        for section in page.get("reportSections", []):
            append_section(report, section, progress)
    require(all(n == total for n, total in progress.values()), "incomplete section")
    require(len(outcomes["rows"]) == outcomes["totalRows"], "incomplete outcomes")
    operations = report["counts"]["operations"]
    require(
        operations > 0
        and operations == sum(row["count"] for row in report["operationsByActivity"])
        and operations == outcomes["totals"]["operations"]
        and operations
        == outcomes["attributed"]["operations"] + outcomes["unattributed"]["operations"]
        and outcomes["attributed"]["operations"]
        == sum(row["effort"]["operations"] for row in outcomes["rows"]),
        "inconsistent operation totals",
    )
    groups = [
        sorted((r["phase"], r["activity"]) for r in report[field])
        for field in ("operationsByActivity", "timingByActivity", "costsByActivity")
    ]
    require(groups[0] == groups[1] == groups[2], "activity gap")
    cost = report["cost"]
    require(
        report["timing"] == outcomes["timing"]
        and report["coverage"]
        and report["contextSize"]
        and report["retention"]
        and cost == outcomes["cost"]
        and cost["basis"] == "api_equivalent"
        and cost["currency"] == "USD"
        and isinstance(cost["rateCardRefs"], list)
        and all(
            "activities" in row["effort"] and "rateCardRefs" in row["effort"]["cost"]
            for row in outcomes["rows"]
        ),
        "missing coverage, timing or pricing detail",
    )
    for component in (
        "estimated",
        "input",
        "output",
        "cachedInput",
        "cacheWrite",
        "reasoning",
    ):
        key = component + "UsdMicros"
        amount = sum(row["cost"][key] or 0 for row in report["costsByActivity"])
        require(amount == (cost[key] or 0), "inconsistent cost component")
    return operations


def read_review(worker, home, current, thread, finish, descendants, start):
    query = {
        "action": "performance_review",
        "thread_id": thread,
        "from_at_ms": 0,
        "to_at_ms": finish,
        "include_descendants": descendants,
        "outcome_limit": 8,
    }
    request = [{"Unix": list(os.fsencode(p))} for p in (home, Path.cwd())]
    request.extend([current, PAGE_BYTES, query])
    pages, cursors = [], set()
    while True:
        payload = json.dumps(request).encode()
        remaining = start + 60_000_000_000 - time.perf_counter_ns()
        require(remaining > 0, "review exceeded one minute")
        worker.stdin.write(struct.pack(">QI", remaining, len(payload)) + payload)
        worker.stdin.flush()
        header = worker.stdout.read(4)
        require(len(header) == 4, "worker exited")
        (size,) = struct.unpack(">I", header)
        require(0 < size <= PAGE_BYTES + len(b'{"Ok":}'), "unexpected frame length")
        response = worker.stdout.read(size)
        require(len(response) == size, "short frame")
        page = json.loads(response).get("Ok")
        require(page is not None, "review unavailable")
        if not pages:
            first = (time.perf_counter_ns() - start) / 1e6
        pages.append(page)
        cursor = page["outcomes"]["nextCursor"]
        if cursor is None:
            break
        require(cursor not in cursors and len(pages) < 2048, "invalid pagination")
        cursors.add(cursor)
        query["outcome_cursor"] = cursor
    elapsed = (time.perf_counter_ns() - start) / 1e6
    operations = validate(pages, finish, descendants)
    soft, hard = resource.prlimit(worker.pid, resource.RLIMIT_AS)
    require(0 < soft <= hard <= 7 << 30, "worker ceiling missing")
    return {
        "pages": len(pages),
        "firstMs": round(first, 2),
        "elapsedMs": elapsed,
        "operations": operations,
        "peakKiB": status(worker.pid, "VmHWM"),
    }


def measure(candidate):
    home = Path.home() / ".codex"
    binary = executable(candidate, home)
    totals = json.loads((home / "usage-v2/manifest.json").read_bytes())["threadTotals"]
    chats = sorted(totals, key=lambda k: totals[k]["records"], reverse=True)[:5]
    current, comparison = (
        (TARGET / name).read_text().strip()
        for name in ("review-thread-id", "review-comparison-thread-id")
    )
    require(
        len(chats) == 5 and current in totals and comparison in totals, "missing corpus"
    )
    samples = []
    # Each scope includes the cost of starting a new process on its first read.
    for descendants, ids in ((False, [*chats, current, comparison]), (True, [current])):
        start = time.perf_counter_ns()
        with subprocess.Popen(
            [binary, "--codex-internal-usage-worker", "tool"],
            env={},
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as worker:
            for iteration in range(2):
                finish = time.time_ns() // 1_000_000
                for rank, thread in enumerate(ids, 1):
                    result = read_review(
                        worker, home, current, thread, finish, descendants, start
                    )
                    print(
                        json.dumps(
                            dict(
                                result, tree=descendants, rank=rank, iteration=iteration
                            )
                        ),
                        flush=True,
                    )
                    samples.append(result["elapsedMs"])
                    start = time.perf_counter_ns()
            worker.stdin.close()
            require(worker.wait(timeout=10) == 0, "worker exit failure")
    print(json.dumps({"samples": len(samples), "maxMs": max(samples)}), flush=True)
    require(max(samples) < 1000, "paginated review exceeded one second")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--candidate", type=Path, help="Native release directory (default is live)"
    )
    measure(parser.parse_args().candidate)
