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
HOUR_MS = 3_600_000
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


def validate(pages, begin, finish, descendants):
    report = pages[0].copy()
    require(
        report["kind"] == "performanceReview"
        and report["window"] == {"fromAtMs": begin, "toAtMs": finish}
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
    # Missing model observations must not discard an operation or its timing.
    # Multiple token provenances can contribute to one activity cost.
    groups = {
        field: [(row["phase"], row["activity"]) for row in report[field]]
        for field in (
            "operationsByActivity",
            "timingByActivity",
            "tokensByActivity",
            "costsByActivity",
        )
    }
    operation_keys = set(groups["operationsByActivity"])
    token_keys = set(groups["tokensByActivity"])
    # A recorded wait can be the only event in a category within this window.
    wait_keys = {
        (r["phase"], r["activity"])
        for r in report["timingByActivity"]
        if r["timing"]["waitMs"]["measured"] or r["timing"]["waitMs"]["unknown"]
    }
    require(
        sorted(operation_keys | wait_keys) == sorted(groups["timingByActivity"])
        and sorted(token_keys) == sorted(groups["costsByActivity"])
        and token_keys.issubset(operation_keys),
        "activity gap",
    )
    for effort in [
        outcomes["totals"],
        outcomes["attributed"],
        outcomes["unattributed"],
        *(row["effort"] for row in outcomes["rows"]),
    ]:
        require(
            sum(v["measured"] for v in effort["activities"].values())
            == effort["providerTotalTokens"]["measured"],
            "inconsistent outcome activity tokens",
        )
    tokens = next(t for t in report["tokens"] if t["category"] == "total_tokens")
    require(
        sum(t["measuredTokens"] for t in report["tokensByActivity"])
        == tokens["measuredTokens"]
        == outcomes["totals"]["providerTotalTokens"]["measured"],
        "inconsistent token totals",
    )
    if begin and begin % HOUR_MS == 0:
        hours = report["providerTokenHours"]
        starts = [row["startMs"] for row in hours]
        require(
            starts == sorted(set(starts))
            and all(begin <= t < finish and t % HOUR_MS == 0 for t in starts)
            and sum(row["measuredTokens"] for row in hours) == tokens["measuredTokens"]
            and sum(row["observationCount"] for row in hours) == tokens["observations"]
            and sum(row["unknownObservations"] for row in hours)
            == tokens["unknownObservations"],
            "inconsistent hourly coverage",
        )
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


def exchange(worker, request, start, max_bytes):
    payload = json.dumps(request).encode()
    remaining = start + 60_000_000_000 - time.perf_counter_ns()
    require(remaining > 0, "review exceeded one minute")
    worker.stdin.write(struct.pack(">QI", remaining, len(payload)) + payload)
    worker.stdin.flush()
    header = worker.stdout.read(4)
    require(len(header) == 4, "worker exited")
    (size,) = struct.unpack(">I", header)
    require(0 < size <= max_bytes, "unexpected frame length")
    response = worker.stdout.read(size)
    require(len(response) == size, "short frame")
    envelope = json.loads(response)
    if "Ok" not in envelope:
        error = envelope.get("Err")
        if isinstance(error, dict):
            if "exceeds byte limit" in error.get("message", ""):
                raise RuntimeError("local review exceeds the public reply size")
            raise RuntimeError(f"review unavailable (code {error.get('code')})")
        raise RuntimeError("review unavailable")
    return envelope["Ok"]


def read_review(worker, home, current, thread, begin, finish, descendants, start):
    query = {
        "action": "performance_review",
        "thread_id": thread,
        "from_at_ms": begin,
        "to_at_ms": finish,
        "include_descendants": descendants,
        "outcome_limit": 8,
    }
    request = [{"Unix": list(os.fsencode(p))} for p in (home, Path.cwd())]
    request.extend([current, PAGE_BYTES, query])
    pages, cursors = [], set()
    while True:
        page = exchange(worker, request, start, PAGE_BYTES + len(b'{"Ok":}'))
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
    operations = validate(pages, begin, finish, descendants)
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
    for window, descendants, ids in (
        ("all", False, [*chats, current, comparison]),
        ("all", True, [current]),
        ("rolling", True, [current]),
        ("hourly", True, [current]),
    ):
        start = time.perf_counter_ns()
        with subprocess.Popen(
            [binary, "--codex-internal-usage-worker", "tool"],
            env={},
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as worker:
            # Include startup I/O in the first sample, as we do for wall time.
            # Kernel storage reads exclude data served from the page cache.
            previous_reads = 0
            for iteration in range(2):
                finish = time.time_ns() // 1_000_000
                if window == "hourly":
                    finish -= finish % HOUR_MS
                begin = 0 if window == "all" else finish - 24 * HOUR_MS
                for rank, thread in enumerate(ids, 1):
                    result = read_review(
                        worker, home, current, thread, begin, finish, descendants, start
                    )
                    counters = dict(
                        line.split(": ", 1)
                        for line in Path(f"/proc/{worker.pid}/io")
                        .read_text()
                        .splitlines()
                    )
                    reads = int(counters["read_bytes"])
                    result["storageReadBytes"] = reads - previous_reads
                    previous_reads = reads
                    print(
                        json.dumps(
                            dict(
                                result,
                                window=window,
                                tree=descendants,
                                rank=rank,
                                iteration=iteration,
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
