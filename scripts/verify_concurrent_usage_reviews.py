#!/usr/bin/env python3
"""Time overlapping Linux localUsage and paginated usage_stats worker reads."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import resource
import subprocess
from threading import Barrier, BrokenBarrierError
import time

from verify_large_usage_reviews import require, status, validate
from verify_paginated_usage_reviews import TARGET, exchange, executable, read_review


def read_local(worker, home, thread, finish, start, snapshot):
    query = {
        "fromAtMs": 0,
        "toAtMs": finish,
        "threadId": thread,
        "includeReview": True,
        "expectedSnapshot": snapshot,
    }
    request = [{"Unix": list(os.fsencode(home))}, query]
    result = exchange(worker, request, start, 3 << 20)
    elapsed = (time.perf_counter_ns() - start) / 1e6
    operations, groups, rows = validate(result, thread, finish)
    soft, hard = resource.prlimit(worker.pid, resource.RLIMIT_AS)
    require(0 < soft <= hard <= 7 << 30, "local worker ceiling missing")
    watermark = result["snapshot"]["sourceWatermark"]
    require(watermark and snapshot in (None, watermark), "local snapshot changed")
    return watermark, {
        "operations": operations,
        "groups": groups,
        "rows": rows,
        "elapsedMs": elapsed,
        "peakKiB": status(worker.pid, "VmHWM"),
    }


def exercise(binary, home, current, scopes, barrier, role):
    samples = []
    worker = None
    snapshot = None
    try:
        for thread, tree, finish in scopes:
            barrier.wait(timeout=75)
            start = time.perf_counter_ns()
            if worker is None:
                # The first measurement includes launch and snapshot initialization.
                worker = subprocess.Popen(
                    [binary, "--codex-internal-usage-worker", role],
                    env={},
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                )
            if role == "local":
                # Retain one point-in-time view for the pass, as the RPC client does.
                snapshot, result = read_local(
                    worker, home, thread, finish, start, snapshot
                )
            else:
                result = read_review(
                    worker, home, current, thread, 0, finish, tree, start
                )
            samples.append((start, result))
    except BaseException as exc:
        if hasattr(exc, "add_note"):
            exc.add_note(f"{role} worker at sample {len(samples) + 1}")
        barrier.abort()
        raise
    finally:
        if worker is not None:
            with worker:
                worker.stdin.close()
                require(worker.wait(timeout=10) == 0, "worker exit failure")
    return samples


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
    times = []
    # Exercise both large first pages from a fresh process. The public RPC reads
    # a single chat even when the tool is reconstructing its whole subtree.
    with ThreadPoolExecutor(max_workers=2) as pool:
        for iteration in range(2):
            order = [1, 2, 3, 4, 5, 6, 7]
            if iteration:
                order[0], order[1] = order[1], order[0]
            ids = [*chats, current, comparison]
            finish = time.time_ns() // 1_000_000
            scopes = [(ids[rank - 1], False, finish) for rank in order]
            # Use a distinct end time on the last pair so the repeated direct
            # scope cannot reuse its previous serialized reply.
            scopes.append((current, True, finish - 1))
            barrier = Barrier(2)
            pair = [
                pool.submit(exercise, binary, home, current, scopes, barrier, role)
                for role in ("tool", "local")
            ]
            # Surface the worker failure that interrupted the other request.
            try:
                tool, local = (f.result() for f in pair)
            except BrokenBarrierError:
                for future in pair:
                    if not isinstance(future.exception(), BrokenBarrierError):
                        future.result()
                raise
            for index, ((t0, pages), (t1, rpc)) in enumerate(
                zip(tool, local, strict=True)
            ):
                delta = (t1 - t0) / 1e6
                overlap = min(pages["elapsedMs"], delta + rpc["elapsedMs"]) - max(
                    0, delta
                )
                require(overlap > 0, "requests did not overlap")
                times.extend([pages["elapsedMs"], rpc["elapsedMs"]])
                print(
                    json.dumps(
                        {
                            "iteration": iteration,
                            "rank": ids.index(scopes[index][0]) + 1,
                            "fresh": index == 0,
                            "tree": scopes[index][1],
                            "overlapMs": round(overlap, 2),
                            "tool": pages,
                            "local": rpc,
                        }
                    ),
                    flush=True,
                )
    print(json.dumps({"samples": len(times), "maxMs": max(times)}), flush=True)
    require(max(times) < 1000, "concurrent review exceeded one second")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path)
    measure(parser.parse_args().candidate)
