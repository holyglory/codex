"""Measure the packaged tool against a private, independently captured usage snapshot."""

from contextlib import contextmanager, nullcontext
import ctypes
import hashlib
import json
import mmap
import os
from pathlib import Path
import resource
import statistics
import struct
import subprocess
import sys
import threading
import time

from local_deploy_owner import connected_peer
from local_deploy_rpc import Rpc, RpcError, verify_connection
from verify_large_usage_reviews import review_process, validate, valid_cost

# The replay wrapper pins and copies this frontier before starting its reader.
root = Path(sys.argv[1]).resolve(strict=True)
assert root.name == "usage-v2" and (root / ".private-replay").is_file()
assert root.parent.name.startswith("projection-replay.") and root.parent == Path(
    os.environ["TMPDIR"]
)
assert root.parent.parent == Path("/mnt/build-storage/codex/rebase173-tmp")
assert root != Path.home() / ".codex/usage-v2"
earlier_package = Path(
    "/home/projects/codexmulti/repos/codex/worktrees/usage-v8-gnu-1778/CodexMulti/codex-rs/target/stable177-3-m12-native/verified/package/bin/codex"
)
binary = Path(
    "/home/projects/codexmulti/repos/codex/worktrees/usage-v8-gnu-1778/CodexMulti/codex-rs/target/stable177-3-m15-native/verified/package/bin/codex"
)
for executable, revision in (
    (earlier_package, "5b2be6903d006d9b3036449f88262bdbb78c3a0a"),
    (binary, "97fa12d3ebfb695cb558e6e66827ca59fdf96077"),
):
    verified = executable.parents[2]
    source = verified.parent / "sealed"
    proof = (verified / "verification.json").read_bytes()
    receipt = json.loads(proof)
    sealed = json.loads((source / "native-manifest.json").read_bytes())
    assert sealed["verification_sha256"] == hashlib.sha256(proof).hexdigest()
    assert sealed["source_commit"] == receipt["source_commit"] == revision
    assert sealed["status"] == receipt["status"] == "success"
    assert sealed["runtime_executed"] and receipt["runtime_executed"]
    with executable.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    assert digest == receipt["executable_sha256"]
    print("verified source", revision, "executable", digest, flush=True)
current = Path("codex-rs/target/review-thread-id").read_text().strip()
manifest = json.loads((root / "manifest.json").read_bytes())
counts = manifest["threadTotals"]
top = sorted(counts, key=lambda x: -counts[x]["records"])[:5]
assert current in counts and current not in top
chats = [*top, current]


def path(p):
    return {"Unix": list(os.fsencode(p))}


def elapsed(start):
    return round((time.monotonic_ns() - start) / 1e6, 2)


def high_water(pid):
    fields = Path(f"/proc/{pid}/status").read_text().splitlines()
    return int(next(row.split()[1] for row in fields if row.startswith("VmHWM:")))


@contextmanager
def process(role, executable=binary):
    with subprocess.Popen(
        [executable, "--codex-internal-usage-worker", role],
        cwd=root.parent,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env={
            "PATH": os.environ["PATH"],
            "HOME": str(root.parent),
            "TMPDIR": str(root.parent),
            **(
                {"CODEX_USAGE_PROFILE_REPORT": "1"}
                if role in ("tool", "global")
                else {}
            ),
        },
    ) as worker:
        try:
            yield worker
        except BaseException:
            worker.stdin.close()
            worker.wait(timeout=10)
            raise
        else:
            worker.stdin.close()
            assert worker.wait(timeout=10) == 0


class ExpiredWorker(TimeoutError):
    """The isolated worker's own watchdog interrupted this operation."""


def request(worker, data):
    raw = json.dumps(data, separators=(",", ":")).encode()
    worker.stdin.write(struct.pack(">QI", 60_000_000_000, len(raw)) + raw)
    worker.stdin.flush()
    reply = worker.stdout.read(4)
    if len(reply) != 4:
        code = worker.wait(timeout=10)
        if code == 124:
            raise ExpiredWorker("watchdog fired")
        raise RuntimeError(f"worker ended before reply, status {code}")
    (size,) = struct.unpack(">I", reply)
    assert 0 < size <= 3 * 1024**2
    body = worker.stdout.read(size)
    assert len(body) == size
    assert resource.prlimit(worker.pid, resource.RLIMIT_AS) == (7 << 30, 7 << 30)
    return json.loads(body)


def report(worker, thread, finish, start=0):
    params = dict(
        action="performance_review", outcome_limit=50, from_at_ms=start, to_at_ms=finish
    )
    if thread == current:
        params.update(scope="current_chat")
    else:
        params.update(thread_id=thread)
    snapshots = set()
    seen = set()
    pages = []
    first = time.monotonic_ns()
    while len(pages) < 4096:
        result = request(
            worker, [path(root.parent), path(root.parent), current, 24000, params]
        )
        if "Ok" not in result:
            raise RuntimeError(
                "performance review error " + str(result.get("Err"))[:128]
            )
        resp = result["Ok"]
        if not pages:
            cold = elapsed(first)
        snapshots.add(resp["snapshotGeneration"])
        pages.append(resp)
        cursor = resp["outcomes"]["nextCursor"]
        if cursor is None:
            assert len(snapshots) == 1
            return cold, pages
        assert cursor not in seen
        seen.add(cursor)
        params["outcome_cursor"] = cursor
    raise RuntimeError("pagination never completed")


def verify(pages, thread, *, allow_empty=False):
    value = pages[0]
    sections = []
    rows = []
    for page in pages:
        assert (
            len(json.dumps(page, separators=(",", ":"), ensure_ascii=False).encode())
            <= 24000
        )
        rows.extend(page["outcomes"]["rows"])
        sections.extend(page.get("reportSections", []))
    assert len(rows) == value["outcomes"]["totalRows"]
    value["outcomes"]["rows"] = rows
    totals = {}
    finished = {}
    for part in sections:
        *parents, field = [
            p.replace("~1", "/").replace("~0", "~") for p in part["path"].split("/")[1:]
        ]
        dst = value
        for parent in parents:
            dst = dst[int(parent) if isinstance(dst, list) else parent]
        if "value" in part:
            assert dst.get(field) is None
            dst[field] = part["value"]
            continue
        key = part["path"]
        assert part["total"] == totals.setdefault(key, part["total"])
        if "text" in part:
            base = dst.get(field) or ""
            assert len(base.encode()) == part["offset"]
            dst[field] = base + part["text"]
            finished[key] = len(dst[field].encode())
        else:
            base = dst.get(field) or []
            assert len(base) == part["offset"]
            base.extend(part["items"])
            dst[field] = base
            finished[key] = len(base)
    assert totals == finished
    assert value["evidence"]["thread_id"] == thread
    assert value["pendingEntries"] == 0
    operations = value["counts"]["operations"]
    assert operations == value["outcomes"]["totals"]["operations"]
    assert operations >= (0 if allow_empty else 1)
    acts = value["operationsByActivity"]
    assert operations == sum(x["count"] for x in acts)
    assert not any(x["remainder"] for x in acts)
    assert (
        operations
        == sum(x["effort"]["operations"] for x in rows)
        + value["outcomes"]["unattributed"]["operations"]
    )
    cost = value["cost"]
    assert (
        cost["observations"] == cost["pricedObservations"] + cost["unknownObservations"]
    )
    assert not cost["pricedObservations"] or cost["rateCardRefs"]
    for field in (
        "observations",
        "estimatedUsdMicros",
        "cachedInputTokens",
        "uncachedInputTokens",
        "cacheWriteTokens",
        "outputTokens",
        "reasoningTokens",
    ):
        amounts = [row["cost"].get(field) or 0 for row in value["costsByActivity"]]
        assert sum(amounts) == (cost.get(field) or 0), field
    return (
        operations,
        len(acts),
        len(rows),
        cost["pricedObservations"],
        cost["unknownObservations"],
    )


def counters(pid):
    task = Path("/proc") / str(pid)
    stats = (task / "stat").read_text().split(") ", 1)[1].split()
    io = dict(row.split(": ") for row in (task / "io").read_text().splitlines())
    return (
        round(1000 * (int(stats[11]) + int(stats[12])) / os.sysconf("SC_CLK_TCK")),
        int(io["read_bytes"]) // 1024,
        int(stats[9]),
    )


def resident_map(executable=binary):
    # mincore only inspects the existing file cache. It never faults in the
    # executable or asks the kernel to read it in advance of the measurement.
    pg = os.sysconf("SC_PAGE_SIZE")
    with (
        executable.open("rb") as source,
        mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_COPY) as mapping,
    ):
        pages = ctypes.create_string_buffer((len(mapping) + pg - 1) // pg)
        ptr = ctypes.c_void_p(ctypes.addressof(ctypes.c_ubyte.from_buffer(mapping)))
        assert ctypes.CDLL(None).mincore(ptr, ctypes.c_size_t(len(mapping)), pages) == 0
        return {i for i, x in enumerate(pages.raw) if x & 1}


@contextmanager
def private_app_server(executable=binary, *, label="deployed", verify=True):
    # Rehearse the same read-only activation RPCs against the sealed, private
    # history. No login, thread creation, credential access, or systemd unit.
    home = root.parent
    endpoint = home / f"{label}.sock"
    assert len(os.fsencode(endpoint)) < 106 and not endpoint.exists()
    before = resident_map()
    started = time.monotonic_ns()
    with subprocess.Popen(
        [executable, "app-server", "--listen", f"unix://{endpoint}"],
        cwd=home,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={
            "PATH": os.environ["PATH"],
            "HOME": str(home),
            "CODEX_HOME": str(home),
            "TMPDIR": str(home),
        },
    ) as server:
        rpc = None
        try:
            while not endpoint.exists():
                assert elapsed(started) < 30000 and server.poll() is None
                time.sleep(0.05)
            rpc = Rpc(endpoint)
            peer = connected_peer(rpc.connection)
            assert peer["pid"] == server.pid and peer["uid"] == os.getuid()
            assert os.path.samefile(f"/proc/{server.pid}/exe", executable)
            rpc.connection.settimeout(65)
            if not verify:
                # The normal activation smoke test requests its own snapshots.
                # Here all four immutable views must be free for the experiment.
                info = rpc.call(
                    "initialize",
                    {
                        "clientInfo": {"name": "local_review_limits", "version": "1"},
                        "capabilities": {"experimentalApi": True},
                    },
                )
                assert Path(info["codexHome"]) == home
                assert "0.177.3+multi.15" in info["userAgent"]
                rpc.send({"method": "initialized", "params": {}})
                yield rpc, server.pid
                return
            verify_connection(
                rpc,
                {
                    "codexHome": str(home),
                    "state": str(home),
                    "verificationCwd": str(Path.cwd()),
                    "verification": "rpc-only",
                    "version": "0.177.3+multi.15",
                },
            )
            proof = json.loads((home / "rpc.json").read_bytes())
            assert (
                proof["result"] == "passed" and proof["usageWorkContextBindingRequest"]
            )
            after = resident_map()
            print(
                f"app readyMs={elapsed(started)} priorKiB={len(before) * 4} readyKiB={len(after) * 4} newKiB={len(after - before) * 4}",
                flush=True,
            )
            yield rpc, server.pid
        finally:
            if rpc:
                rpc.connection.close()
            if server.poll() is None:
                server.terminate()
            assert server.wait(timeout=60) == 0


def snapshot_limits(executable, limit, label, finish=None):
    """Keep four recent snapshots open and read an uncached scope on each."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    assert 0 < limit <= hard
    resource.setrlimit(resource.RLIMIT_NOFILE, (limit, hard))
    try:
        if finish is not None:
            # A fresh app-server records its own process and taxonomy. Keep
            # the cross-build comparison on one immutable frontier by sending
            # the same requests to each package's actual local RPC child.
            with process("local", executable) as worker:
                return read_views(worker, worker.pid, limit, label, finish)
        with private_app_server(executable, label=label, verify=False) as (rpc, pid):
            assert resource.prlimit(pid, resource.RLIMIT_NOFILE)[0] == limit
            return read_views(rpc, pid, limit, label, None)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


def read_views(rpc, pid, limit, label, finish):
    views = []
    windows = []
    responses = []
    counts = []
    digests = []
    readings = []
    children = set()
    peaks = []
    frontiers = set()
    done = threading.Event()

    def descriptors(worker):
        return len(os.listdir(f"/proc/{worker}/fd"))

    def observe():
        while not done.wait(0.005):
            try:
                peaks.append(descriptors(child))
            except FileNotFoundError:
                return

    probe = None
    try:
        for i in range(8):
            # Use different chats on the second pass so the cached JSON
            # response for a lease cannot hide inability to read its files.
            rank = i % 4
            thread = chats[rank] if i < 4 else chats[(rank + 2) % len(chats)]
            expected = None if i < 4 else views[rank]
            # Exercise the real endpoint as well. Capture the window after
            # server initialization to include this process's startup rows.
            if expected is None:
                windows.append(
                    finish - rank if finish is not None else time.time_ns() // 1_000_000
                )
            end = windows[rank]
            params = dict(
                fromAtMs=0,
                toAtMs=end,
                threadId=thread,
                includeReview=True,
                expectedSnapshot=expected,
            )
            started = time.monotonic_ns()
            try:
                if finish is None:
                    data = rpc.call("localUsage/summary", params)
                else:
                    result = request(rpc, [path(root.parent), params])
                    if "Err" in result:
                        raise RpcError("localUsage/summary", result["Err"])
                    data = result["Ok"]
            except RpcError as error:
                if error.code == -32602 and label == "before-low":
                    assert expected is not None and elapsed(responses[rank]) >= 5000
                reason = (error.data or {}).get("reason", "unreported")
                print(
                    f"leases label={label} error={error.code} reason={reason} "
                    f"request={i + 1} idle={counts} peak={max(peaks, default=0)}",
                    flush=True,
                )
                raise
            ms = elapsed(started)
            responses.append(time.monotonic_ns())
            worker, peak_kib = (
                review_process(pid) if finish is None else (pid, high_water(pid))
            )
            children.add(worker)
            assert len(children) == 1
            if probe is None:
                child = worker
                assert resource.prlimit(child, resource.RLIMIT_NOFILE)[0] == limit
                probe = threading.Thread(target=observe)
                probe.start()
            counts.append(descriptors(worker))
            readings.append(ms)
            received = data["snapshot"]["sourceWatermark"]
            if expected is None:
                assert received not in views
                views.append(received)
            else:
                assert expected == received
            validate(data, thread, end)
            frontier = tuple(
                data["snapshot"][name]
                for name in ("generation", "watermark", "journalWatermark")
            )
            frontiers.add(frontier)
            if finish is not None:
                assert len(frontiers) == 1
            review = data["review"]
            report = data["report"]
            facts = [
                review["totals"],
                review["activities"],
                review["outcomes"],
                report["timing"],
                report["cost"],
                report["timingByActivity"],
                report["operationsByActivity"],
            ]
            encoded = json.dumps(facts, sort_keys=True, separators=(",", ":")).encode()
            digests.append(hashlib.sha256(encoded).hexdigest())
            print(
                f"leases label={label} request={i + 1} limit={limit} idle={counts[-1]} "
                f"peakKiB={peak_kib} wallMs={ms} frontier={frontier}",
                flush=True,
            )
        assert len(views) == 4 and len(digests) == 8
        print(
            f"leases result={label} idle={counts} peak={max(peaks)} "
            f"limit={limit} maxMs={max(readings)}",
            flush=True,
        )
        return (frontiers, digests), counts, max(readings)
    finally:
        done.set()
        if probe:
            probe.join()


def local_reads(rpc, pid):
    results = []
    for iteration in range(3):
        snapshot = None
        finish = time.time_ns() // 1_000_000
        for rank, thread in enumerate(chats, 1):
            start = time.monotonic_ns()
            try:
                data = rpc.call(
                    "localUsage/summary",
                    dict(
                        fromAtMs=0,
                        toAtMs=finish,
                        threadId=thread,
                        includeReview=True,
                        expectedSnapshot=snapshot,
                    ),
                )
            except RpcError as error:
                reason = (error.data or {}).get("reason", "unreported")
                print(
                    f"local failure round={iteration} rank={rank} code={error.code} reason={reason} wallMs={elapsed(start)}",
                    flush=True,
                )
                raise
            ms = elapsed(start)
            current_view = data["snapshot"]["sourceWatermark"]
            assert snapshot is None or snapshot == current_view
            snapshot = current_view
            ops, groups, rows = validate(data, thread, finish)
            child, peak = review_process(pid)
            descriptors = len(os.listdir(f"/proc/{child}/fd"))
            limit = resource.prlimit(child, resource.RLIMIT_NOFILE)[0]
            usage = next(
                s
                for s in Path(f"/proc/{child}/status").read_text().splitlines()
                if s.startswith("VmSize:")
            ).split()[1]
            print(
                f"local fds={descriptors} softLimit={limit} virtualKiB={usage}",
                flush=True,
            )
            results.append(ms)
            print(
                f"local round={iteration} rank={rank} ops={ops} groups={groups} rows={rows} wallMs={ms} peakKiB={peak} counters={counters(child)}",
                flush=True,
            )
    print(
        f"local count={len(results)} maxMs={max(results)} medianMs={statistics.median(results)}",
        flush=True,
    )
    assert len(results) == 18
    return max(results)


def measure():
    results = []
    facts = {}
    peaks = []
    for repeat in range(3):
        prior = resident_map()
        launched = time.monotonic_ns()
        with process("tool") as worker:
            finish = time.time_ns() // 1_000_000
            for index, thread in enumerate(chats):
                before = counters(worker.pid) if index else (0, 0, 0)
                start = time.monotonic_ns() if index else launched
                first, pages = report(worker, thread, finish)
                ms = elapsed(start)
                cpu, disk, faults = [
                    end - base
                    for end, base in zip(counters(worker.pid), before, strict=True)
                ]
                actual = verify(pages, thread)
                if index == 0:
                    resident = resident_map()
                    print(
                        f"tool beforeKiB={len(prior) * 4} afterKiB={len(resident) * 4} newKiB={len(resident - prior) * 4}",
                        flush=True,
                    )
                assert actual == facts.setdefault(index, actual)
                results.append(ms)
                peaks.append(high_water(worker.pid))
                print(
                    f"round={repeat} rank={index + 1} pages={len(pages)} firstMs={first} totalMs={ms} facts={actual} cpuMs={cpu} diskKiB={disk} majorFaults={faults}",
                    flush=True,
                )
    print(
        f"count={len(results)} maxMs={max(results)} medianMs={statistics.median(results)} peakKiB={max(peaks)}",
        flush=True,
    )
    assert len(results) == 18
    return max(results)


def publish():
    # Mirror global_review_store::run. Immediately after the index reports
    # no further work, the daemon publishes from an independent bounded child.
    # This is its actual aggregate, with no tool requests or shared cursors.
    target = root / "global-review.json"
    prior = target.read_bytes()
    initial = json.loads(prior)["snapshot"]
    assert initial["sourceWatermark"] <= manifest["watermark"]
    print("previous publication", initial["sourceWatermark"], flush=True)
    for attempt in range(1, 4):
        started = time.monotonic_ns()
        try:
            with process("global") as worker:
                assert request(worker, path(root)) is None
                peak = high_water(worker.pid)
            ms = elapsed(started)
            break
        except ExpiredWorker:
            print(
                f"global deadline attempt={attempt} wallMs={elapsed(started)}",
                flush=True,
            )
            assert target.read_bytes() == prior
            if attempt == 3:
                raise
            # Use the daemon's coalescing interval and the same independent
            # one-minute deadline on every pass, including after a failure.
            time.sleep(60)
            with process("index") as worker:
                assert request(worker, path(root)) is False
    stored = json.loads(target.read_bytes())
    assert not list(root.glob("global-review-work-*"))
    snapshot = stored["snapshot"]
    assert snapshot["sourceWatermark"] == manifest["watermark"]
    assert snapshot["includedJournalWatermark"] == manifest["watermark"]
    report = stored["report"]
    assert (
        report["counts"]["operations"] == report["outcomes"]["totals"]["operations"] > 0
    )
    assert report["cost"] == report["outcomes"]["cost"]
    assert report["timing"] == report["outcomes"]["timing"]
    print(
        f"global wallMs={ms} attempt={attempt} peakKiB={peak} rows={len(report['outcomes']['rows'])}",
        flush=True,
    )
    assert ms < 60000 and peak < 7 * 1024**2


def build():
    index = root / "clustered-review.json"
    assert not index.exists()
    previous = -1
    stable = 0
    for i in range(96):
        started = time.monotonic_ns()
        with process("index", earlier_package) as worker:
            more = request(worker, path(root))
            assert type(more) is bool
            peak = high_water(worker.pid)
        ms = elapsed(started)
        data = json.loads(index.read_bytes())[1] if index.exists() else {}
        prefixes = len(data.get("chat_prefixes", {}))
        print(
            f"pass={i + 1} wallMs={ms} more={more} prefixes={prefixes} peakKiB={peak}",
            flush=True,
        )
        assert ms < 60000
        if not more:
            stable = stable + 1 if prefixes == previous else 0
            if prefixes >= 16 or stable >= 2:
                break
        previous = prefixes
    assert not more and prefixes >= 6


def verify_recent(executable, finish, label, reference=None, service=None):
    """Compare a fixed historical interval before upgrade, offline and over the socket."""
    start = finish - 86_400_000
    items = {}
    timings = []
    for role in ("local", "tool"):
        # Reuse a single view across scopes, as in local_reads. Four distinct
        # snapshots are reserved for the separate capacity and lease checks.
        snapshot = None
        served = service is not None and role == "local"
        prior = resident_map(executable)
        child = None
        launch = time.monotonic_ns()
        with nullcontext() if served else process(role, executable) as worker:
            for rank, thread in enumerate(chats, 1):
                before = counters(child) if rank > 1 else (0, 0, 0)
                begin = time.monotonic_ns() if rank > 1 else launch
                if role == "local":
                    params = dict(
                        fromAtMs=start,
                        toAtMs=finish,
                        threadId=thread,
                        includeReview=True,
                        expectedSnapshot=snapshot,
                    )
                    if served:
                        data = service[0].call("localUsage/summary", params)
                    else:
                        response = request(worker, [path(root.parent), params])
                        if "Ok" not in response:
                            raise RpcError("localUsage/summary", response["Err"])
                        data = response["Ok"]
                    ms = elapsed(begin)
                    local_report, review = data["report"], data["review"]
                    received = data["snapshot"]["sourceWatermark"]
                    assert received and (snapshot is None or received == snapshot)
                    snapshot = received
                    frontier = data["snapshot"]["watermark"]
                    if served:
                        # Only app-server initialization may advance the copied
                        # journal. No input from that startup is in this window.
                        assert frontier >= manifest["watermark"]
                        assert data["snapshot"]["pendingEntries"] == 0
                        if rank == 1:
                            print(
                                f"served frontier={frontier} initial={manifest['watermark']}",
                                flush=True,
                            )
                    else:
                        assert frontier == manifest["watermark"]
                    assert local_report["scope"] == {"type": "thread", "id": thread}
                    assert local_report["timeRange"] == {
                        "startMs": start,
                        "endMs": finish,
                    }
                    totals = review["totals"]
                    assert totals["operations"] == sum(
                        x["operations"] for x in review["activities"]
                    )
                    assert valid_cost(
                        totals["cost"], totals["model_requests"], source=True
                    )
                    assert (
                        len(review["outcomes"]["rows"])
                        == review["outcomes"]["totalRows"]
                    )
                    records = data["summary"]["records"]
                    assert 0 <= records <= counts[thread]["records"]
                    facts = [
                        data["summary"],
                        totals,
                        review["activities"],
                        review["outcomes"],
                        local_report["timing"],
                        local_report["cost"],
                        local_report["timingByActivity"],
                        local_report["operationsByActivity"],
                    ]
                    pages = 1
                else:
                    _, results = report(worker, thread, finish, start)
                    ms = elapsed(begin)
                    pages = len(results)
                    facts = verify(results, thread, allow_empty=True)
                    records = items["local", rank][0]
                    assert facts[0] == items["local", rank][2]
                pid = review_process(service[1])[0] if served else worker.pid
                assert child is None or child == pid
                child = pid
                usage = [v - u for u, v in zip(before, counters(pid), strict=True)]
                if rank == 1:
                    loaded = resident_map(executable)
                    print(
                        f"image {label} {role} priorKiB={len(prior) * 4} newKiB={len(loaded - prior) * 4} "
                        f"majorFaults={usage[2]} served={served}",
                        flush=True,
                    )
                digest = hashlib.sha256(
                    json.dumps(facts, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest()
                items[role, rank] = (
                    records,
                    digest,
                    totals["operations"] if role == "local" else facts[0],
                )
                if reference is not None:
                    assert items[role, rank] == reference[role, rank], (
                        role,
                        rank,
                        "24-hour mismatch",
                    )
                timings.append(ms)
                print(
                    f"day {label} {role} rank={rank} records={records} pages={pages} totalMs={ms} "
                    f"cpuMs={usage[0]} diskKiB={usage[1]} peakKiB={high_water(pid)}",
                    flush=True,
                )
    assert len(items) == len(timings) == 12
    return items, timings


def disk_totals():
    files = 0
    size = 0
    for marker in (root / "clustered-review").iterdir():
        if marker.name == ".writer.lock":
            continue
        data = root / "segments" / marker.name
        assert marker.is_file() and not marker.is_symlink()
        assert data.is_file() and not data.is_symlink()
        files += 1
        size += marker.stat().st_size + data.stat().st_size
    assert 0 < size <= 4 << 30
    return files, size


def upgrade(finish):
    """Run the actual .15 indexer against the complete .12 generation."""
    path_index = root / "clustered-review.json"
    old = json.loads(path_index.read_bytes())[1]
    assert old["proof"]["filter"] and old["blocks"] and old["observation_times"]
    old_files, old_bytes = disk_totals()
    old_block_bytes = sum(r["data"]["bytes"] for r in old["blocks"].values())
    previous = -1
    stable = 0
    start_rebuild = time.monotonic_ns()
    for number in range(1, 97):
        started = time.monotonic_ns()
        with process("index") as worker:
            more = request(worker, path(root))
            assert type(more) is bool
            high = high_water(worker.pid)
        ms = elapsed(started)
        new = json.loads(path_index.read_bytes())[1]
        prefixes = len(new.get("chat_prefixes", {}))
        files, size = disk_totals()
        assert ms < 60000 and high < 7 * 1024**2
        print(
            f"upgrade pass={number} wallMs={ms} more={more} prefixes={prefixes} "
            f"files={files} bytes={size} peakKiB={high}",
            flush=True,
        )
        if not more:
            stable = stable + 1 if prefixes == previous else 0
            if prefixes >= 16 or stable >= 2:
                break
        previous = prefixes
    assert not more and prefixes >= 6
    for family in ["operations", "contributions"]:
        assert (
            sum(r["rows"] for r in new[family])
            == sum(r["rows"] for r in old[family])
            > 0
        )
    proof = new["proof"]
    assert sum(r["rows"] for r in new["contributions"]) == proof["rows"]
    parts = [part["filter"] for part in proof["parts"]]
    assert sum(part["rows"] for part in parts) == proof["rows"]
    assert all(
        0 < part["data"]["bytes"] == part["rows"] * 4 <= 128 << 20 for part in parts
    )
    block_bytes = sum(r["data"]["bytes"] for r in new["blocks"].values())
    assert 0 < block_bytes < old_block_bytes and size < old_bytes
    selected = {
        r["file"]
        for r in new["contributions"]
        if r["last"] >= finish - 86_400_000 and r["first"] < finish
    }
    covered = set()
    time_bytes = 0
    for entry in new["observation_times"].values():
        name = entry["file"]
        assert name.endswith(".blocks") and Path(name).name == name
        marker = (root / "clustered-review" / name).read_bytes()
        assert 0 < len(marker) == entry["proof"]["bytes"] <= 8 << 20
        sources = json.loads(marker)
        assert len(sources) == 1 and sources[0] not in covered
        covered.add(sources[0])
        actual = (root / "segments" / name).stat().st_size
        assert 0 < actual == entry["data"]["bytes"] <= 4 << 20
        time_bytes += actual + len(marker)
    assert (
        selected
        and selected <= covered
        and len(covered) <= 128
        and time_bytes <= 128 << 20
    )
    print(
        f"rebuilt totalMs={elapsed(start_rebuild)} oldFiles={old_files} newFiles={files} "
        f"oldBytes={old_bytes} newBytes={size} oldBlocks={old_block_bytes} newBlocks={block_bytes} "
        f"proofRows={proof['rows']} parts={len(parts)} dayFiles={len(selected)}",
        flush=True,
    )


print(
    "packaged review snapshot",
    manifest["watermark"],
    [counts[t]["records"] for t in chats],
    flush=True,
)
build()
finish = time.time_ns() // 1_000_000
reference, old_counts, _ = snapshot_limits(earlier_package, 4096, "before", finish)
day_before, before_ms = verify_recent(earlier_package, finish, "before")
upgrade(finish)
publication_timeout = None
try:
    publish()
except ExpiredWorker as error:
    # A previous complete report remains usable. Check the independent
    # readers against it, then fail this run for the publication timeout.
    publication_timeout = error
finally:
    inherited, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    print(f"initial descriptor limits soft={inherited} hard={hard}", flush=True)
    assert hard == 524288
    # The release owner raises its own inherited soft limit before starting
    # any serving process. The system test runner otherwise starts at 1,024.
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    try:
        lease_results = {}
        # Independently time both private entry points before any service is
        # running. Preserve misses and require an identical frozen generation.
        _, offline = verify_recent(binary, finish, "standalone", day_before)
        print(
            f"standalone matched={len(offline)} maxMs={max(offline)} "
            f"misses={sum(ms >= 1000 for ms in offline)}",
            flush=True,
        )
        for soft_limit in (1024, 4096):
            facts, observed, worst = snapshot_limits(
                binary, soft_limit, f"after-{soft_limit}", finish
            )
            assert facts == reference
            assert max(observed) - min(observed) < 32
            assert max(observed) < 1024
            lease_results[f"leases-{soft_limit}"] = worst
            print(
                f"matched all 8 reports at {soft_limit} old={old_counts} new={observed}",
                flush=True,
            )
        with private_app_server() as (rpc, pid):
            # The first measured client call is on the authenticated socket.
            # The tool starts another fresh child, including all cursor pages.
            _, day_ms = verify_recent(binary, finish, "after", day_before, (rpc, pid))
            print(
                f"day matched={len(day_ms)} beforeMax={max(before_ms)} afterMax={max(day_ms)}",
                flush=True,
            )
            try:
                maximum = measure()
            finally:
                local_maximum = local_reads(rpc, pid)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (inherited, hard))
# These are additional compatibility checks. Use the same frozen inputs,
# unchanged per-request limits and separate workers for every configuration.
# Collect all valid timing samples before enforcing the latency assertions.
latencies = {"tool": maximum, "local": local_maximum, **lease_results}
for soft_limit in (1024, 4096):
    _, observed, worst = snapshot_limits(binary, soft_limit, f"rpc-{soft_limit}")
    assert max(observed) - min(observed) < 32
    assert max(observed) < 1024
    latencies[f"rpc-{soft_limit}"] = worst
print(f"maximum latency in ms {latencies}", flush=True)
if publication_timeout is not None:
    raise publication_timeout
assert max(latencies.values()) < 1000, latencies
assert max(day_ms) < 1000, day_ms
