#!/usr/bin/env bash
# Explicit Linux acceptance on private copies of the journal and publisher inputs.
# The serving daemon continues appending. Only immutable source files are pinned.
set -euo pipefail
umask 077
source_root="$HOME/.codex/usage-v2"
mode=${2:-projection}
# Cargo can otherwise reuse a newer binary from an older checkout sharing
# the same target directory. The private tests also check this at runtime.
usage_tree=$(git rev-parse --verify HEAD:codex-rs/usage)
export CODEX_USAGE_REPLAY_TREE="$usage_tree"
printf 'Usage replay source tree %s\n' "$usage_tree"
options=(--success-output immediate)
suite=projection_storage::tests
case "$mode" in
  chats)
    suite=review_worker::child::tests
    check=private_replay_large_chat_reviews
    options=(--release --lib --no-capture)
    ;;
  projection) check=private_replay_keeps_reports_advancing ;;
  raw)
    check=private_replay_bounds_raw_pages
    # Stream each page measurement even if a later scan times out.
    options=(--release --lib --no-capture)
    ;;
  global)
    check=private_replay_rebuilds_global_review
    ;;
  *) exit 2 ;;
esac
test -f "$source_root/.segment-readers.lock"
scratch=$(mktemp -d -- "$1/projection-replay.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
export TMPDIR="$scratch"
root="$scratch/usage-v2"
mkdir "$root" "$root/segments"
exec 9<"$source_root/.segment-readers.lock"
flock -s 9
(
  exec 8<"$source_root/.readers.lock"
  flock -s 8
  python3 - "$source_root" "$root" "$mode" <<'PY'
import fcntl, json, os, pathlib, re, shutil, sys
source, dest = map(pathlib.Path, sys.argv[1:3])
global_review = sys.argv[3] in ("global", "chats")
raw = sys.argv[3] == "raw"
# Retain the previous complete report in the private recovery fixture. Opening
# before the manifest pins the published inode even during a replacement.
if sys.argv[3] == "chats" and os.environ.get("PACKAGED_WORKER_CHECK") == "1":
    shutil.copyfile(source / "global-review.json", dest / "global-review.json")
    # The installed verifier checks the published token headline before its
    # first scoped request. Pin just that single immutable file, never the writer.
    with (source / ".headline-readers.lock").open("rb") as admission:
        fcntl.flock(admission, fcntl.LOCK_SH)
        shutil.copyfile(source / "headline.json", dest / "headline.json")
        name = json.loads((dest / "headline.json").read_bytes())["data_file"]
        if not re.fullmatch(r"headline-[\w-]+\.parquet", name):
            raise SystemExit("Unexpected headline path")
        data = source / "headline-segments" / name
        if data.is_symlink() or data.stat().st_size > 64 << 20:
            raise SystemExit("Unexpected headline file")
        (dest / "headline-segments").mkdir()
        shutil.copyfile(data, dest / "headline-segments" / name)
# Read before the manifest so the chosen compaction runs cannot refer to
# newer sources than the pinned generation. The segment reader protects them.
if global_review:
    index = source / "review-compaction.json"
    compacted = json.loads(index.read_bytes())
guard = source / ".manifest-pages.lock"
pages = None
if guard.exists():
    pages = guard.open("rb")
    fcntl.flock(pages, fcntl.LOCK_SH)
shutil.copyfile(source / "manifest.json", dest / "manifest.json")
manifest = json.loads((dest / "manifest.json").read_bytes())
slot = manifest["reviewProjectionFile"]
if not re.fullmatch(r"review-projection-slot-\d{2}\.json", slot):
    raise SystemExit("Expected a published projection slot")
pin = source / ("." + slot.removesuffix(".json") + ".pin")
if pin.exists():
    lock = pin.open("rb")
    fcntl.flock(lock, fcntl.LOCK_SH)
    if (source / "manifest.json").read_bytes() != (dest / "manifest.json").read_bytes():
        raise SystemExit("Source advanced during snapshot admission")
def copy(name):
    if not name or pathlib.Path(name).name != name or name in (".", ".."):
        raise SystemExit("Invalid segment name")
    src = source / "segments" / name
    if src.is_symlink():
        raise SystemExit("Unexpected link")
    target = dest / "segments" / name
    # Compacted runs validate the modification time as well as file size.
    shutil.copy2(src, target)
    return target

review = json.loads(copy(slot).read_bytes())
for directory, header in [("manifest-pages", manifest), ("review-pages", review)]:
    for group in header.get("metadataPages", []):
        (dest / directory).mkdir(exist_ok=True)
        for page in group:
            if not re.fullmatch("[0-9a-f]{64}", page):
                raise SystemExit("Invalid page digest")
            shutil.copyfile(source / directory / page, dest / directory / page)
if pages:
    pages.close()
# The publisher probes immutable address runs and the indexed operation
# partitions. Never copy or follow a million unrelated raw history files.
for name in [manifest["idIndexFile"]] + ([] if raw else [review["operationIdIndexFile"]]):
    data = json.loads(copy(name).read_bytes())
    for item in data["runs"]:
        run = item.get("run", item)
        for key in ("dataFile", "fenceFile", "bloomFile"):
            if run.get(key):
                copy(run[key])
for header, keys in [(manifest, ("lineageFile", "membershipFile")),
                     (review, ("countsFile", "membershipIndexFile"))]:
    for key in keys:
        if header.get(key):
            copy(header[key])
for name in manifest.get("correctionFiles", []) + review.get("classificationFiles", []):
    copy(name)
partitions = review["partitions"]
for page in review.get("metadataPages", [[], []])[1]:
    partitions.extend(json.loads((dest / "review-pages" / page).read_bytes()))
for item in ([] if raw else partitions):
    for key in ("file", "operationIndexFile", "membershipFile"):
        copy(item[key])
if global_review:
    # The replay needs only the complete logical set of contribution inputs.
    # Copy each validated compacted pair once and keep any recent fragments.
    covered = set()
    for run in compacted["runs"]:
        for key in ("data", "membership"):
            path = copy(run[key + "_file"])
            st = path.stat()
            if (st.st_size, st.st_mtime_ns) != (run[key + "_bytes"], run[key + "_modified_ns"]):
                raise SystemExit("Compaction input identity changed")
        covered.update(run["sources"])
    (dest / index.name).write_text(json.dumps(compacted))
    for name in (manifest["tokenRollupFiles"] + review["operationRollupFiles"]
                 + review["contributionRollupFiles"]):
        copy(name)
    fragments = review["contributionFragments"]
    for page in review.get("metadataPages", [[]])[0]:
        fragments.extend(json.loads((dest / "review-pages" / page).read_bytes()))
    for item in fragments:
        if item["file"] not in covered:
            copy(item["file"])
            copy(item["membershipFile"])
    print("Copied global review inputs", manifest["watermark"], len(partitions),
          len(compacted["runs"]), len(fragments), flush=True)
if raw:
    for name in manifest["tokenRollupFiles"]:
        copy(name)
if sys.argv[3] == "chats":
    # A fully compacted journal, with the exact published frontier and no tail.
    base = json.dumps({"journalBase": [manifest["watermark"], manifest["journalByteOffset"]]},
                      separators=(",", ":")).encode()
    assert len(base) < 96
    (dest / "events.jsonl").write_bytes(base.ljust(95, b" ") + b"\n")
elif global_review or raw:
    # Pin a complete, published prefix so the manifest is an independent
    # oracle for the totals. Later journal entries are tested separately.
    with (source / "events.jsonl").open("rb") as events:
        header = events.read(96)
        end = manifest["journalByteOffset"]
        if header.startswith(b'{"journalBase":['):
            end += len(header) - json.loads(header)["journalBase"][1]
        if not 0 < end <= events.seek(0, 2):
            raise SystemExit("Journal prefix unavailable")
        events.seek(0)
        with (dest / "events.jsonl").open("wb") as target:
            while end:
                block = events.read(min(end, 1 << 20))
                if not block:
                    raise SystemExit("Journal truncated during copy")
                target.write(block)
                end -= len(block)
PY
  # Retain binding history until the copy covers the captured journal.
  if [[ "$mode" == projection ]]; then cp "$source_root/events.jsonl" "$root"; fi
  for data in work-bindings.jsonl work-binding-store; do
    if [[ "$mode" == chats && "$data" == work-binding-store && -f "$source_root/$data/active.json" ]]; then
      # This mode seals the journal exactly at the published frontier. Its
      # operation rows already carry the work assignments. Preserve the active
      # page and all transition history, without thousands of secondary files
      # used only to look up new operations in a non-empty journal overlay.
      mkdir "$root/$data"
      cp -R "$source_root/$data/active.json" "$source_root/$data/pages" "$root/$data/"
    elif [[ -e "$source_root/$data" ]]; then
      cp -R "$source_root/$data" "$root/"
    fi
  done
)

# Copy the raw inputs only after releasing the mutable descriptor and journal.
# The shared segment pin keeps immutable inputs alive until the copy is complete.
if [[ "$mode" == raw ]]; then
  python3 - "$source_root" "$root" <<'PYRAW'
import json, pathlib, shutil, sys
source, dest = map(pathlib.Path, sys.argv[1:3])
manifest = json.loads((dest / "manifest.json").read_bytes())
files = manifest["segmentFiles"]
for page in manifest.get("metadataPages", [[]])[0]:
    files.extend(json.loads((dest / "manifest-pages" / page).read_bytes()))
total = 0
for name in files:
    if not name or pathlib.Path(name).name != name or name in (".", ".."):
        raise SystemExit("Invalid raw segment name")
    src = source / "segments" / name
    if src.is_symlink():
        raise SystemExit("Unexpected link")
    total += shutil.copyfile(src, dest / "segments" / name).stat().st_size
print("Copied raw snapshot", manifest["watermark"], len(files), total, flush=True)
PYRAW
fi
flock -u 9
touch "$root/.private-replay"
if [[ "$mode" == chats && "${PACKAGED_WORKER_CHECK:-}" == 1 ]]; then
  python3 -B scripts/verify_review_worker_17715.py "$root"
  exit
fi
if [[ "$mode" != chats ]]; then export CODEX_USAGE_SCALE_PROFILE_RECOVERY=1; fi
if [[ "$mode" == global || "$mode" == chats ]]; then export CODEX_USAGE_PROFILE_REPORT=1; fi
CODEX_USAGE_REPLAY_ROOT="$root" just test --locked "${options[@]}" -p codex-usage --run-ignored ignored-only --no-tests=fail --retries 0 \
  -E "test(=${suite}::$check)"
if [[ ! -f "$root/.verified-replay-tree" || $(<"$root/.verified-replay-tree") != "$usage_tree" ]]; then
  echo "Usage replay did not verify the requested source tree" >&2
  exit 1
fi
