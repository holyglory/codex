#!/usr/bin/env bash
# Explicit Linux acceptance on a private journal copy and copy-on-write segments.
# The serving daemon continues appending. Only immutable source files are pinned.
set -euo pipefail
umask 077
source_root="$HOME/.codex/usage-v2"
test -f "$source_root/.segment-readers.lock"
scratch=$(mktemp -d -- "$1/projection-replay.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
root="$scratch/usage-v2"
mkdir "$root" "$root/segments" "$scratch/work" "$scratch/upper"
exec 9<"$source_root/.segment-readers.lock"
flock -s 9
(
  exec 8<"$source_root/.readers.lock"
  flock -s 8
  cp "$source_root/manifest.json" "$root"
  python3 - "$source_root" "$root" "$scratch/upper" <<'PY'
import fcntl, json, pathlib, re, shutil, sys
source, dest, upper = map(pathlib.Path, sys.argv[1:])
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
shutil.copyfile(source / "segments" / slot, upper / slot)
for directory, header in [("manifest-pages", manifest), ("review-pages", json.loads((upper / slot).read_bytes()))]:
    for group in header.get("metadataPages", []):
        (dest / directory).mkdir(exist_ok=True)
        for page in group:
            if not re.fullmatch("[0-9a-f]{64}", page):
                raise SystemExit("Invalid page digest")
            shutil.copyfile(source / directory / page, dest / directory / page)
PY
)
cp "$source_root/events.jsonl" "$root"
for data in work-bindings.jsonl work-binding-store; do
  if [[ -e "$source_root/$data" ]]; then cp -R "$source_root/$data" "$root/"; fi
done
touch "$root/.private-replay"
bwrap --unshare-user --bind / / --ro-bind "$source_root" "$source_root" \
  --overlay-src "$source_root/segments" --overlay "$scratch/upper" "$scratch/work" "$root/segments" \
  --dev-bind /dev /dev --proc /proc --setenv CODEX_USAGE_REPLAY_ROOT "$root" \
  -- just test --locked -p codex-usage --run-ignored ignored-only --no-tests=fail --retries 0 \
  --success-output immediate -E 'test(private_replay_keeps_reports_advancing)'
