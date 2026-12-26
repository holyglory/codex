#!/usr/bin/env bash
# Invoke only through the existing governed check; no host mount is changed.
set -euo pipefail

# Sandbox integration tests create a new mount namespace for each command.
# Binding / recursively imports every unrelated container layer on the host.
# Keep the regular build and packaging environment unchanged.
cxm_test_root_mode=default
if [[ "${1:-}" == --workspace-mounts ]]; then
  shift
  cxm_test_root_mode=workspace
fi

cxm_test_tmp_mode=bulk
if [[ "${1:-}" == --private-tmp-root ]]; then
  cxm_test_tmp_mode=private
  shift
fi
if (( $# < 2 )); then
  echo 'Usage: run_isolated_workspace_tests.sh [--workspace-mounts] [--private-tmp-root] EXISTING_BULK_SCRATCH COMMAND [ARGS...]' >&2
  exit 2
fi
cxm_test_scratch=$(realpath -e -- "$1")
shift
test -d "$cxm_test_scratch"
test "$cxm_test_scratch" != /

# A previous invocation may have left repository markers in shared scratch.
# Give this invocation an empty /tmp so ancestry discovery sees only its fixtures.
cxm_test_invocation=$(mktemp -d -- "$cxm_test_scratch/invocation.XXXXXXXX")
cxm_test_cleanup() {
  local cxm_test_exit=$?
  if (( cxm_test_exit == 0 )); then
    # Immutable tool caches may contain owner-owned read-only directories.
    # Only prepare this private invocation for unlinking; never follow links.
    find -P "$cxm_test_invocation" -type d -uid "$(id -u)" -exec chmod u+w -- {} +
    rm -rf -- "$cxm_test_invocation"
  else
    printf 'Retained failed test scratch: %s\n' "$cxm_test_invocation" >&2
  fi
}
trap cxm_test_cleanup EXIT

# Match dirs::home_dir: a nonempty HOME wins over the Unix account home.
# Hide only ambient user skill roots, preserving Cargo/toolchain/runtime data.
cxm_test_host_home=$(python3 -c 'import os, pwd; print(os.environ.get("HOME") or pwd.getpwuid(os.getuid()).pw_dir)')
case "$cxm_test_host_home" in
  /*) ;;
  *) echo 'Test user home must be absolute' >&2; exit 2 ;;
esac
cxm_test_agents_root="${cxm_test_host_home%/}/.agents"

cxm_test_roots=(--bind / /)
cxm_test_tmp=$cxm_test_invocation
if [[ "$cxm_test_root_mode" == workspace ]]; then
  # The host uid of / matters to pre-sandbox executable checks. Overlay a
  # trusted, empty system directory over a skeleton of mount points so /
  # stays system-owned without importing any container filesystems.
  cxm_test_empty=
  for cxm_test_dir in /usr/share/empty /var/empty /srv /media /usr/games /usr/local/games; do
    if [[ -d "$cxm_test_dir" && ! -L "$cxm_test_dir" && ! -w "$cxm_test_dir" ]] &&
      [[ "$(stat -c %u -- "$cxm_test_dir")" == "$(stat -c %u /)" ]] &&
      [[ -n "$(find "$cxm_test_dir" -maxdepth 0 -empty -print)" ]]; then
      cxm_test_empty=$cxm_test_dir
      break
    fi
  done
  if [[ -z "$cxm_test_empty" ]]; then
    echo 'No empty system directory for isolated workspace mount root' >&2
    exit 2
  fi
  cxm_test_tree=$cxm_test_invocation/root
  cxm_test_tmp=$cxm_test_invocation/tmp
  # Credential projection counts siblings along the entire fixture path.
  # A bind from bulk scratch exposes the same file under /mnt as well.
  # Use an independent filesystem so both credential tests see a single path.
  mkdir -p -- "$cxm_test_tmp" "$cxm_test_tree"/{dev,proc,tmp,var/tmp}
  cxm_test_roots=(--overlay-src "$cxm_test_tree" --overlay-src "$cxm_test_empty" --ro-overlay /
    --tmpfs /var/tmp --setenv CODEX_TEST_REQUIRED_CREDENTIAL_PROJECTION_PARENT /var/tmp)
  for cxm_test_dir in /bin /etc /home /lib /lib32 /lib64 /libx32 /mnt /opt /run /sbin /srv /sys /usr /var/cache /var/lock /var/run /var/lib/dpkg; do
    if [[ -L "$cxm_test_dir" || -d "$cxm_test_dir" ]]; then
      mkdir -p -- "$cxm_test_tree$(dirname -- "$cxm_test_dir")"
      if [[ -L "$cxm_test_dir" ]]; then
        ln -s -- "$(readlink -- "$cxm_test_dir")" "$cxm_test_tree$cxm_test_dir"
      else
        mkdir -- "$cxm_test_tree$cxm_test_dir"
        cxm_test_roots+=(--bind "$cxm_test_dir" "$cxm_test_dir")
      fi
    fi
  done
fi
cxm_test_tmp_mounts=(--bind "$cxm_test_tmp" /tmp --setenv TMPDIR /tmp)
if [[ "$cxm_test_tmp_mode" == private ]]; then
  # Keep /tmp genuinely private while retaining bulk TMPDIR data on failure.
  cxm_test_tmp_mounts=(--tmpfs /tmp --bind "$cxm_test_tmp" /tmp/codextests --setenv TMPDIR /tmp/codextests)
fi

# Preserve the governed PATH, toolchain, library inputs, cache paths, V8 pair,
# network access and product sandbox flags. Tests can still set their own env.
/usr/bin/bwrap \
  --unshare-user \
  "${cxm_test_roots[@]}" \
  "${cxm_test_tmp_mounts[@]}" \
  --tmpfs /etc/codex \
  --remount-ro /etc/codex \
  --tmpfs "$cxm_test_agents_root" \
  --remount-ro "$cxm_test_agents_root" \
  --dev-bind /dev /dev \
  --proc /proc \
  --unsetenv OPENAI_API_KEY \
  --unsetenv CODEX_API_KEY \
  --unsetenv CODEX_ACCESS_TOKEN \
  --unsetenv CODEX_CA_CERTIFICATE \
  --unsetenv SSL_CERT_FILE \
  --unsetenv NO_COLOR \
  --unsetenv INSTA_FORCE_PASS \
  -- "$@"
