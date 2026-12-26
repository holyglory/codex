#!/usr/bin/env bash
# Check both canonical local package variants without changing the daemon payload.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
work=$(realpath -e "${CODEX_NATIVE_RELEASE_DIR:?}")
target=${TARGET:?}
[[ $target == x86_64-unknown-linux-musl ]]
release=${CARGO_TARGET_DIR:?}/$target/release
package=$work/verified/package
out=$work/local-archives
mkdir "$out"
# Release binaries cannot create helpers if CODEX_HOME lives below TMPDIR.
scratch=$(mktemp -d "${CODEX_PACKAGED_TEST_HOME_PARENT:?}/archive-smoke.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
export CODEX_HOME=$scratch/home
mkdir -m 700 "$CODEX_HOME"

# Extract symbols from unmodified build outputs. Only the package copies are stripped.
symbols=codex-symbols-$target
mkdir "$scratch/$symbols"
for binary in codex codex-app-server codex-code-mode-host codex-exec-server; do
  objcopy --only-keep-debug "$release/$binary" "$scratch/$symbols/$binary.debug"
done
tar -C "$scratch" -cf - "$symbols" | gzip -1 > "$out/$symbols.tar.gz"

# Use the exact CLI archive that the local owner will install, and reuse its
# verified bwrap and ripgrep for the standalone server package.
cp "$work/compiled/codex-package-$target.tar.gz" "$out/codex-$target.tar.gz"
just assemble-codex-package --target "$target" --variant codex-app-server \
  --package-dir "$scratch/server" --cargo-profile release \
  --strip all --strip-tool "${CODEX_NATIVE_STRIP:?}" \
  --entrypoint-bin "$release/codex-app-server" \
  --code-mode-host-bin "$release/codex-code-mode-host" \
  --exec-server-bin "$release/codex-exec-server" \
  --bwrap-bin "$package/codex-resources/bwrap" --rg-bin "$package/codex-path/rg" \
  --archive-output "$out/codex-app-server-$target.tar.gz"
cmp "$package/codex-resources/bwrap" "$scratch/server/codex-resources/bwrap"
for variant in codex codex-app-server; do
  gzip -dc "$out/$variant-$target.tar.gz" | zstd -q -T2 -o "$out/$variant-$target.tar.zst"
done
(cd "$out" && sha256sum -- *.tar.gz *.tar.zst > SHA256SUMS)

export PYTHONPATH=$root/sdk/python/src:$root/sdk/python/tests
export UV_PROJECT_ENVIRONMENT=$scratch/venv
cd "$root/scripts/codex_package/smoke_tests"
for compression in gzip zstd; do
  suffix=gz
  if [[ $compression == zstd ]]; then suffix=zst; fi
  uv run --frozen pytest -v -p no:cacheprovider --compression "$compression" \
    --package-target "$target" --cli-archive "$out/codex-$target.tar.$suffix" \
    --app-server-archive "$out/codex-app-server-$target.tar.$suffix" \
    --symbols-archive "$out/$symbols.tar.gz" --basetemp "$scratch/$compression" \
    --junitxml "$out/$compression.xml" test_codex_package.py
done
(cd "$out" && sha256sum --check SHA256SUMS)
