"""Local-only compilation for a source-bound Linux release and test archive."""

import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile

import local_native_release as driver
from local_native_artifacts import inventory, rust_version


def rust_linker_environment(target, environment):
    if target != "aarch64-unknown-linux-musl":
        return {}
    driver.require(
        not environment.get("RUSTFLAGS")
        and not environment.get("CARGO_ENCODED_RUSTFLAGS"),
        "Use target-specific Rust flags for the ARM64 musl release",
    )
    sysroot = Path(
        subprocess.check_output(
            ["rustc", "--print", "sysroot"], env=environment, text=True
        ).strip()
    )
    metadata = subprocess.check_output(["rustc", "-vV"], env=environment, text=True)
    host = next(
        line.removeprefix("host: ")
        for line in metadata.splitlines()
        if line.startswith("host: ")
    )
    linker = sysroot / "lib/rustlib" / host / "bin/rust-lld"
    driver.require(
        linker.is_file(), "Source Rust toolchain is missing its native LLD linker"
    )
    prefix = "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_"
    flags = shlex.split(environment.get(prefix + "RUSTFLAGS", ""))
    # Zig 0.14's cc driver rejects Rust's Cortex-A53 erratum argument. Rust's
    # bundled LLD accepts it and retains the target's self-contained musl CRT.
    # Zig remains the target C/C++ compiler and dependency producer.
    flags.extend(["-C", "linker-flavor=ld.lld"])
    return {prefix + "LINKER": str(linker), prefix + "RUSTFLAGS": shlex.join(flags)}


def add_arm_cxx_runtime(runner, zig, target):
    from prepare_local_musl import verify_archive_machine

    # Rust's LLD keeps the Rust musl startup objects and does not discover
    # Zig's C++ libraries. Ask the same Zig tool to link a C++ executable and
    # use the target archives from its linker invocation for DuckDB.
    with tempfile.TemporaryDirectory(
        prefix="arm-musl-cxx-", dir=runner.directory.parent
    ) as temporary:
        probe = Path(temporary) / "probe.cpp"
        binary = probe.with_suffix("")
        probe.write_text(
            "#include <string>\n"
            "int main(int argc, char **argv) {\n"
            "    return std::string(argv[0]).size() < static_cast<unsigned>(argc);\n"
            "}\n"
        )
        runner.run(
            "prepare-arm-cxx-runtime",
            [
                zig,
                "build-exe",
                "-target",
                "aarch64-linux-musl",
                "-O",
                "ReleaseFast",
                "-static",
                "-lc++",
                "--verbose-link",
                probe,
                f"-femit-bin={binary}",
            ],
            timeout=900,
        )
        driver.elf_identity(binary, target)

    log = runner.directory / "logs/prepare-arm-cxx-runtime.log"
    # A cold Zig cache also links startup objects (e.g. ld.lld -r ... crt1.o).
    # Only the probe executable identifies the runtime used by the final link.
    commands = []
    for line in log.read_text().splitlines():
        if not line.startswith("ld.lld "):
            continue
        args = shlex.split(line)
        if "-static" in args and any(
            flag == "-o" and output == str(binary)
            for flag, output in zip(args, args[1:])
        ):
            commands.append(args)
    driver.require(len(commands) == 1, "Expected Zig's static ARM64 linker invocation")
    names = {"libc++.a", "libc++abi.a"}
    archives = [archive for archive in map(Path, commands[0]) if archive.name in names]
    driver.require(
        len(archives) == len(names)
        and {path.name for path in archives} == names
        and all(path.is_absolute() for path in archives),
        "Zig did not link both static ARM64 C++ runtime archives",
    )
    for archive in archives:
        verify_archive_machine(archive, target)
    driver.write_json(
        runner.directory / "arm-cxx-runtime.json",
        {path.name: driver.file_info(path) for path in archives},
    )
    libraries = {path.name: path for path in archives}
    key = "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_RUSTFLAGS"
    flags = shlex.split(runner.environment[key])
    flags.extend(
        [
            "-L",
            f"native={libraries['libc++.a'].parent}",
            "-C",
            f"link-arg={libraries['libc++abi.a']}",
        ]
    )
    runner.environment[key] = shlex.join(flags)


def compile_target(args):
    from prepare_local_musl import prepare

    root, output = (args.source_root.resolve(), args.output.resolve())
    source = driver.source_identity(root, args.commit)
    driver.require(
        args.target in driver.TARGETS and args.cargo_target_dir.is_absolute(),
        "Use a supported target and absolute persistent Cargo cache",
    )
    host = driver.native_host("x86_64-unknown-linux-musl")
    import resource

    soft_limit, hard_limit = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft_limit != resource.RLIM_INFINITY and soft_limit < 16384:
        driver.require(
            hard_limit == resource.RLIM_INFINITY or hard_limit >= 16384,
            "Musl linking requires an open-file hard limit of at least 16384",
        )
        resource.setrlimit(resource.RLIMIT_NOFILE, (16384, hard_limit))
    driver.require(
        not output.exists(),
        "Preserve previous compile output; select an unused directory",
    )
    output.mkdir(parents=True)
    environment = {
        **os.environ,
        "RUSTUP_TOOLCHAIN": rust_version(root),
        "CARGO_TARGET_DIR": str(args.cargo_target_dir),
        "INSTA_UPDATE": "no",
        "CODEX_REPO_ROOT": str(root),
    }
    driver.require(
        subprocess.check_output(
            ["rustc", "--version"], env=environment, text=True
        ).split()[1]
        == environment["RUSTUP_TOOLCHAIN"],
        "Source Rust toolchain is unavailable",
    )
    driver.require(
        subprocess.check_output(
            ["cargo", "--version"], env=environment, text=True
        ).split()[1]
        == environment["RUSTUP_TOOLCHAIN"],
        "Cargo version differs from the source Rust toolchain",
    )
    linker_flags = args.target.upper().replace("-", "_") + "_LDFLAGS"
    environment[linker_flags] = (
        environment.get(linker_flags, "") + " -Wno-unused-command-line-argument"
    ).strip()
    environment.update(
        prepare(root, args.target, args.musl_cache.resolve(), args.zig.resolve())
    )
    environment.update(rust_linker_environment(args.target, environment))
    environment.update(
        driver.stage_v8(
            root, args.v8_handoff.resolve(), output, args.target, args.commit
        )
    )
    environment.pop("V8_FROM_SOURCE", None)
    runner = driver.Commands(root / "codex-rs", output, environment)
    runner.run(
        "build-bwrap",
        [
            "cargo",
            "build",
            "--locked",
            "--release",
            "--target",
            args.target,
            "--bin",
            "bwrap",
        ],
    )
    release = args.cargo_target_dir / args.target / "release"
    # The upstream helper requires CODEX_REPO_ROOT at import time. Execute it
    # with the product checkout's package metadata and an isolated environment.
    runner.run(
        "strip-bwrap",
        [
            sys.executable,
            "-c",
            "import os,sys; from pathlib import Path; "
            "sys.path.insert(0, os.path.join(os.environ['CODEX_REPO_ROOT'], 'scripts')); "
            "from codex_package.symbols import strip_binary; "
            "from codex_package.targets import TARGET_SPECS; "
            "strip_binary(Path(sys.argv[1]), TARGET_SPECS[sys.argv[2]], tool=sys.argv[3] or None)",
            str(release / "bwrap"),
            args.target,
            args.strip_tool or "",
        ],
    )
    bwrap = driver.file_info(release / "bwrap")
    environment["CODEX_BWRAP_SHA256"] = bwrap["sha256"]
    if args.target == "aarch64-unknown-linux-musl":
        add_arm_cxx_runtime(runner, args.zig.resolve(), args.target)
    binaries = list(driver.BINARIES)
    if args.target == "x86_64-unknown-linux-musl":
        # The local archive checks also exercise the standalone server variant.
        binaries.append("codex-app-server")
    runner.run(
        "build-release",
        [
            "cargo",
            "build",
            "--locked",
            "--release",
            "--target",
            args.target,
            *(value for binary in binaries for value in ("--bin", binary)),
        ],
    )
    runner.run(
        "archive-tests",
        [
            "cargo",
            "nextest",
            "archive",
            "--locked",
            "--target",
            args.target,
            *(
                value
                for package in ["codex-v8-poc", *driver.REGRESSIONS]
                for value in ("-p", package)
            ),
            "--archive-file",
            str(output / f"tests-{args.target}.tar.zst"),
        ],
    )
    with tempfile.TemporaryDirectory(
        prefix="local-native-package-", dir=output.parent
    ) as temporary:
        package = Path(temporary) / "package"
        command = [
            "just",
            "assemble-codex-package",
            "--target",
            args.target,
            "--package-version",
            source["version"],
            "--cargo-profile",
            "release",
            "--strip",
            "all",
            "--package-dir",
            str(package),
            "--entrypoint-bin",
            str(release / "codex"),
            "--code-mode-host-bin",
            str(release / "codex-code-mode-host"),
            "--exec-server-bin",
            str(release / "codex-exec-server"),
            "--bwrap-bin",
            str(release / "bwrap"),
            "--archive-output",
            str(output / f"codex-package-{args.target}.tar.gz"),
        ]
        if args.strip_tool:
            command.extend(["--strip-tool", args.strip_tool])
        runner.run("assemble-package", command)
        driver.require(
            driver.file_info(package / "codex-resources/bwrap") == bwrap,
            "Package changed the final bwrap integrity hash",
        )
        for relative in [
            *(f"bin/{name}" for name in driver.BINARIES),
            "codex-resources/bwrap",
        ]:
            driver.elf_identity(package / relative, args.target)
        driver.elf_identity(
            package / "codex-path/rg",
            args.target,
            policy=driver.ElfPolicy.SOURCE_PINNED_UTILITY,
        )
    config = (root / "codex-rs/.config/nextest.toml").read_text()
    recipe = (root / ".github/scripts/downstream-unix-native.sh").read_text()
    overrides = re.findall(
        "cat >> \\\"\\$nextest_config\\\" <<'EOF'\\n(.*?)^EOF$",
        recipe,
        re.MULTILINE | re.DOTALL,
    )
    driver.require(
        len(overrides) == 1, "Source native timeout overrides are missing or ambiguous"
    )
    (output / "nextest-config.toml").write_text(config + overrides[0])
    driver.require(
        driver.source_identity(root, args.commit) == source,
        "Source changed during compilation",
    )
    manifest = {
        "schema": 1,
        "kind": "codex-prebuilt-target",
        **source,
        "target": args.target,
        "rust_version": environment["RUSTUP_TOOLCHAIN"],
        "nextest_version": driver.nextest_version(environment),
        "status": "compiled",
        "runtime_executed": False,
        "producer": {**driver.helper_identity(), "build_host": host},
        "bwrap": bwrap,
        "checks": runner.checks,
        "files": inventory(output),
    }
    driver.write_json(output / "build-manifest.json", manifest)
    return driver.file_info(output / "build-manifest.json")
