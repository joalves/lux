"""Build the artifacts the suite drives.

Every `cmd/<name>` that exists is built into `bin/`, statically: the binaries
run inside Fedora hosts, and the shim runs inside arbitrary images. A binary
whose package does not exist yet is reported, not fatal — suites that need it
skip.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
BIN_DIR = REPO_ROOT / "bin"
TESTS_DIR = REPO_ROOT / "tests"

BINARIES = ["luxd", "lux-runner", "lux-shim", "lux", "lux-fake"]

FAKE_IMAGE = "localhost/lux-fake:test"


def build_binaries() -> dict[str, Path | None]:
    """Build each binary that has a package. Returns name → path or None."""
    BIN_DIR.mkdir(exist_ok=True)
    built: dict[str, Path | None] = {}
    if not (REPO_ROOT / "go.mod").exists():
        for name in BINARIES:
            print(f"  {name:12} missing (no go.mod yet)")
            built[name] = None
        return built

    for name in BINARIES:
        pkg = REPO_ROOT / "cmd" / name
        if not pkg.is_dir():
            print(f"  {name:12} missing (no cmd/{name})")
            built[name] = None
            continue
        out = BIN_DIR / name
        result = subprocess.run(
            ["go", "build", "-trimpath", "-o", str(out), f"./cmd/{name}"],
            cwd=REPO_ROOT,
            env={**os.environ, "CGO_ENABLED": "0", "GOOS": "linux"},
        )
        if result.returncode != 0:
            print(f"go build failed for {name}", file=sys.stderr)
            sys.exit(1)
        print(f"  {name:12} built")
        built[name] = out
    return built


def _build_image(tag: str, files: dict[str, Path], containerfile: Path, args: dict[str, str] | None = None) -> None:
    """docker build from a context holding only the given files (not the
    repository: a context that large makes every build slow)."""
    with tempfile.TemporaryDirectory() as ctx:
        for name, src in files.items():
            dst = Path(ctx) / name
            if src.is_dir():
                shutil.copytree(src, dst, copy_function=_link_or_copy)
            else:
                _link_or_copy(src, dst)
        shutil.copy(containerfile, Path(ctx) / "Containerfile")
        cmd = ["docker", "build", "-q", "-t", tag, "-f", "Containerfile"]
        for k, v in (args or {}).items():
            cmd += ["--build-arg", f"{k}={v}"]
        if subprocess.run([*cmd, "."], cwd=ctx, stdout=subprocess.DEVNULL).returncode != 0:
            print(f"{tag} build failed", file=sys.stderr)
            sys.exit(1)
    print(f"  {tag} built")


def _link_or_copy(src, dst) -> None:
    try:
        os.link(src, dst)  # hard link: agent binaries are ~200MB
    except OSError:
        shutil.copy(src, dst)


def build_fake_image(fake_binary: Path | None) -> str | None:
    if fake_binary is None:
        return None
    _build_image(FAKE_IMAGE, {"lux-fake": fake_binary}, TESTS_DIR / "images" / "fake" / "Containerfile")
    return FAKE_IMAGE


NESTED_IMAGE = "localhost/lux-nested:test"
DOCKER_IMAGE = "localhost/lux-docker:test"


def ensure_local(*refs: str) -> None:
    """Pulls each image the local Docker does not have yet: the harness saves
    and preloads them, and a fresh machine (CI) starts with none."""
    for ref in refs:
        if subprocess.run(["docker", "image", "inspect", ref], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL).returncode != 0:
            subprocess.run(["docker", "pull", "-q", ref], check=True, stdout=subprocess.DEVNULL)


def build_nested_images(podman: bool, docker: bool) -> tuple[str | None, str | None]:
    """Workload images with Podman and with Docker in them, each only if
    asked, and an alpine archive to run inside (see tests/images/nested and
    tests/images/docker)."""
    from env import ALPINE_IMAGE
    if not (podman or docker):
        return None, None
    ensure_local(ALPINE_IMAGE)
    with tempfile.TemporaryDirectory() as d:
        tar = Path(d) / "alpine.tar"
        subprocess.run(["docker", "save", "-o", str(tar), ALPINE_IMAGE], check=True)
        if podman:
            _build_image(NESTED_IMAGE, {"alpine.tar": tar}, TESTS_DIR / "images" / "nested" / "Containerfile")
        if docker:
            _build_image(DOCKER_IMAGE, {"alpine.tar": tar}, TESTS_DIR / "images" / "docker" / "Containerfile")
    return (NESTED_IMAGE if podman else None), (DOCKER_IMAGE if docker else None)


# Real applications that size themselves from their cgroup (test_run_size),
# copied from these pinned images into one image on top of NESTED_IMAGE
# (tests/images/sizing), so nested Runs and their inner containers run them
# too. Preloaded into the hosts only when that suite runs.
CLICKHOUSE_IMAGE = "docker.io/clickhouse/clickhouse-server:26.8.28.14-alpine"
JVM21_IMAGE = "docker.io/library/eclipse-temurin:21.0.12.1_1-jre-alpine-3.24"
JVM17_IMAGE = "docker.io/library/eclipse-temurin:17.0.20.1_1-jre-alpine-3.24"
SIZING_IMAGE = "localhost/lux-sizing:test"


def size_images(selected: bool) -> dict[str, str | None]:
    if not selected:
        return {"sizing": None}
    ensure_local(CLICKHOUSE_IMAGE, JVM21_IMAGE, JVM17_IMAGE)
    _build_image(SIZING_IMAGE, {}, TESTS_DIR / "images" / "sizing" / "Containerfile",
                 {"BASE": NESTED_IMAGE, "CLICKHOUSE": CLICKHOUSE_IMAGE, "JVM21": JVM21_IMAGE, "JVM17": JVM17_IMAGE})
    return {"sizing": SIZING_IMAGE}


# The opt-in real-agent suites: the credentials each needs, and where its
# self-contained executable is. opencode is OpenCode 1.x (npm opencode-ai)
# and opencode2 OpenCode 2.x (npm @opencode/cli), each found on PATH by
# version or given by path (LUX_TEST_OPENCODE_BIN, LUX_TEST_OPENCODE2_BIN);
# both use the same LUX_TEST_OPENCODE_* credentials.
OPENCODE_CREDENTIALS = ["LUX_TEST_OPENCODE_AUTH", "LUX_TEST_OPENCODE_CONFIG", "LUX_TEST_OPENCODE_MODEL"]
AGENTS = {
    "claude": (["LUX_TEST_ANTHROPIC_API_KEY"], lambda: shutil.which("claude")),
    "codex": (["LUX_TEST_OPENAI_API_KEY"], lambda: _codex_native()),
    "opencode": (OPENCODE_CREDENTIALS, lambda: _opencode_native(1)),
    "opencode2": (OPENCODE_CREDENTIALS, lambda: _opencode_native(2)),
    # The Antigravity CLI: one self-contained executable (the release
    # tarball holds nothing else), installed as agy, or as the tarball's
    # `antigravity` unpacked onto the PATH. It goes in the image as agy.
    "agy": (["LUX_TEST_AGY_GATEWAY_API_KEY", "LUX_TEST_AGY_GATEWAY_URL", "LUX_TEST_AGY_MODEL"],
            lambda: shutil.which("agy") or shutil.which("antigravity")),
}

# Where the image puts each agent's executable: opencode2 is the same
# `opencode` command, in an image of its own.
AGENT_COMMAND = {"opencode2": "opencode"}


def _opencode_major(path: str) -> int:
    """The major version an opencode executable reports: 1.x prints
    "1.19.6", 2.x "opencode v2.6.4"; 0 if it says neither."""
    try:
        out = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=30,
                             stdin=subprocess.DEVNULL).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return 0
    v = out.removeprefix("opencode ").removeprefix("v")
    major = v.split(".", 1)[0]
    return int(major) if major.isdigit() else 0


def _opencode_native(major: int) -> str | None:
    """A native opencode binary of major version 1 or 2 (2 and later): the
    one LUX_TEST_OPENCODE_BIN / LUX_TEST_OPENCODE2_BIN names, else `opencode`
    or (2.x) `opencode2` on PATH if it is that version. npm's @opencode/cli
    links bin/opencode.exe to the native binary once its postinstall ran;
    the platform package's bin/opencode is the binary itself."""
    var = "LUX_TEST_OPENCODE2_BIN" if major >= 2 else "LUX_TEST_OPENCODE_BIN"
    if path := os.environ.get(var):
        return path
    names = ["opencode2", "opencode"] if major >= 2 else ["opencode"]
    for name in names:
        exe = shutil.which(name)
        if exe and _is_elf(os.path.realpath(exe)):
            got = _opencode_major(exe)
            if (got >= 2) == (major >= 2) and got > 0:
                return exe
    return None


def _codex_native() -> str | None:
    """The codex npm package's launcher is a Node script; the native binary
    it runs, for this machine's architecture, is what goes in the image,
    with the rest of its vendor directory (build_agent_images)."""
    launcher = shutil.which("codex")
    if not launcher:
        return None
    arch = {"x86_64": "x64", "aarch64": "arm64", "arm64": "arm64"}.get(os.uname().machine, os.uname().machine)
    pkg = Path(os.path.realpath(launcher)).parent.parent
    found = sorted(pkg.glob(f"node_modules/@openai/codex-linux-{arch}/vendor/*/bin/codex"))
    return str(found[0]) if found else None


def _is_elf(path: str) -> bool:
    with open(path, "rb") as f:
        return f.read(4) == b"\x7fELF"


def build_agent_images(selected: bool) -> dict[str, str | None]:
    """Images for the real-agent suites: only when those suites are
    selected, and only for agents whose credentials are all set and whose
    CLI is installed here as a native binary (a Node launcher script cannot
    run in the image)."""
    images: dict[str, str | None] = {name: None for name in AGENTS}
    if not selected:
        return images
    for name, (env_vars, find) in AGENTS.items():
        if not all(os.environ.get(v) for v in env_vars):
            continue
        exe = find()
        if not exe or not _is_elf(os.path.realpath(exe)):
            print(f"  {name}: no native {name} binary installed; its real-agent suite will skip")
            continue
        tag = f"localhost/lux-{name}:test"
        exe = Path(os.path.realpath(exe))
        if name == "codex":
            # Codex runs its shell tool through codex-code-mode-host, found
            # next to its binary, and sandboxes with codex-resources/bwrap:
            # without them every command fails to start. The whole vendor
            # directory goes in, in its layout.
            _build_image(tag, {"codex-vendor": exe.parent.parent}, TESTS_DIR / "images" / "agent" / "Containerfile.codex")
        else:
            bin_name = AGENT_COMMAND.get(name, name)
            _build_image(tag, {bin_name: exe}, TESTS_DIR / "images" / "agent" / "Containerfile", {"BIN": bin_name})
        images[name] = tag
    return images
