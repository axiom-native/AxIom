"""Build the platform-specific AxIom Python wheel.

This is the only supported wheel build entry point. It validates the single
workspace version against ``pyproject.toml`` and ``axiom_agent.__version__``,
builds the C ABI release library with Cargo, and invokes ``python -m build``
with the native-file and wheel-platform environment variables set.
"""

from __future__ import annotations

import os
import platform
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

BINDING_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = BINDING_DIR.parents[1]
PYPROJECT = BINDING_DIR / "pyproject.toml"
LICENSE = BINDING_DIR / "LICENSE"


def _workspace_version() -> str:
    text = (REPO_ROOT / "Cargo.toml").read_text(encoding="utf-8")
    match = re.search(r'\[workspace\.package\][\s\S]*?\bversion\s*=\s*"([^"]+)"', text)
    if not match:
        raise RuntimeError("cannot read workspace version from Cargo.toml")
    return match.group(1)


def _pyproject_version() -> str:
    data = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    return str(data["project"]["version"])


def _wheel_prefix() -> str:
    data = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    return re.sub(r"[-_.]+", "_", str(data["project"]["name"]))


def _package_version() -> str:
    text = (BINDING_DIR / "src" / "axiom_agent" / "__init__.py").read_text(encoding="utf-8")
    match = re.search(r'^__version__\s*=\s*"([^"]+)"', text, re.MULTILINE)
    if not match:
        raise RuntimeError("cannot read __version__ from axiom_agent/__init__.py")
    return match.group(1)


def _platform_target(version: str, wheel_prefix: str) -> tuple[str, str, Path]:
    machine = platform.machine().lower()
    if sys.platform == "win32":
        if machine not in ("amd64", "x86_64"):
            raise RuntimeError(f"unsupported Windows architecture for wheels: {machine}")
        return (
            "win_amd64",
            f"{wheel_prefix}-{version}-py3-none-win_amd64.whl",
            REPO_ROOT / "target" / "release" / "axiom.dll",
        )
    if sys.platform == "darwin":
        if machine != "arm64":
            raise RuntimeError(f"unsupported macOS architecture for wheels: {machine}")
        return (
            "macosx_11_0_arm64",
            f"{wheel_prefix}-{version}-py3-none-macosx_11_0_arm64.whl",
            REPO_ROOT / "target" / "release" / "libaxiom.dylib",
        )
    if sys.platform.startswith("linux"):
        if machine not in ("x86_64", "amd64"):
            raise RuntimeError(f"unsupported Linux architecture for wheels: {machine}")
        return (
            "manylinux_2_35_x86_64",
            f"{wheel_prefix}-{version}-py3-none-manylinux_2_35_x86_64.whl",
            REPO_ROOT / "target" / "release" / "libaxiom.so",
        )
    raise RuntimeError(f"unsupported platform for AxIom Python wheels: {sys.platform}")


def main() -> int:
    version = _workspace_version()
    pyproject_version = _pyproject_version()
    package_version = _package_version()
    if pyproject_version != version:
        raise RuntimeError(
            f"pyproject.toml version {pyproject_version} != workspace version {version}"
        )
    if package_version != version:
        raise RuntimeError(
            f"axiom_agent.__version__ {package_version} != workspace version {version}"
        )
    if not LICENSE.is_file() or LICENSE.read_bytes() != (REPO_ROOT / "LICENSE").read_bytes():
        raise RuntimeError("bindings/axiom-python/LICENSE must match the root LICENSE")

    wheel_tag, wheel_name, native_file = _platform_target(version, _wheel_prefix())
    dist_dir = BINDING_DIR / "dist"
    shutil.rmtree(dist_dir, ignore_errors=True)

    env = dict(os.environ)
    if sys.platform == "darwin":
        env["MACOSX_DEPLOYMENT_TARGET"] = "11.0"
    subprocess.run(
        ["cargo", "build", "--release", "-p", "axiom-agent-capi"],
        cwd=REPO_ROOT,
        env=env,
        check=True,
    )
    if not native_file.is_file():
        raise RuntimeError(f"built native library not found: {native_file}")

    env["AXIOM_PYTHON_NATIVE_FILE"] = str(native_file.resolve())
    env["AXIOM_WHEEL_PLAT_NAME"] = wheel_tag
    subprocess.run(
        [sys.executable, "-m", "build", "--wheel", "--no-isolation"],
        cwd=BINDING_DIR,
        env=env,
        check=True,
    )

    expected = dist_dir / wheel_name
    artifacts = sorted(dist_dir.iterdir()) if dist_dir.is_dir() else []
    if artifacts != [expected]:
        names = ", ".join(path.name for path in artifacts) or "<none>"
        raise RuntimeError(
            f"expected exactly {wheel_name} in {dist_dir}, found: {names}"
        )
    print(expected)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
