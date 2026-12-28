"""Wheel packaging for the AxIom Python host binding.

The wheel always carries exactly one prebuilt native shared library supplied
via ``AXIOM_PYTHON_NATIVE_FILE``; nothing is downloaded or rebuilt here.
"""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from setuptools import Distribution, find_packages, setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.command.build_py import build_py

_NATIVE_ENV = "AXIOM_PYTHON_NATIVE_FILE"
_PLAT_ENV = "AXIOM_WHEEL_PLAT_NAME"


def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} must be set to build the AxIom Python wheel")
    return value


def _wheel_native_name() -> str:
    if sys.platform == "win32":
        return "axiom.dll"
    if sys.platform == "darwin":
        return "libaxiom.dylib"
    if sys.platform.startswith("linux"):
        # The wheel ships the SONAME directly; it must not depend on a symlink.
        return "libaxiom.so.1"
    raise RuntimeError(f"unsupported platform for AxIom Python wheels: {sys.platform}")


class BinaryDistribution(Distribution):
    """Mark the distribution as platform-specific so files install at root."""

    def has_ext_modules(self) -> bool:
        return True


class BuildPy(build_py):
    def run(self) -> None:
        super().run()
        native_source = Path(_required_env(_NATIVE_ENV)).expanduser().resolve()
        if not native_source.is_file():
            raise RuntimeError(f"{_NATIVE_ENV} does not exist: {native_source}")
        native_dir = Path(self.build_lib) / "axiom_agent" / "_lib"
        if native_dir.exists():
            shutil.rmtree(native_dir)
        native_dir.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(native_source, native_dir / _wheel_native_name())


class BdistWheel(bdist_wheel):
    def finalize_options(self) -> None:
        super().finalize_options()
        self.root_is_pure = False

    def get_tag(self) -> tuple[str, str, str]:
        platform_tag = _required_env(_PLAT_ENV)
        return ("py3", "none", platform_tag)


setup(
    name="axiom-agent",
    version="1.0.0",
    description="AxIom Python host binding over the stable C ABI",
    python_requires=">=3.11",
    license={"file": "LICENSE"},
    package_dir={"": "src"},
    packages=find_packages(where="src"),
    package_data={"axiom_agent": ["py.typed"]},
    cmdclass={"build_py": BuildPy, "bdist_wheel": BdistWheel},
    distclass=BinaryDistribution,
)
