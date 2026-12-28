"""Shared helpers for the AxIom Python binding tests."""

from __future__ import annotations

import importlib.util
import os
import sys
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
SRC_DIR = REPO_ROOT / "bindings" / "axiom-python" / "src"
if importlib.util.find_spec("axiom_agent") is None and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import axiom_agent
from axiom_agent import AxiomError

ECHO_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {"text": {"type": "string"}},
    "required": ["text"],
    "additionalProperties": False,
}

ECHO_SPEC: dict[str, Any] = {
    "name": "echo",
    "description": "Echo the provided text",
    "parameters": ECHO_PARAMETERS,
}


def default_native_library() -> Path | None:
    """Locate a locally built native library under build/sdk/stage."""
    stage = REPO_ROOT / "build" / "sdk" / "stage"
    if sys.platform == "win32":
        candidate = stage / "bin" / "axiom.dll"
    elif sys.platform == "darwin":
        candidate = stage / "lib" / "libaxiom.dylib"
    else:
        candidate = stage / "lib" / "libaxiom.so.1"
    return candidate if candidate.is_file() else None


def ensure_native_library_env() -> None:
    """Point AXIOM_LIBRARY_PATH at the local stage build for source-tree tests."""
    if os.environ.get("AXIOM_LIBRARY_PATH"):
        return
    package_file = getattr(axiom_agent, "__file__", None)
    if package_file is None or not Path(package_file).resolve().is_relative_to(SRC_DIR):
        return
    candidate = default_native_library()
    if candidate is not None:
        os.environ["AXIOM_LIBRARY_PATH"] = str(candidate)


def emit_with_retry(runtime: Any, request_id: int, chunk: dict[str, Any]) -> None:
    """Emit a provider chunk, yielding and resending on provider_queue_full."""
    while True:
        try:
            runtime.provider_emit(request_id, chunk)
            return
        except AxiomError as exc:
            if exc.code == "invalid_state" and exc.message == "provider_queue_full":
                time.sleep(0.001)
                continue
            raise
