"""ctypes declarations and helpers for the AxIom C ABI v1 library.

This is the only module that declares ``argtypes``/``restype`` or touches
``ctypes`` directly. Every other module goes through this layer or ``_core``.
"""

from __future__ import annotations

import ctypes
import json
import os
import platform
import sys
import threading
from pathlib import Path
from typing import Any, NoReturn

from .errors import AxiomError

ABI_VERSION = 1
MAX_SAFE_INT = 9007199254740991
MAX_UINT32 = 4294967295

# Stable numeric-to-string error mapping from the frozen C ABI contract.
ERROR_CODES: dict[int, str] = {
    -1: "invalid_argument",
    -2: "invalid_state",
    -3: "not_found",
    -4: "session_busy",
    -5: "provider_error",
    -6: "cancelled",
    -7: "internal",
    -8: "abi_mismatch",
    -9: "permission_denied",
}

# Callback signature: void (*axiom_log_callback_t)(int32_t level,
#   const char *target, const char *message, const char *fields_json)
LOG_CALLBACK = ctypes.CFUNCTYPE(
    None, ctypes.c_int32, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p
)

# The complete exported surface of include/axiom/axiom.h.
EXPORT_NAMES: tuple[str, ...] = (
    "axiom_abi_version",
    "axiom_version",
    "axiom_last_error",
    "axiom_runtime_create",
    "axiom_runtime_shutdown",
    "axiom_runtime_free",
    "axiom_session_create",
    "axiom_session_delete",
    "axiom_session_restore",
    "axiom_session_list",
    "axiom_session_list_info",
    "axiom_session_subscribe",
    "axiom_session_submit",
    "axiom_session_cancel",
    "axiom_session_cancel_invocation",
    "axiom_session_set_context",
    "axiom_session_export_messages",
    "axiom_stream_poll",
    "axiom_stream_close",
    "axiom_tool_register",
    "axiom_tool_unregister",
    "axiom_tool_complete",
    "axiom_tool_progress",
    "axiom_hook_register",
    "axiom_hook_unregister",
    "axiom_hook_respond",
    "axiom_action_register",
    "axiom_action_unregister",
    "axiom_provider_register_bridge",
    "axiom_provider_emit",
    "axiom_provider_complete",
    "axiom_set_log_callback",
    "axiom_string_free",
    "axiom_events_free",
)

_C_VOID_P = ctypes.c_void_p
_C_CHAR_P = ctypes.c_char_p
_C_UINT64 = ctypes.c_uint64
_C_UINT64_P = ctypes.POINTER(ctypes.c_uint64)
_C_OUT_STRING = ctypes.POINTER(ctypes.c_void_p)

# name -> (argtypes, restype)
_SIGNATURES: dict[str, tuple[list[Any], Any]] = {
    "axiom_abi_version": ([], ctypes.c_uint32),
    "axiom_version": ([], _C_CHAR_P),
    "axiom_last_error": ([_C_VOID_P], _C_CHAR_P),
    "axiom_runtime_create": ([_C_CHAR_P], _C_VOID_P),
    "axiom_runtime_shutdown": ([_C_VOID_P], ctypes.c_int32),
    "axiom_runtime_free": ([_C_VOID_P], None),
    "axiom_session_create": ([_C_VOID_P, _C_CHAR_P, _C_UINT64_P], ctypes.c_int32),
    "axiom_session_delete": ([_C_VOID_P, _C_UINT64], ctypes.c_int32),
    "axiom_session_restore": ([_C_VOID_P, _C_CHAR_P, _C_UINT64_P], ctypes.c_int32),
    "axiom_session_list": ([_C_VOID_P, _C_OUT_STRING], ctypes.c_int32),
    "axiom_session_list_info": ([_C_VOID_P, _C_OUT_STRING], ctypes.c_int32),
    "axiom_session_subscribe": ([_C_VOID_P, _C_UINT64, _C_UINT64], _C_VOID_P),
    "axiom_session_submit": ([_C_VOID_P, _C_UINT64, _C_CHAR_P, _C_UINT64_P], ctypes.c_int32),
    "axiom_session_cancel": ([_C_VOID_P, _C_UINT64, _C_UINT64], ctypes.c_int32),
    "axiom_session_cancel_invocation": ([_C_VOID_P, _C_UINT64, _C_UINT64], ctypes.c_int32),
    "axiom_session_set_context": ([_C_VOID_P, _C_UINT64, _C_CHAR_P], ctypes.c_int32),
    "axiom_session_export_messages": ([_C_VOID_P, _C_UINT64, _C_OUT_STRING], ctypes.c_int32),
    "axiom_stream_poll": ([_C_VOID_P, ctypes.c_uint32, _C_OUT_STRING], ctypes.c_int32),
    "axiom_stream_close": ([_C_VOID_P], None),
    "axiom_tool_register": ([_C_VOID_P, _C_CHAR_P], ctypes.c_int32),
    "axiom_tool_unregister": ([_C_VOID_P, _C_CHAR_P], ctypes.c_int32),
    "axiom_tool_complete": ([_C_VOID_P, _C_UINT64, _C_CHAR_P], ctypes.c_int32),
    "axiom_tool_progress": ([_C_VOID_P, _C_UINT64, _C_CHAR_P], ctypes.c_int32),
    "axiom_hook_register": ([_C_VOID_P, _C_CHAR_P, _C_UINT64_P], ctypes.c_int32),
    "axiom_hook_unregister": ([_C_VOID_P, _C_UINT64], ctypes.c_int32),
    "axiom_hook_respond": ([_C_VOID_P, _C_UINT64, _C_CHAR_P], ctypes.c_int32),
    "axiom_action_register": ([_C_VOID_P, _C_CHAR_P], ctypes.c_int32),
    "axiom_action_unregister": ([_C_VOID_P, _C_CHAR_P], ctypes.c_int32),
    "axiom_provider_register_bridge": ([_C_VOID_P, _C_CHAR_P], ctypes.c_int32),
    "axiom_provider_emit": ([_C_VOID_P, _C_UINT64, _C_CHAR_P], ctypes.c_int32),
    "axiom_provider_complete": ([_C_VOID_P, _C_UINT64, _C_CHAR_P], ctypes.c_int32),
    "axiom_set_log_callback": ([_C_VOID_P, _C_VOID_P], ctypes.c_int32),
    "axiom_string_free": ([_C_VOID_P], None),
    "axiom_events_free": ([_C_VOID_P], None),
}

_LIBRARY: ctypes.CDLL | None = None
_LIBRARY_LOCK = threading.Lock()


def _platform_description() -> str:
    libc_name, _ = platform.libc_ver()
    detail = f"platform={sys.platform} machine={platform.machine()}"
    if libc_name:
        detail += f" libc={libc_name}"
    return detail


def _detect_library_filename() -> str:
    if sys.platform == "win32":
        if platform.machine().lower() in ("amd64", "x86_64"):
            return "axiom.dll"
        raise AxiomError(
            "invalid_state",
            f"unsupported platform for the AxIom native library: {_platform_description()}",
        )
    if sys.platform == "darwin":
        if platform.machine().lower() == "arm64":
            return "libaxiom.dylib"
        raise AxiomError(
            "invalid_state",
            f"unsupported platform for the AxIom native library: {_platform_description()}",
        )
    if sys.platform.startswith("linux"):
        if platform.machine().lower() not in ("x86_64", "amd64"):
            raise AxiomError(
                "invalid_state",
                f"unsupported platform for the AxIom native library: {_platform_description()}",
            )
        libc_name, _ = platform.libc_ver()
        if libc_name != "glibc":
            raise AxiomError(
                "invalid_state",
                "unsupported platform for the AxIom native library (glibc required): "
                + _platform_description(),
            )
        return "libaxiom.so.1"
    raise AxiomError(
        "invalid_state",
        f"unsupported platform for the AxIom native library: {_platform_description()}",
    )


def _default_library_path() -> Path:
    filename = _detect_library_filename()
    return (Path(__file__).resolve().parent / "_lib" / filename).resolve()


def _candidate_paths() -> list[Path]:
    override = os.environ.get("AXIOM_LIBRARY_PATH")
    if override:
        return [Path(override).expanduser().resolve()]
    return [_default_library_path()]


def _load_cdll(path: Path) -> ctypes.CDLL:
    return ctypes.CDLL(str(path))


def _configure_library(lib: Any) -> None:
    for name, (argtypes, restype) in _SIGNATURES.items():
        fn = getattr(lib, name)
        fn.argtypes = argtypes
        fn.restype = restype


def load_library() -> ctypes.CDLL:
    """Load, validate, and cache the AxIom C ABI shared library.

    ``AXIOM_LIBRARY_PATH`` overrides the packaged ``axiom_agent/_lib`` location.
    The returned ``CDLL`` carries the absolute loaded path in ``_name``.
    """
    global _LIBRARY
    with _LIBRARY_LOCK:
        if _LIBRARY is not None:
            return _LIBRARY
        candidates = _candidate_paths()
        tried = ", ".join(str(path) for path in candidates)
        platform_desc = _platform_description()
        existing = [path for path in candidates if path.is_file()]
        if not existing:
            raise AxiomError(
                "not_found",
                f"AxIom native library not found; {platform_desc}; tried: {tried}",
            )
        path = existing[0]
        try:
            lib = _load_cdll(path)
        except OSError as exc:
            raise AxiomError(
                "invalid_state",
                "failed to load the AxIom native library; "
                f"{platform_desc}; tried: {tried}; error: {exc}",
            ) from None
        _configure_library(lib)
        abi = int(lib.axiom_abi_version())
        if abi != ABI_VERSION:
            raise AxiomError(
                "abi_mismatch",
                f"native library ABI version mismatch: expected {ABI_VERSION}, got {abi}",
            )
        raw_version = lib.axiom_version()
        native_version = raw_version.decode("utf-8") if raw_version else ""
        # Imported lazily to avoid a circular import during package initialization.
        from . import __version__ as package_version

        if native_version != package_version:
            raise AxiomError(
                "invalid_state",
                "native library version mismatch: "
                f"expected {package_version}, got {native_version or '<missing>'}",
            )
        _LIBRARY = lib
        return lib


def encode_json(value: Any) -> bytes:
    """Serialize a Python value as strict compact UTF-8 JSON for the C ABI.

    Rejects non-finite floats, non-serializable values, and circular structures
    as ``invalid_argument`` without embedding the original value in the error.
    """
    try:
        text = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        return text.encode("utf-8")
    except (TypeError, ValueError, OverflowError):
        raise AxiomError("invalid_argument", "value is not JSON serializable") from None


def encode_cstr(value: str, name: str) -> bytes:
    """Encode a raw C string argument, rejecting non-strings and embedded NUL."""
    if not isinstance(value, str):
        raise AxiomError("invalid_argument", f"{name} must be a string")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise AxiomError("invalid_argument", f"{name} is not valid UTF-8") from None
    if b"\x00" in encoded:
        raise AxiomError("invalid_argument", f"{name} must not contain NUL")
    return encoded


def decode_json(raw: bytes) -> Any:
    """Decode UTF-8 JSON produced by the native library."""
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise AxiomError("internal", "native library returned invalid JSON") from None


def validate_id(value: Any, *, allow_zero: bool = False, name: str = "id") -> int:
    """Validate a JSON-safe unsigned ID (1..=2^53-1, or 0..=2^53-1 with allow_zero)."""
    if type(value) is not int:
        raise AxiomError("invalid_argument", f"{name} must be an integer")
    minimum = 0 if allow_zero else 1
    if value < minimum or value > MAX_SAFE_INT:
        raise AxiomError(
            "invalid_argument",
            f"{name} must be in range {minimum}..={MAX_SAFE_INT}",
        )
    return int(value)


def validate_uint32(value: Any, name: str = "value") -> int:
    """Validate an unsigned 32-bit integer argument."""
    if type(value) is not int:
        raise AxiomError("invalid_argument", f"{name} must be an integer")
    if value < 0 or value > MAX_UINT32:
        raise AxiomError("invalid_argument", f"{name} must be in range 0..={MAX_UINT32}")
    return int(value)


def read_last_error(lib: Any, runtime: Any = None, numeric_code: int | None = None) -> AxiomError:
    """Read ``axiom_last_error`` from the current thread and build an AxiomError."""
    raw = lib.axiom_last_error(runtime)
    if raw:
        try:
            parsed = decode_json(bytes(raw))
        except AxiomError:
            parsed = None
        if isinstance(parsed, dict) and isinstance(parsed.get("code"), str):
            return AxiomError.from_dict(parsed)
    fallback = ERROR_CODES.get(numeric_code, "internal") if numeric_code is not None else "internal"
    if numeric_code is not None:
        message = f"native call failed with code {numeric_code}"
    else:
        message = "native call failed"
    return AxiomError(fallback, message)


def raise_last_error(lib: Any, runtime: Any = None, numeric_code: int | None = None) -> NoReturn:
    """Raise the current thread's last native error."""
    raise read_last_error(lib, runtime, numeric_code)


def check_code(lib: Any, code: int, runtime: Any = None) -> None:
    """Raise for a negative native status code."""
    if code < 0:
        raise_last_error(lib, runtime, int(code))


def check_handle(lib: Any, handle: Any, runtime: Any = None) -> int:
    """Ensure a native handle returned as ``c_void_p`` is non-null."""
    if not handle:
        raise_last_error(lib, runtime, None)
    return int(handle)


def take_string_output(lib: Any, ptr: ctypes.c_void_p) -> Any:
    """Copy and free a Rust-owned string output exactly once."""
    return _take_output(lib, ptr, "axiom_string_free")


def take_events_output(lib: Any, ptr: ctypes.c_void_p) -> Any:
    """Copy and free a Rust-owned poll batch output exactly once."""
    return _take_output(lib, ptr, "axiom_events_free")


def _take_output(lib: Any, ptr: ctypes.c_void_p, free_name: str) -> Any:
    try:
        address = ptr.value if isinstance(ptr, ctypes.c_void_p) else int(ptr or 0)
        raw = ctypes.string_at(address) if address else b""
    finally:
        getattr(lib, free_name)(ptr)
    return decode_json(raw)
