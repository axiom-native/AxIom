"""Step 1 tests: ctypes declarations, loader validation, strict JSON/IDs, ownership."""

from __future__ import annotations

import ctypes
import importlib.util
import os
import platform
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if importlib.util.find_spec("axiom_agent") is None and str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

import axiom_agent
from axiom_agent import AxiomError
from axiom_agent import _native as native
from helpers import ensure_native_library_env


class FakeCDLL:
    """Minimal CDLL stand-in for loader and ownership tests."""

    def __init__(
        self, *, abi: int = 1, version: bytes = axiom_agent.__version__.encode(), **callables: object
    ) -> None:
        self._name = "fake.dll"
        self._callables: dict[str, object] = {
            "axiom_abi_version": lambda: abi,
            "axiom_version": lambda: version,
            "axiom_string_free": lambda _ptr: None,
            "axiom_events_free": lambda _ptr: None,
            **callables,
        }

    def __getattr__(self, name: str) -> object:
        if name in self._callables:
            return self._callables[name]

        def unexpected(*_args: object) -> object:
            raise AssertionError(f"unexpected native call: {name}")

        return unexpected


class NativeLibraryTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_native_library_env()
        cls.lib = native.load_library()

    def test_load_library_absolute_path_abi_and_version(self) -> None:
        name = self.lib._name
        path = Path(str(name))
        self.assertTrue(path.is_absolute(), name)
        self.assertTrue(path.is_file(), name)
        self.assertEqual(native.load_library(), self.lib)
        self.assertEqual(int(self.lib.axiom_abi_version()), native.ABI_VERSION)
        raw_version = self.lib.axiom_version()
        self.assertEqual(raw_version.decode("utf-8"), axiom_agent.__version__)

    def test_all_header_exports_declared(self) -> None:
        self.assertEqual(len(native.EXPORT_NAMES), 34)
        self.assertEqual(len(set(native.EXPORT_NAMES)), 34)
        for name in native.EXPORT_NAMES:
            fn = getattr(self.lib, name)
            self.assertIsNotNone(fn.argtypes, name)
            self.assertTrue(hasattr(fn, "restype"), name)

    def test_runtime_create_shutdown_free(self) -> None:
        rt = self.lib.axiom_runtime_create(native.encode_json({}))
        self.assertTrue(rt)
        try:
            self.assertEqual(int(self.lib.axiom_runtime_shutdown(rt)), 0)
        finally:
            self.lib.axiom_runtime_free(rt)

    def test_invalid_config_reports_last_error(self) -> None:
        rt = self.lib.axiom_runtime_create(native.encode_json({"worker_threads": 0}))
        self.assertFalse(rt)
        with self.assertRaises(AxiomError) as ctx:
            native.raise_last_error(self.lib)
        self.assertEqual(ctx.exception.code, "invalid_argument")
        self.assertTrue(ctx.exception.message)

        rt2 = self.lib.axiom_runtime_create(b"{not json")
        self.assertFalse(rt2)
        with self.assertRaises(AxiomError) as ctx2:
            native.raise_last_error(self.lib)
        self.assertEqual(ctx2.exception.code, "invalid_argument")

    def test_session_error_code_and_string_free_once(self) -> None:
        rt = self.lib.axiom_runtime_create(native.encode_json({}))
        self.assertTrue(rt)
        real_free = self.lib.axiom_string_free
        freed: list[object] = []

        def counted(ptr: object) -> None:
            freed.append(ptr)
            real_free(ptr)

        out = ctypes.c_uint64(0)
        try:
            self.lib.axiom_string_free = counted
            # Session creation fails without a registered provider.
            cfg = native.encode_json({"profile": {"provider_id": "missing", "model": "m"}})
            code = int(self.lib.axiom_session_create(rt, cfg, ctypes.byref(out)))
            self.assertLess(code, 0)
            self.assertEqual(int(out.value), 0)
            with self.assertRaises(AxiomError) as ctx:
                native.check_code(self.lib, code, rt)
            self.assertEqual(ctx.exception.code, "not_found")

            self.lib.axiom_provider_register_bridge(rt, native.encode_json({"id": "script"}))
            cfg = native.encode_json(
                {"profile": {"provider_id": "script", "model": "fixture", "tools": ["echo"]}}
            )
            code = int(self.lib.axiom_session_create(rt, cfg, ctypes.byref(out)))
            native.check_code(self.lib, code, rt)
            session_id = int(out.value)
            self.assertGreater(session_id, 0)

            str_out = ctypes.c_void_p(0)
            code = int(self.lib.axiom_session_list(rt, ctypes.byref(str_out)))
            native.check_code(self.lib, code, rt)
            sessions = native.take_string_output(self.lib, str_out)
            self.assertEqual(sessions, [session_id])
            self.assertEqual(len(freed), 1)

            str_out = ctypes.c_void_p(0)
            code = int(self.lib.axiom_session_list_info(rt, ctypes.byref(str_out)))
            native.check_code(self.lib, code, rt)
            infos = native.take_string_output(self.lib, str_out)
            self.assertEqual(infos[0]["session_id"], session_id)
            self.assertEqual(infos[0]["profile"]["provider_id"], "script")
            self.assertEqual(len(freed), 2)

            str_out = ctypes.c_void_p(0)
            code = int(self.lib.axiom_session_export_messages(rt, session_id, ctypes.byref(str_out)))
            native.check_code(self.lib, code, rt)
            messages = native.take_string_output(self.lib, str_out)
            self.assertEqual(messages, [])
            self.assertEqual(len(freed), 3)
        finally:
            self.lib.axiom_string_free = real_free
            self.lib.axiom_runtime_shutdown(rt)
            self.lib.axiom_runtime_free(rt)

    def test_poll_events_free_once_and_timeout_no_free(self) -> None:
        rt = self.lib.axiom_runtime_create(native.encode_json({}))
        self.assertTrue(rt)
        real_free = self.lib.axiom_events_free
        freed: list[object] = []

        def counted(ptr: object) -> None:
            freed.append(ptr)
            real_free(ptr)

        stream = None
        try:
            self.lib.axiom_events_free = counted
            self.lib.axiom_provider_register_bridge(rt, native.encode_json({"id": "script"}))
            out_id = ctypes.c_uint64(0)
            cfg = native.encode_json({"profile": {"provider_id": "script", "model": "fixture"}})
            code = int(self.lib.axiom_session_create(rt, cfg, ctypes.byref(out_id)))
            native.check_code(self.lib, code, rt)
            session_id = int(out_id.value)
            stream = self.lib.axiom_session_subscribe(rt, session_id, 0)
            self.assertTrue(stream)

            out_json = ctypes.c_void_p(0)
            code = int(self.lib.axiom_stream_poll(stream, 0, ctypes.byref(out_json)))
            self.assertEqual(code, 0)
            batch = native.take_events_output(self.lib, out_json)
            self.assertIsInstance(batch, list)
            self.assertEqual(batch[0]["type"], "session.created")
            self.assertEqual(len(freed), 1)

            out_json = ctypes.c_void_p(0)
            code = int(self.lib.axiom_stream_poll(stream, 0, ctypes.byref(out_json)))
            self.assertEqual(code, 1)
            self.assertFalse(out_json.value)
            self.assertEqual(len(freed), 1)
        finally:
            self.lib.axiom_events_free = real_free
            if stream:
                self.lib.axiom_stream_close(stream)
            self.lib.axiom_runtime_shutdown(rt)
            self.lib.axiom_runtime_free(rt)

    def test_take_output_frees_exactly_once_on_decode_error(self) -> None:
        buf = ctypes.create_string_buffer(b"not json")
        ptr = ctypes.cast(buf, ctypes.c_void_p)
        for helper, free_attr in (
            (native.take_string_output, "axiom_string_free"),
            (native.take_events_output, "axiom_events_free"),
        ):
            calls: list[object] = []

            def count(p: object, calls: list[object] = calls) -> None:
                calls.append(p)

            fake = FakeCDLL(**{free_attr: count})
            with self.assertRaises(AxiomError) as ctx:
                helper(fake, ptr)
            self.assertEqual(ctx.exception.code, "internal")
            self.assertEqual(len(calls), 1)


class NativeValidationTestCase(unittest.TestCase):
    def test_strict_json_encoding(self) -> None:
        self.assertEqual(
            native.encode_json({"text": "回显 AxIom", "n": 1.5}),
            '{"text":"回显 AxIom","n":1.5}'.encode(),
        )
        self.assertEqual(native.encode_json({"tag": True, "nil": None}), b'{"tag":true,"nil":null}')
        self.assertEqual(native.decode_json(b'{"a":[1,2]}'), {"a": [1, 2]})

        bad_values: list[object] = [
            float("nan"),
            float("inf"),
            float("-inf"),
            {"nested": [float("nan")]},
            {"secret": "SENTINEL", "bad": object()},
            {"key": {1, 2}},
        ]
        circular: list[object] = []
        circular.append(circular)
        bad_values.append(circular)
        for value in bad_values:
            with self.assertRaises(AxiomError) as ctx:
                native.encode_json(value)
            self.assertEqual(ctx.exception.code, "invalid_argument")
            self.assertEqual(ctx.exception.message, "value is not JSON serializable")
            self.assertNotIn("SENTINEL", str(ctx.exception))

        with self.assertRaises(AxiomError) as ctx:
            native.decode_json(b"{")
        self.assertEqual(ctx.exception.code, "internal")
        with self.assertRaises(AxiomError) as ctx:
            native.decode_json(b"\xff")
        self.assertEqual(ctx.exception.code, "internal")

    def test_raw_c_string_encoding_rejects_nul(self) -> None:
        self.assertEqual(native.encode_cstr("hello 世界", "name"), "hello 世界".encode())
        for value in ("bad\x00name", "",):
            if value == "":
                self.assertEqual(native.encode_cstr(value, "delta"), b"")
                continue
            with self.assertRaises(AxiomError) as ctx:
                native.encode_cstr(value, "tool name")
            self.assertEqual(ctx.exception.code, "invalid_argument")
            self.assertIn("NUL", ctx.exception.message)
        with self.assertRaises(AxiomError) as ctx:
            native.encode_cstr(123, "context")  # type: ignore[arg-type]
        self.assertEqual(ctx.exception.code, "invalid_argument")
        with self.assertRaises(AxiomError) as ctx:
            native.encode_cstr("\ud800", "name")
        self.assertEqual(ctx.exception.code, "invalid_argument")

    def test_id_and_uint32_validation(self) -> None:
        self.assertEqual(native.validate_id(1), 1)
        self.assertEqual(native.validate_id(native.MAX_SAFE_INT), native.MAX_SAFE_INT)
        self.assertEqual(native.validate_id(0, allow_zero=True), 0)
        for bad in (0, -1, native.MAX_SAFE_INT + 1, True, 1.0, "1", None):
            with self.assertRaises(AxiomError) as ctx:
                native.validate_id(bad, name="session_id")
            self.assertEqual(ctx.exception.code, "invalid_argument")
            self.assertIn("session_id", ctx.exception.message)
        for bad_zero in (-1, native.MAX_SAFE_INT + 1, True, 0.0):
            with self.assertRaises(AxiomError):
                native.validate_id(bad_zero, allow_zero=True)
        self.assertEqual(native.validate_uint32(0), 0)
        self.assertEqual(native.validate_uint32(native.MAX_UINT32), native.MAX_UINT32)
        for bad in (-1, native.MAX_UINT32 + 1, True, 1.0, "0", None):
            with self.assertRaises(AxiomError) as ctx:
                native.validate_uint32(bad, name="timeout_ms")
            self.assertEqual(ctx.exception.code, "invalid_argument")


class LoaderTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._orig_library = native._LIBRARY
        native._LIBRARY = None

    def tearDown(self) -> None:
        native._LIBRARY = self._orig_library

    def test_missing_override_library_reports_platform_and_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = (Path(tmp) / "missing.dll").resolve()
            with (
                mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": str(missing)}),
                mock.patch.object(native, "_load_cdll") as loader,
                self.assertRaises(AxiomError) as ctx,
            ):
                native.load_library()
            err = ctx.exception
            self.assertEqual(err.code, "not_found")
            self.assertIn(str(missing), err.message)
            self.assertIn("platform=", err.message)
            self.assertIn(sys.platform, err.message)
            self.assertIn(platform.machine(), err.message)
            loader.assert_not_called()

    def test_missing_default_library_reports_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = (Path(tmp) / "lib" / "component").resolve()
            with (
                mock.patch.object(native, "_default_library_path", return_value=missing),
                mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": ""}),
                self.assertRaises(AxiomError) as ctx,
            ):
                native.load_library()
            err = ctx.exception
            self.assertEqual(err.code, "not_found")
            self.assertIn(str(missing), err.message)

    def test_unloadable_library_reports_platform_path_and_os_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            present = (Path(tmp) / "axiom.dll").resolve()
            present.write_bytes(b"not a library")
            with (
                mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": str(present)}),
                mock.patch.object(native, "_load_cdll", side_effect=OSError("boom")),
                self.assertRaises(AxiomError) as ctx,
            ):
                native.load_library()
            err = ctx.exception
            self.assertEqual(err.code, "invalid_state")
            self.assertIn("boom", err.message)
            self.assertIn(str(present), err.message)
            self.assertIn("platform=", err.message)

    def test_unsupported_platform_rejected_with_platform_info(self) -> None:
        with (
            mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": ""}),
            mock.patch.object(native.sys, "platform", "freebsd13"),
            self.assertRaises(AxiomError) as ctx,
        ):
            native.load_library()
        err = ctx.exception
        self.assertEqual(err.code, "invalid_state")
        self.assertIn("unsupported platform", err.message)
        self.assertIn("platform=freebsd13", err.message)

    def test_non_glibc_linux_rejected(self) -> None:
        with (
            mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": ""}),
            mock.patch.object(native.sys, "platform", "linux"),
            mock.patch.object(native.platform, "machine", return_value="x86_64"),
            mock.patch.object(native.platform, "libc_ver", return_value=("musl", "1.2.4")),
            self.assertRaises(AxiomError) as ctx,
        ):
            native.load_library()
        err = ctx.exception
        self.assertEqual(err.code, "invalid_state")
        self.assertIn("glibc", err.message)
        self.assertIn("platform=linux", err.message)
        self.assertIn("libc=musl", err.message)

    def test_abi_mismatch_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            present = (Path(tmp) / "axiom.dll").resolve()
            present.write_bytes(b"x")
            fake = FakeCDLL(abi=2, version=axiom_agent.__version__.encode())
            with (
                mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": str(present)}),
                mock.patch.object(native, "_load_cdll", return_value=fake),
                self.assertRaises(AxiomError) as ctx,
            ):
                native.load_library()
        err = ctx.exception
        self.assertEqual(err.code, "abi_mismatch")
        self.assertIn("expected 1, got 2", err.message)

    def test_version_mismatch_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            present = (Path(tmp) / "axiom.dll").resolve()
            present.write_bytes(b"x")
            fake = FakeCDLL(abi=1, version=b"9.9.9")
            with (
                mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": str(present)}),
                mock.patch.object(native, "_load_cdll", return_value=fake),
                self.assertRaises(AxiomError) as ctx,
            ):
                native.load_library()
        err = ctx.exception
        self.assertEqual(err.code, "invalid_state")
        self.assertIn(f"expected {axiom_agent.__version__}", err.message)
        self.assertIn("got 9.9.9", err.message)

    def test_library_cached_after_first_load(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            present = (Path(tmp) / "axiom.dll").resolve()
            present.write_bytes(b"x")
            fake = FakeCDLL(abi=1, version=axiom_agent.__version__.encode())
            with (
                mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": str(present)}),
                mock.patch.object(native, "_load_cdll", return_value=fake) as loader,
            ):
                first = native.load_library()
                second = native.load_library()
            self.assertIs(first, fake)
            self.assertIs(second, fake)
            self.assertEqual(loader.call_count, 1)

    def test_relative_override_is_resolved_to_absolute(self) -> None:
        relative = Path("relative") / "dir" / "axiom.dll"
        with mock.patch.dict(os.environ, {"AXIOM_LIBRARY_PATH": str(relative)}):
            candidates = native._candidate_paths()
        self.assertEqual(candidates, [relative.resolve()])
        self.assertTrue(candidates[0].is_absolute())


class ErrorParsingTestCase(unittest.TestCase):
    def test_axiom_error_dict_roundtrip_preserves_diagnostics(self) -> None:
        err = AxiomError(
            "provider_error",
            "rate limited",
            status=429,
            network=True,
            retry_after_ms=1500,
        )
        self.assertEqual(str(err), "rate limited")
        self.assertEqual(
            err.to_dict(),
            {
                "code": "provider_error",
                "message": "rate limited",
                "status": 429,
                "network": True,
                "retry_after_ms": 1500,
            },
        )
        self.assertEqual(
            AxiomError("invalid_argument", "bad").to_dict(),
            {"code": "invalid_argument", "message": "bad"},
        )
        parsed = AxiomError.from_dict(
            {
                "code": "provider_error",
                "message": "down",
                "status": 503,
                "network": False,
                "retry_after_ms": 0,
            }
        )
        self.assertEqual(parsed.to_dict()["network"], False)
        self.assertEqual(parsed.to_dict()["retry_after_ms"], 0)
        junk = AxiomError.from_dict({"code": 1, "message": None, "status": True})
        self.assertEqual(junk.code, "internal")
        self.assertEqual(junk.message, "native call failed")
        self.assertIsNone(junk.status)

    def test_read_last_error_uses_native_payload_and_fallback(self) -> None:
        payload = (
            b'{"code":"provider_error","message":"too many",'
            b'"status":429,"network":true,"retry_after_ms":1500}'
        )
        fake = FakeCDLL(axiom_last_error=lambda _rt=None: payload)
        err = native.read_last_error(fake, 123)
        self.assertEqual(err.code, "provider_error")
        self.assertEqual(err.message, "too many")
        self.assertEqual(err.status, 429)
        self.assertEqual(err.network, True)
        self.assertEqual(err.retry_after_ms, 1500)

        broken = FakeCDLL(axiom_last_error=lambda _rt=None: b"{")
        fallback = native.read_last_error(broken, None, numeric_code=-4)
        self.assertEqual(fallback.code, "session_busy")
        self.assertIn("-4", fallback.message)
        generic = native.read_last_error(broken)
        self.assertEqual(generic.code, "internal")

        empty = FakeCDLL(axiom_last_error=lambda _rt=None: None)
        self.assertEqual(native.read_last_error(empty, None, -9).code, "permission_denied")

    def test_check_code_and_check_handle_raise(self) -> None:
        payload = b'{"code":"not_found","message":"missing"}'
        fake = FakeCDLL(axiom_last_error=lambda _rt=None: payload)
        native.check_code(fake, 0)
        native.check_code(fake, 1)
        self.assertEqual(native.check_handle(fake, 42), 42)
        with self.assertRaises(AxiomError) as ctx:
            native.check_code(fake, -3)
        self.assertEqual(ctx.exception.code, "not_found")
        with self.assertRaises(AxiomError) as ctx:
            native.check_handle(fake, None)
        self.assertEqual(ctx.exception.message, "missing")
