"""Step 6 tests: structured log callback lifecycle, isolation, and redaction."""

from __future__ import annotations

import json
import threading
import time
import unittest
from typing import Any

import helpers
from axiom_agent import AsyncRuntime, AxiomError, LogRecord, Runtime
from helpers import ECHO_SPEC, emit_with_retry

_BROAD_ERRORS = (BaseException,)

PROFILE: dict[str, Any] = {
    "provider_id": "script",
    "model": "fixture",
    "tools": [],
}


class _CallbackInterrupt(BaseException):
    """A non-Exception throwable used to verify callback isolation."""


class LoggingTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    @staticmethod
    def _safe_shutdown(rt: Any) -> None:
        try:
            rt.shutdown()
        except AxiomError:
            pass

    def _new_runtime(self, config: dict[str, Any] | None = None) -> Runtime:
        rt = Runtime({} if config is None else config)
        self.addCleanup(self._safe_shutdown, rt)
        rt.register_provider_bridge({"id": "script"})
        return rt

    def test_callback_runs_on_native_thread_and_redacts_content(self) -> None:
        sentinel = "PY-LOG-SENTINEL-9f3c"
        config: dict[str, Any] = {
            "diagnostics": True,
            "retry": {
                "max_retries": 1,
                "base_delay_ms": 0,
                "max_delay_ms": 0,
            },
            "providers": [
                {
                    "id": "unused",
                    "kind": "openai-compatible",
                    "api_key": f"key-{sentinel}",
                    "headers": {"x-test": f"header-{sentinel}"},
                }
            ],
        }
        rt = self._new_runtime(config)
        rt.register_host_tool(ECHO_SPEC)
        main_thread = threading.get_ident()
        records: list[LogRecord] = []
        thread_ids: list[int] = []
        lock = threading.Lock()

        def callback(record: LogRecord) -> None:
            with lock:
                records.append(record)
                thread_ids.append(threading.get_ident())

        rt.set_log_callback(callback)
        profile = dict(PROFILE)
        profile["system_prompt"] = f"system {sentinel}"
        profile["tools"] = ["echo"]
        session = rt.create_session({"profile": profile})
        stream = session.events(0)
        session.submit({"text": f"input {sentinel}"})

        events: list[dict[str, Any]] = []
        request_count = 0
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            batch = stream.poll(200)
            if batch is None:
                continue
            for event in batch:
                events.append(event)
                if event["type"] == "provider.request":
                    request_count += 1
                    request_id = int(event["data"]["request_id"])
                    if request_count == 1:
                        rt.provider_complete(
                            request_id,
                            {
                                "code": "provider_error",
                                "message": f"retryable {sentinel}",
                                "status": 503,
                            },
                        )
                    elif request_count == 2:
                        emit_with_retry(
                            rt,
                            request_id,
                            {
                                "type": "tool_call_delta",
                                "index": 0,
                                "id": "call_1",
                                "name": "echo",
                                "arguments_delta": json.dumps(
                                    {"text": sentinel}, separators=(",", ":")
                                ),
                            },
                        )
                        emit_with_retry(
                            rt,
                            request_id,
                            {
                                "type": "usage",
                                "usage": {
                                    "input_tokens": 1,
                                    "output_tokens": 1,
                                },
                            },
                        )
                        emit_with_retry(
                            rt,
                            request_id,
                            {"type": "finish", "reason": "tool_calls"},
                        )
                        rt.provider_complete(request_id)
                    else:
                        emit_with_retry(
                            rt,
                            request_id,
                            {"type": "text_delta", "delta": "done"},
                        )
                        emit_with_retry(
                            rt,
                            request_id,
                            {"type": "finish", "reason": "stop"},
                        )
                        rt.provider_complete(request_id)
                elif event["type"] == "tool.invocation_requested":
                    rt.complete_tool(
                        int(event["data"]["invocation_id"]),
                        {"is_error": False, "result": f"tool {sentinel}"},
                    )
                elif event["type"] in {
                    "turn.completed",
                    "turn.failed",
                    "turn.cancelled",
                }:
                    break
            if events and events[-1]["type"] in {
                "turn.completed",
                "turn.failed",
                "turn.cancelled",
            }:
                break
        self.assertEqual(events[-1]["type"], "turn.completed")
        self.assertEqual(request_count, 3)
        self.assertIn(sentinel, json.dumps(session.export_messages()))

        with lock:
            captured = list(records)
            captured_threads = list(thread_ids)
        self.assertTrue(captured)
        self.assertTrue(any(tid != main_thread for tid in captured_threads))
        for record in captured:
            self.assertIsInstance(record, LogRecord)
            self.assertIn(
                record.level, {"trace", "debug", "info", "warn", "error"}
            )
            self.assertTrue(record.target)
            self.assertTrue(record.message)
            self.assertIsInstance(record.fields, dict)
            rendered = json.dumps(
                {
                    "target": record.target,
                    "message": record.message,
                    "fields": record.fields,
                },
                ensure_ascii=False,
            )
            self.assertNotIn(sentinel, rendered)

        diagnostics = [
            event for event in events if event["type"] == "diagnostic"
        ]
        self.assertTrue(diagnostics)
        for event in diagnostics:
            rendered = json.dumps(event["data"], ensure_ascii=False)
            self.assertNotIn(sentinel, rendered)

    def test_python_exceptions_never_cross_the_c_boundary(self) -> None:
        rt = self._new_runtime({})
        seen: list[LogRecord] = []

        def failing_callback(record: LogRecord) -> None:
            seen.append(record)
            raise _CallbackInterrupt("callback failure")

        rt.set_log_callback(failing_callback)
        session = rt.create_session({"profile": PROFILE})
        self.assertGreater(session.id, 0)
        self.assertTrue(seen)
        rt.set_log_callback(None)
        self.assertGreater(len(seen), 0)
        rt.set_log_callback(None)

        with self.assertRaises(AxiomError) as raised:
            rt.set_log_callback(42)  # type: ignore[arg-type]
        self.assertEqual(raised.exception.code, "invalid_argument")

    def test_unregister_waits_for_in_flight_callback(self) -> None:
        rt = self._new_runtime({})
        entered = threading.Event()
        release = threading.Event()
        lock = threading.Lock()
        records: list[LogRecord] = []
        block_first = [True]

        def callback(record: LogRecord) -> None:
            with lock:
                records.append(record)
                should_block = block_first[0]
                block_first[0] = False
            if should_block:
                entered.set()
                release.wait(5.0)

        rt.set_log_callback(callback)
        creator_errors: list[BaseException] = []
        creator_done = threading.Event()

        def create_session() -> None:
            try:
                rt.create_session({"profile": PROFILE})
            except _BROAD_ERRORS as exc:
                creator_errors.append(exc)
            finally:
                creator_done.set()

        unregister_errors: list[BaseException] = []
        unregister_done = threading.Event()

        def unregister() -> None:
            try:
                rt.set_log_callback(None)
            except _BROAD_ERRORS as exc:
                unregister_errors.append(exc)
            finally:
                unregister_done.set()

        creator = threading.Thread(target=create_session, daemon=True)
        unregister_thread = threading.Thread(target=unregister, daemon=True)
        try:
            creator.start()
            self.assertTrue(entered.wait(2.0))
            unregister_thread.start()
            self.assertFalse(unregister_done.wait(0.05))
            release.set()
            unregister_thread.join(2.0)
            creator.join(2.0)
            self.assertFalse(unregister_thread.is_alive())
            self.assertFalse(creator.is_alive())
            self.assertTrue(creator_done.is_set())
            self.assertTrue(unregister_done.is_set())
            self.assertEqual(creator_errors, [])
            self.assertEqual(unregister_errors, [])
            with lock:
                count_after_unregister = len(records)
            self.assertGreater(count_after_unregister, 0)
            rt.create_session({"profile": PROFILE})
            with lock:
                self.assertEqual(len(records), count_after_unregister)
        finally:
            release.set()
            creator.join(2.0)
            unregister_thread.join(2.0)

    def test_concurrent_setters_are_serialized(self) -> None:
        rt = self._new_runtime({})
        barrier = threading.Barrier(2)
        errors: list[BaseException] = []
        seen_a: list[LogRecord] = []
        seen_b: list[LogRecord] = []
        lock = threading.Lock()

        def install(callback: Any) -> None:
            try:
                barrier.wait(2.0)
                rt.set_log_callback(callback)
            except _BROAD_ERRORS as exc:
                with lock:
                    errors.append(exc)

        def callback_a(record: LogRecord) -> None:
            with lock:
                seen_a.append(record)

        def callback_b(record: LogRecord) -> None:
            with lock:
                seen_b.append(record)

        first = threading.Thread(
            target=install, args=(callback_a,), daemon=True
        )
        second = threading.Thread(
            target=install, args=(callback_b,), daemon=True
        )
        first.start()
        second.start()
        first.join(2.0)
        second.join(2.0)
        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(errors, [])

        rt.create_session({"profile": PROFILE})
        with lock:
            count_a = len(seen_a)
            count_b = len(seen_b)
        self.assertGreater(count_a + count_b, 0)
        self.assertTrue((count_a > 0) != (count_b > 0))


class AsyncLoggingTestCase(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    async def test_async_set_and_unregister_log_callback(self) -> None:
        rt = AsyncRuntime({})
        try:
            await rt.register_provider_bridge({"id": "script"})
            records: list[LogRecord] = []
            await rt.set_log_callback(lambda record: records.append(record))
            await rt.create_session({"profile": PROFILE})
            self.assertTrue(records)
            await rt.set_log_callback(None)
            count_after = len(records)
            await rt.create_session({"profile": PROFILE})
            self.assertEqual(len(records), count_after)
        finally:
            await rt.shutdown()


if __name__ == "__main__":
    unittest.main()
