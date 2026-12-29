"""Step 4 tests: Python handler tools, cancellation, and bounded executors."""

from __future__ import annotations

import asyncio
import json
import threading
import time
import unittest
from typing import Any
from unittest import mock

import helpers
from axiom_agent import (
    AsyncRuntime,
    AxiomError,
    ControlledSession,
    Runtime,
)
from axiom_agent import _native as native
from helpers import ECHO_SPEC, emit_with_retry

_BROAD_ERRORS = (BaseException,)


def _profile(
    tools: list[str] | None = None, **extra: Any
) -> dict[str, Any]:
    profile: dict[str, Any] = {
        "provider_id": "script",
        "model": "fixture",
        "tools": [] if tools is None else tools,
    }
    profile.update(extra)
    return profile


def _emit_text(rt: Runtime, request_id: int, text: str) -> None:
    emit_with_retry(rt, request_id, {"type": "text_delta", "delta": text})
    emit_with_retry(
        rt,
        request_id,
        {"type": "usage", "usage": {"input_tokens": 1, "output_tokens": 1}},
    )
    emit_with_retry(rt, request_id, {"type": "finish", "reason": "stop"})
    rt.provider_complete(request_id)


def _emit_calls(
    rt: Runtime,
    request_id: int,
    calls: list[tuple[str, dict[str, Any]]],
) -> None:
    for index, (name, arguments) in enumerate(calls):
        emit_with_retry(
            rt,
            request_id,
            {
                "type": "tool_call_delta",
                "index": index,
                "id": f"call_{index + 1}",
                "name": name,
                "arguments_delta": json.dumps(arguments, separators=(",", ":")),
            },
        )
    emit_with_retry(
        rt,
        request_id,
        {"type": "usage", "usage": {"input_tokens": 2, "output_tokens": 1}},
    )
    emit_with_retry(rt, request_id, {"type": "finish", "reason": "tool_calls"})
    rt.provider_complete(request_id)


async def _emit_with_retry_async(
    rt: AsyncRuntime, request_id: int, chunk: dict[str, Any]
) -> None:
    while True:
        try:
            await rt.provider_emit(request_id, chunk)
            return
        except AxiomError as exc:
            if exc.code == "invalid_state" and exc.message == "provider_queue_full":
                await asyncio.sleep(0.001)
                continue
            raise


async def _emit_text_async(
    rt: AsyncRuntime, request_id: int, text: str
) -> None:
    await _emit_with_retry_async(
        rt, request_id, {"type": "text_delta", "delta": text}
    )
    await _emit_with_retry_async(
        rt,
        request_id,
        {"type": "usage", "usage": {"input_tokens": 1, "output_tokens": 1}},
    )
    await _emit_with_retry_async(
        rt, request_id, {"type": "finish", "reason": "stop"}
    )
    await rt.provider_complete(request_id)


async def _emit_calls_async(
    rt: AsyncRuntime,
    request_id: int,
    calls: list[tuple[str, dict[str, Any]]],
) -> None:
    for index, (name, arguments) in enumerate(calls):
        await _emit_with_retry_async(
            rt,
            request_id,
            {
                "type": "tool_call_delta",
                "index": index,
                "id": f"call_{index + 1}",
                "name": name,
                "arguments_delta": json.dumps(
                    arguments, separators=(",", ":")
                ),
            },
        )
    await _emit_with_retry_async(
        rt,
        request_id,
        {"type": "usage", "usage": {"input_tokens": 2, "output_tokens": 1}},
    )
    await _emit_with_retry_async(
        rt, request_id, {"type": "finish", "reason": "tool_calls"}
    )
    await rt.provider_complete(request_id)


class _SyncScript:
    """Scripted provider bridge driver for synchronous controlled sessions."""

    def __init__(
        self,
        rt: Runtime,
        responder: Any,
    ) -> None:
        self.rt = rt
        self.responder = responder
        self.events: list[dict[str, Any]] = []
        self.errors: list[BaseException] = []
        self.requests = 0

    def listener(self, event: dict[str, Any]) -> None:
        self.events.append(event)
        if event["type"] != "provider.request":
            return
        self.requests += 1
        request_id = int(event["data"]["request_id"])
        try:
            self.responder(self.rt, request_id, self.requests, event)
        except _BROAD_ERRORS as exc:  # recorded and asserted by the test
            self.errors.append(exc)


class _AsyncScript:
    """Scripted provider bridge driver for asyncio controlled sessions."""

    def __init__(self, rt: AsyncRuntime, responder: Any) -> None:
        self.rt = rt
        self.responder = responder
        self.events: list[dict[str, Any]] = []
        self.errors: list[BaseException] = []
        self.requests = 0
        self.tasks: set[asyncio.Task[None]] = set()

    def listener(self, event: dict[str, Any]) -> None:
        self.events.append(event)
        if event["type"] != "provider.request":
            return
        self.requests += 1
        request_id = int(event["data"]["request_id"])
        task = asyncio.create_task(self._drive(request_id, self.requests, event))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _drive(
        self, request_id: int, number: int, event: dict[str, Any]
    ) -> None:
        try:
            await self.responder(self.rt, request_id, number, event)
        except _BROAD_ERRORS as exc:  # recorded and asserted by the test
            self.errors.append(exc)

    async def drain(self) -> None:
        if self.tasks:
            await asyncio.gather(*list(self.tasks), return_exceptions=True)


class SyncHandlerTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    def _runtime(self) -> Runtime:
        rt = Runtime({})
        self.addCleanup(self._safe_shutdown, rt)
        rt.register_provider_bridge({"id": "script"})
        return rt

    def _session(
        self, rt: Runtime, profile: dict[str, Any]
    ) -> ControlledSession:
        session = rt.create_controlled_session({"profile": profile})
        self.addCleanup(self._safe_close, session)
        return session

    @staticmethod
    def _safe_shutdown(rt: Runtime) -> None:
        try:
            rt.shutdown()
        except AxiomError:
            pass

    @staticmethod
    def _safe_close(session: ControlledSession) -> None:
        try:
            session.close()
        except AxiomError:
            pass

    def _run_single_tool(
        self,
        handler: Any,
        *,
        final_text: str = "done",
        progress_deltas: list[str] | None = None,
    ) -> tuple[Any, list[dict[str, Any]]]:
        rt = self._runtime()
        rt.register_tool(ECHO_SPEC, handler)
        session = self._session(rt, _profile(["echo"]))

        def respond(
            runtime: Runtime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                _emit_calls(runtime, request_id, [("echo", {"text": "hi"})])
            else:
                _emit_text(runtime, request_id, final_text)

        script = _SyncScript(rt, respond)
        session.on_event(script.listener)
        outcome = session.run({"text": "go"})
        self.assertEqual(script.errors, [])
        return outcome, script.events

    def test_success_none_exception_and_unserializable_results(self) -> None:
        cases: list[tuple[str, Any, bool, Any]] = [
            ("value", "echoed", False, "echoed"),
            ("none", None, False, None),
        ]
        for label, result, is_error, expected in cases:
            with self.subTest(label=label):
                def handler(
                    arguments: dict[str, Any],
                    context: Any,
                    value: Any = result,
                ) -> Any:
                    self.assertEqual(arguments, {"text": "hi"})
                    self.assertGreater(context.session_id, 0)
                    self.assertGreater(context.turn_id, 0)
                    self.assertGreater(context.invocation_id, 0)
                    self.assertEqual(context.tool_call_id, "call_1")
                    return value

                outcome, events = self._run_single_tool(handler)
                self.assertEqual(outcome["status"], "completed")
                self.assertEqual(
                    outcome["final_message"]["content"][0]["text"], "done"
                )
                invocation = [
                    e for e in events if e["type"] == "tool.invocation_requested"
                ]
                self.assertEqual(len(invocation), 1)
                self.assertEqual(invocation[0]["data"]["tool_name"], "echo")
                completed = [
                    e for e in events if e["type"] == "tool.completed"
                ]
                self.assertEqual(len(completed), 1)
                self.assertEqual(completed[0]["data"]["is_error"], is_error)
                self.assertEqual(completed[0]["data"]["result"], expected)

        failures: list[tuple[str, Any]] = [
            ("exception", RuntimeError("SECRET-TOOL-FAILURE")),
            ("nan", float("nan")),
            ("object", {"nested": object()}),
        ]
        for label, result in failures:
            with self.subTest(label=label):
                def failing_handler(
                    arguments: dict[str, Any],
                    context: Any,
                    value: Any = result,
                ) -> Any:
                    _ = (arguments, context)
                    if isinstance(value, BaseException):
                        raise value
                    return value

                outcome, events = self._run_single_tool(failing_handler)
                self.assertEqual(outcome["status"], "completed")
                completed = [
                    e for e in events if e["type"] == "tool.completed"
                ]
                self.assertEqual(len(completed), 1)
                data = completed[0]["data"]
                self.assertTrue(data["is_error"])
                self.assertEqual(
                    data["error"],
                    {
                        "code": "internal",
                        "message": "tool handler failed",
                    },
                )
                self.assertNotIn(
                    "SECRET-TOOL-FAILURE", json.dumps(events)
                )

    def test_progress_precedes_single_completed_event(self) -> None:
        progress_events: list[dict[str, Any]] = []

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            context.progress("p1")
            context.progress("p2")
            progress_events.append(
                {"invocation": context.invocation_id, "args": arguments}
            )
            return arguments["text"]

        outcome, events = self._run_single_tool(handler)
        self.assertEqual(outcome["status"], "completed")
        completed = [e for e in events if e["type"] == "tool.completed"]
        progress = [e for e in events if e["type"] == "tool.progress"]
        self.assertEqual(len(completed), 1)
        self.assertEqual([p["data"]["delta"] for p in progress], ["p1", "p2"])
        self.assertTrue(all(p["seq"] < completed[0]["seq"] for p in progress))
        self.assertTrue(
            all(
                p["data"]["invocation_id"]
                == completed[0]["data"]["invocation_id"]
                for p in progress
            )
        )
        self.assertEqual(len(progress_events), 1)

    def test_parallel_tool_concurrency_runs_multiple_workers(self) -> None:
        rt = self._runtime()
        started = 0
        lock = threading.Lock()
        both_started = threading.Event()

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            nonlocal started
            self.assertEqual(context.cancelled.is_set(), False)
            with lock:
                started += 1
                if started == 2:
                    both_started.set()
            if not both_started.wait(3.0):
                raise RuntimeError("handlers did not run in parallel")
            return arguments["text"]

        rt.register_tool(ECHO_SPEC, handler)
        session = self._session(rt, _profile(["echo"], tool_concurrency=2))

        def respond(
            runtime: Runtime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                _emit_calls(
                    runtime,
                    request_id,
                    [("echo", {"text": "a"}), ("echo", {"text": "b"})],
                )
            else:
                _emit_text(runtime, request_id, "done")

        script = _SyncScript(rt, respond)
        session.on_event(script.listener)
        outcome = session.run({"text": "go"})
        self.assertEqual(script.errors, [])
        self.assertEqual(outcome["status"], "completed")
        completed = [
            e for e in script.events if e["type"] == "tool.completed"
        ]
        self.assertEqual(len(completed), 2)
        self.assertEqual(
            sorted(e["data"]["result"] for e in completed), ["a", "b"]
        )
        self.assertTrue(all(e["data"]["is_error"] is False for e in completed))

    def test_full_handler_queue_pauses_pump_without_dropping_events(self) -> None:
        rt = self._runtime()
        gate = threading.Event()
        self.addCleanup(gate.set)
        started = 0
        four_started = threading.Event()
        lock = threading.Lock()

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            nonlocal started
            _ = context
            with lock:
                started += 1
                if started == 4:
                    four_started.set()
            if not gate.wait(5.0):
                raise RuntimeError("gate was never released")
            return arguments["text"]

        rt.register_tool(ECHO_SPEC, handler)
        session = self._session(rt, _profile(["echo"], tool_concurrency=70))
        calls = [("echo", {"text": f"v{i}"}) for i in range(70)]

        def respond(
            runtime: Runtime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                _emit_calls(runtime, request_id, calls)
            else:
                _emit_text(runtime, request_id, "done")

        script = _SyncScript(rt, respond)
        session.on_event(script.listener)
        outcome_holder: list[Any] = []

        def runner() -> None:
            outcome_holder.append(session.run({"text": "go"}))

        thread = threading.Thread(target=runner, daemon=True)
        thread.start()
        self.assertTrue(four_started.wait(5.0))
        time.sleep(0.15)
        self.assertTrue(thread.is_alive())
        gate.set()
        thread.join(10.0)
        self.assertFalse(thread.is_alive())
        self.assertEqual(script.errors, [])
        self.assertEqual(outcome_holder[0]["status"], "completed")
        completed = [
            e for e in script.events if e["type"] == "tool.completed"
        ]
        self.assertEqual(len(completed), 70)
        self.assertEqual(started, 70)
        self.assertTrue(all(e["data"]["is_error"] is False for e in completed))

    def test_cancel_invocation_signals_context_and_ignores_late_result(self) -> None:
        rt = self._runtime()
        started = threading.Event()
        cancelled_seen = threading.Event()

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = arguments
            started.set()
            if not context.cancelled.wait(5.0):
                raise RuntimeError("cancellation was not delivered")
            cancelled_seen.set()
            return "late"

        rt.register_tool(ECHO_SPEC, handler)
        session = self._session(rt, _profile(["echo"]))
        terminal = threading.Event()
        invocation_holder: list[int] = []

        def respond(
            runtime: Runtime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                _emit_calls(runtime, request_id, [("echo", {"text": "hi"})])
            else:
                _emit_text(runtime, request_id, "recovered")

        script = _SyncScript(rt, respond)

        def listener(event: dict[str, Any]) -> None:
            script.listener(event)
            if event["type"] == "tool.invocation_requested":
                invocation_holder.append(int(event["data"]["invocation_id"]))
            if event["type"] == "turn.completed":
                terminal.set()

        session.on_event(listener)
        session.submit({"text": "go"})
        self.assertTrue(started.wait(5.0))
        self.assertEqual(len(invocation_holder), 1)
        invocation_id = invocation_holder[0]
        order: list[str] = []

        def record_cancel(*_args: Any) -> None:
            order.append("listener")

        rt._core.add_cancel_listener(record_cancel)
        self.addCleanup(rt._core.remove_cancel_listener, record_cancel)
        original_cancel = native.cancel_invocation

        def spy_cancel(*args: Any) -> Any:
            order.append("native")
            return original_cancel(*args)

        with mock.patch.object(
            native, "cancel_invocation", side_effect=spy_cancel
        ):
            session.cancel_invocation(invocation_id)
        self.assertEqual(order, ["native", "listener"])
        self.assertTrue(cancelled_seen.wait(5.0))
        self.assertTrue(terminal.wait(5.0))
        time.sleep(0.1)
        self.assertEqual(script.errors, [])
        completed = [
            e
            for e in script.events
            if e["type"] == "tool.completed"
            and e["data"]["invocation_id"] == invocation_id
        ]
        self.assertEqual(len(completed), 1)
        self.assertTrue(completed[0]["data"]["is_error"])
        self.assertEqual(completed[0]["data"]["error"]["code"], "cancelled")
        terminal_event = next(
            e for e in script.events if e["type"] == "turn.completed"
        )
        self.assertEqual(
            terminal_event["data"]["final_message"]["content"][0]["text"],
            "recovered",
        )
        self.assertEqual(rt._core._cancelled_invocations, {})
        self.assertEqual(rt._core._cancelled_turns, set())

    def test_known_cancelled_invocation_does_not_start_handler(self) -> None:
        rt = self._runtime()
        calls: list[int] = []

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            calls.append(1)
            return "should-not-run"

        rt.register_tool(ECHO_SPEC, handler)
        session = self._session(rt, _profile(["echo"]))
        terminal = threading.Event()
        cancelled_events: list[dict[str, Any]] = []

        def respond(
            runtime: Runtime,
            request_id: int,
            _event_number: int,
            _event: dict[str, Any],
        ) -> None:
            _emit_calls(runtime, request_id, [("echo", {"text": "hi"})])

        script = _SyncScript(rt, respond)

        def listener(event: dict[str, Any]) -> None:
            script.listener(event)
            if event["type"] == "tool.invocation_requested":
                session.cancel(int(event["turn_id"]))
            if event["type"] == "turn.cancelled":
                cancelled_events.append(event)
                terminal.set()

        session.on_event(listener)
        session.submit({"text": "go"})
        self.assertTrue(terminal.wait(5.0))
        self.assertEqual(script.errors, [])
        self.assertEqual(calls, [])
        completed = [
            e for e in script.events if e["type"] == "tool.completed"
        ]
        self.assertEqual(len(completed), 1)
        self.assertTrue(completed[0]["data"]["is_error"])
        self.assertEqual(completed[0]["data"]["error"]["code"], "cancelled")
        self.assertEqual(len(cancelled_events), 1)

    def test_plain_stream_never_dispatches_handler(self) -> None:
        rt = self._runtime()
        calls: list[int] = []

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            calls.append(1)
            return "should-not-run"

        rt.register_tool(ECHO_SPEC, handler)
        session = rt.create_session({"profile": _profile(["echo"])})
        stream = session.events(0)
        self.addCleanup(stream.close)
        session.submit({"text": "go"})
        events: list[dict[str, Any]] = []
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            batch = stream.poll(200)
            if batch is None:
                continue
            for event in batch:
                events.append(event)
                if event["type"] == "provider.request":
                    request_id = int(event["data"]["request_id"])
                    messages = event["data"]["request"]["messages"]
                    if messages[-1]["role"] == "user":
                        _emit_calls(
                            rt, request_id, [("echo", {"text": "manual"})]
                        )
                    else:
                        _emit_text(rt, request_id, "plain-done")
                elif event["type"] == "tool.invocation_requested":
                    self.assertEqual(calls, [])
                    rt.complete_tool(
                        int(event["data"]["invocation_id"]),
                        {"is_error": False, "result": "manual-ok"},
                    )
                elif event["type"] == "turn.completed":
                    self.assertEqual(calls, [])
                    completed = [
                        e
                        for e in events
                        if e["type"] == "tool.completed"
                    ]
                    self.assertEqual(len(completed), 1)
                    self.assertEqual(
                        completed[0]["data"]["result"], "manual-ok"
                    )
                    return
        self.fail("plain session did not complete the turn")

    def test_duplicate_sequence_delivers_to_listener_not_dispatch(self) -> None:
        rt = self._runtime()
        rt.register_tool(ECHO_SPEC, lambda arguments, context: arguments["text"])
        session = self._session(rt, _profile(["echo"]))
        seen: list[dict[str, Any]] = []
        handler_started = threading.Event()
        wrapped = rt._core.get_handler("echo")
        assert wrapped is not None

        def tracked(arguments: dict[str, Any], context: Any) -> Any:
            handler_started.set()
            return wrapped(arguments, context)

        rt._core.set_handler("echo", tracked)
        session.on_event(seen.append)
        synthetic = {
            "schema_version": 2,
            "seq": 99_999,
            "session_id": session.id,
            "turn_id": 1,
            "ts_ms": 0,
            "type": "tool.invocation_requested",
            "data": {
                "invocation_id": 99_999,
                "tool_call_id": "call_x",
                "tool_name": "echo",
                "arguments": {"text": "dup"},
            },
        }
        session._dispatch(synthetic)
        self.assertTrue(handler_started.wait(5.0))
        session._dispatch(dict(synthetic))
        time.sleep(0.05)
        duplicates = [e for e in seen if e["seq"] == 99_999]
        self.assertEqual(len(duplicates), 2)
        self.assertEqual(duplicates[0]["type"], "tool.invocation_requested")

    def test_blocked_handler_does_not_block_runtime_shutdown(self) -> None:
        rt = self._runtime()
        gate = threading.Event()
        self.addCleanup(gate.set)
        started = threading.Event()
        finished = threading.Event()

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            started.set()
            gate.wait(5.0)
            finished.set()
            return "late"

        rt.register_tool(ECHO_SPEC, handler)
        session = self._session(rt, _profile(["echo"]))

        def respond(
            runtime: Runtime,
            request_id: int,
            _event_number: int,
            _event: dict[str, Any],
        ) -> None:
            _emit_calls(runtime, request_id, [("echo", {"text": "hi"})])

        script = _SyncScript(rt, respond)
        session.on_event(script.listener)
        session.submit({"text": "go"})
        self.assertTrue(started.wait(5.0))
        results: list[BaseException] = []

        def shutdown() -> None:
            try:
                rt.shutdown()
            except _BROAD_ERRORS as exc:  # asserted below
                results.append(exc)

        thread = threading.Thread(target=shutdown, daemon=True)
        thread.start()
        thread.join(3.0)
        alive = thread.is_alive()
        gate.set()
        thread.join(3.0)
        self.assertFalse(alive, "shutdown blocked waiting for user handler")
        self.assertFalse(thread.is_alive())
        self.assertEqual(results, [])
        self.assertTrue(finished.wait(3.0))
        self.assertEqual(script.errors, [])

    def test_register_tool_installs_handler_before_native_call(self) -> None:
        rt = self._runtime()

        def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return arguments["text"]

        seen: list[Any] = []
        real = native.register_tool

        def spy(lib: Any, runtime: Any, spec_json: bytes) -> None:
            seen.append(rt._core.get_handler("echo"))
            real(lib, runtime, spec_json)

        with mock.patch.object(native, "register_tool", spy):
            rt.register_tool(ECHO_SPEC, handler)
        self.assertEqual(seen, [handler])

    def test_register_tool_restores_handler_on_native_failure(self) -> None:
        rt = self._runtime()

        def first(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return "first"

        def second(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return "second"

        rt.register_tool(ECHO_SPEC, first)
        with self.assertRaises(AxiomError) as ctx:
            rt.register_tool(ECHO_SPEC, second)
        self.assertEqual(ctx.exception.code, "invalid_argument")
        self.assertIs(rt._core.get_handler("echo"), first)

    def test_register_action_restores_handler_on_native_failure(self) -> None:
        rt = self._runtime()

        def first(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return "first"

        def second(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return "second"

        rt.register_tool(ECHO_SPEC, first)
        with self.assertRaises(AxiomError) as ctx:
            rt.register_action({"tool": ECHO_SPEC, "risk": "read"}, second)
        self.assertEqual(ctx.exception.code, "invalid_argument")
        self.assertIs(rt._core.get_handler("echo"), first)


class AsyncHandlerTestCase(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    async def _runtime(self) -> AsyncRuntime:
        rt = AsyncRuntime({})
        self.addAsyncCleanup(self._safe_shutdown, rt)
        await rt.register_provider_bridge({"id": "script"})
        return rt

    async def _session(
        self, rt: AsyncRuntime, profile: dict[str, Any]
    ) -> Any:
        session = await rt.create_controlled_session({"profile": profile})
        self.addAsyncCleanup(self._safe_close, session)
        return session

    @staticmethod
    async def _safe_shutdown(rt: AsyncRuntime) -> None:
        try:
            await rt.shutdown()
        except AxiomError:
            pass

    @staticmethod
    async def _safe_close(session: Any) -> None:
        try:
            await session.close()
        except AxiomError:
            pass

    @staticmethod
    async def _safe_stream_close(stream: Any) -> None:
        try:
            await stream.aclose()
        except AxiomError:
            pass

    async def _run_single_tool(
        self,
        handler: Any,
        *,
        final_text: str = "done",
    ) -> tuple[Any, list[dict[str, Any]]]:
        rt = await self._runtime()
        await rt.register_tool(ECHO_SPEC, handler)
        session = await self._session(rt, _profile(["echo"]))

        async def respond(
            runtime: AsyncRuntime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                await _emit_calls_async(
                    runtime, request_id, [("echo", {"text": "hi"})]
                )
            else:
                await _emit_text_async(runtime, request_id, final_text)

        script = _AsyncScript(rt, respond)
        session.on_event(script.listener)
        outcome = await asyncio.wait_for(session.run({"text": "go"}), 5.0)
        await script.drain()
        self.assertEqual(script.errors, [])
        return outcome, script.events

    async def test_success_none_exception_and_unserializable_results(self) -> None:
        async def ok_handler(arguments: dict[str, Any], context: Any) -> Any:
            self.assertEqual(arguments, {"text": "hi"})
            self.assertIsInstance(context.cancelled, asyncio.Event)
            self.assertFalse(context.cancelled.is_set())
            await context.progress("step")
            return "echoed"

        outcome, events = await self._run_single_tool(ok_handler)
        self.assertEqual(outcome["status"], "completed")
        completed = [e for e in events if e["type"] == "tool.completed"]
        self.assertEqual(len(completed), 1)
        self.assertFalse(completed[0]["data"]["is_error"])
        self.assertEqual(completed[0]["data"]["result"], "echoed")
        invocation = [
            e for e in events if e["type"] == "tool.invocation_requested"
        ]
        self.assertEqual(invocation[0]["data"]["tool_name"], "echo")

        async def none_handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return None

        outcome, events = await self._run_single_tool(none_handler)
        completed = [e for e in events if e["type"] == "tool.completed"]
        self.assertFalse(completed[0]["data"]["is_error"])
        self.assertIsNone(completed[0]["data"]["result"])

        async def bad_handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            raise RuntimeError("SECRET-ASYNC-FAILURE")

        outcome, events = await self._run_single_tool(bad_handler)
        self.assertEqual(outcome["status"], "completed")
        completed = [e for e in events if e["type"] == "tool.completed"]
        self.assertEqual(
            completed[0]["data"],
            {
                "invocation_id": completed[0]["data"]["invocation_id"],
                "tool_call_id": "call_1",
                "is_error": True,
                "error": {
                    "code": "internal",
                    "message": "tool handler failed",
                },
            },
        )
        self.assertNotIn("SECRET-ASYNC-FAILURE", json.dumps(events))

        async def nan_handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return float("inf")

        outcome, events = await self._run_single_tool(nan_handler)
        completed = [e for e in events if e["type"] == "tool.completed"]
        self.assertTrue(completed[0]["data"]["is_error"])
        self.assertEqual(
            completed[0]["data"]["error"]["message"], "tool handler failed"
        )

    async def test_progress_precedes_completed_and_async_concurrency(self) -> None:
        rt = await self._runtime()
        started = 0
        both_started = asyncio.Event()

        async def handler(arguments: dict[str, Any], context: Any) -> Any:
            nonlocal started
            await context.progress("a")
            await context.progress("b")
            started += 1
            if started == 2:
                both_started.set()
            try:
                await asyncio.wait_for(both_started.wait(), 3.0)
            except TimeoutError as exc:
                raise RuntimeError("not parallel") from exc
            return arguments["text"]

        await rt.register_tool(ECHO_SPEC, handler)
        session = await self._session(
            rt, _profile(["echo"], tool_concurrency=2)
        )

        async def respond(
            runtime: AsyncRuntime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                await _emit_calls_async(
                    runtime,
                    request_id,
                    [("echo", {"text": "a"}), ("echo", {"text": "b"})],
                )
            else:
                await _emit_text_async(runtime, request_id, "done")

        script = _AsyncScript(rt, respond)
        session.on_event(script.listener)
        outcome = await asyncio.wait_for(session.run({"text": "go"}), 8.0)
        await script.drain()
        self.assertEqual(script.errors, [])
        self.assertEqual(outcome["status"], "completed")
        completed = [
            e for e in script.events if e["type"] == "tool.completed"
        ]
        self.assertEqual(len(completed), 2)
        self.assertEqual(
            sorted(e["data"]["result"] for e in completed), ["a", "b"]
        )
        progress = [e for e in script.events if e["type"] == "tool.progress"]
        self.assertEqual(len(progress), 4)
        for call in completed:
            call_progress = [
                e
                for e in progress
                if e["data"]["invocation_id"] == call["data"]["invocation_id"]
            ]
            self.assertEqual(len(call_progress), 2)
            self.assertTrue(all(e["seq"] < call["seq"] for e in call_progress))

    async def test_full_handler_queue_pauses_pump_without_dropping_events(self) -> None:
        rt = await self._runtime()
        gate = asyncio.Event()
        started = 0
        four_started = asyncio.Event()

        async def handler(arguments: dict[str, Any], context: Any) -> Any:
            nonlocal started
            _ = context
            started += 1
            if started == 4:
                four_started.set()
            await asyncio.wait_for(gate.wait(), 10.0)
            return arguments["text"]

        await rt.register_tool(ECHO_SPEC, handler)
        session = await self._session(
            rt, _profile(["echo"], tool_concurrency=70)
        )
        calls = [("echo", {"text": f"v{i}"}) for i in range(70)]

        async def respond(
            runtime: AsyncRuntime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                await _emit_calls_async(runtime, request_id, calls)
            else:
                await _emit_text_async(runtime, request_id, "done")

        script = _AsyncScript(rt, respond)
        session.on_event(script.listener)
        run_task = asyncio.create_task(session.run({"text": "go"}))
        try:
            await asyncio.wait_for(four_started.wait(), 5.0)
            await asyncio.sleep(0.15)
            self.assertFalse(run_task.done())
            gate.set()
            outcome = await asyncio.wait_for(run_task, 15.0)
        finally:
            gate.set()
            if not run_task.done():
                run_task.cancel()
                try:
                    await run_task
                except (asyncio.CancelledError, AxiomError):
                    pass
        await script.drain()
        self.assertEqual(script.errors, [])
        self.assertEqual(outcome["status"], "completed")
        completed = [
            e for e in script.events if e["type"] == "tool.completed"
        ]
        self.assertEqual(len(completed), 70)
        self.assertEqual(started, 70)
        self.assertTrue(all(e["data"]["is_error"] is False for e in completed))

    async def test_cancel_invocation_signals_async_context_and_ignores_late_result(self) -> None:
        rt = await self._runtime()
        started = asyncio.Event()
        cancelled_seen = asyncio.Event()

        async def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = arguments
            started.set()
            await asyncio.wait_for(context.cancelled.wait(), 5.0)
            cancelled_seen.set()
            return "late"

        await rt.register_tool(ECHO_SPEC, handler)
        session = await self._session(rt, _profile(["echo"]))
        terminal = asyncio.Event()
        invocation_holder: list[int] = []

        async def respond(
            runtime: AsyncRuntime,
            request_id: int,
            number: int,
            _event: dict[str, Any],
        ) -> None:
            if number == 1:
                await _emit_calls_async(
                    runtime, request_id, [("echo", {"text": "hi"})]
                )
            else:
                await _emit_text_async(runtime, request_id, "recovered")

        script = _AsyncScript(rt, respond)

        def listener(event: dict[str, Any]) -> None:
            script.listener(event)
            if event["type"] == "tool.invocation_requested":
                invocation_holder.append(int(event["data"]["invocation_id"]))
            if event["type"] == "turn.completed":
                terminal.set()

        session.on_event(listener)
        await session.submit({"text": "go"})
        await asyncio.wait_for(started.wait(), 5.0)
        invocation_id = invocation_holder[0]
        await session.cancel_invocation(invocation_id)
        await asyncio.wait_for(cancelled_seen.wait(), 5.0)
        await asyncio.wait_for(terminal.wait(), 5.0)
        await asyncio.sleep(0.05)
        await script.drain()
        self.assertEqual(script.errors, [])
        completed = [
            e
            for e in script.events
            if e["type"] == "tool.completed"
            and e["data"]["invocation_id"] == invocation_id
        ]
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["data"]["error"]["code"], "cancelled")
        terminal_event = next(
            e for e in script.events if e["type"] == "turn.completed"
        )
        self.assertEqual(
            terminal_event["data"]["final_message"]["content"][0]["text"],
            "recovered",
        )
        self.assertEqual(rt._core._cancelled_invocations, {})
        self.assertEqual(rt._core._cancelled_turns, set())

    async def test_async_handler_stream_cancel_revokes_pending_tool(self) -> None:
        rt = await self._runtime()
        calls: list[int] = []

        async def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            calls.append(1)
            return "should-not-run"

        await rt.register_tool(ECHO_SPEC, handler)
        session = await rt.create_session({"profile": _profile(["echo"])})
        stream = session.events(0)
        self.addAsyncCleanup(self._safe_stream_close, stream)
        await session.submit({"text": "go"})
        events: list[dict[str, Any]] = []
        while True:
            event = await asyncio.wait_for(stream.__anext__(), 5.0)
            events.append(event)
            if event["type"] == "provider.request":
                request_id = int(event["data"]["request_id"])
                messages = event["data"]["request"]["messages"]
                if messages[-1]["role"] == "user":
                    await _emit_calls_async(
                        rt, request_id, [("echo", {"text": "manual"})]
                    )
                else:
                    await _emit_text_async(rt, request_id, "plain-done")
            elif event["type"] == "tool.invocation_requested":
                self.assertEqual(calls, [])
                await rt.complete_tool(
                    int(event["data"]["invocation_id"]),
                    {"is_error": False, "result": "manual-ok"},
                )
            elif event["type"] == "turn.completed":
                self.assertEqual(calls, [])
                completed = [
                    e for e in events if e["type"] == "tool.completed"
                ]
                self.assertEqual(len(completed), 1)
                self.assertEqual(
                    completed[0]["data"]["result"], "manual-ok"
                )
                return

    async def test_duplicate_sequence_delivers_to_listener_not_dispatch(self) -> None:
        rt = await self._runtime()

        async def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = context
            started.set()
            return arguments["text"]

        started = asyncio.Event()
        await rt.register_tool(ECHO_SPEC, handler)
        session = await self._session(rt, _profile(["echo"]))
        seen: list[dict[str, Any]] = []
        session.on_event(seen.append)
        synthetic = {
            "schema_version": 2,
            "seq": 99_999,
            "session_id": session.id,
            "turn_id": 1,
            "ts_ms": 0,
            "type": "tool.invocation_requested",
            "data": {
                "invocation_id": 99_999,
                "tool_call_id": "call_x",
                "tool_name": "echo",
                "arguments": {"text": "dup"},
            },
        }
        await session._dispatch_async(synthetic)
        await asyncio.wait_for(started.wait(), 5.0)
        await session._dispatch_async(dict(synthetic))
        await asyncio.sleep(0.05)
        duplicates = [e for e in seen if e["seq"] == 99_999]
        self.assertEqual(len(duplicates), 2)
        self.assertEqual(duplicates[0]["type"], "tool.invocation_requested")

    async def test_blocked_handler_does_not_block_runtime_shutdown(self) -> None:
        rt = await self._runtime()
        gate = asyncio.Event()
        started = asyncio.Event()

        async def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            started.set()
            await gate.wait()
            return "late"

        await rt.register_tool(ECHO_SPEC, handler)
        session = await self._session(rt, _profile(["echo"]))

        async def respond(
            runtime: AsyncRuntime,
            request_id: int,
            _event_number: int,
            _event: dict[str, Any],
        ) -> None:
            await _emit_calls_async(
                runtime, request_id, [("echo", {"text": "hi"})]
            )

        script = _AsyncScript(rt, respond)
        session.on_event(script.listener)
        await session.submit({"text": "go"})
        await asyncio.wait_for(started.wait(), 5.0)
        shutdown_task = asyncio.create_task(rt.shutdown())
        try:
            await asyncio.wait_for(asyncio.shield(shutdown_task), 3.0)
        finally:
            gate.set()
        await asyncio.wait_for(shutdown_task, 5.0)
        self.assertEqual(script.errors, [])

    async def test_async_register_tool_sets_handler_before_native_call(
        self,
    ) -> None:
        rt = await self._runtime()

        async def handler(arguments: dict[str, Any], context: Any) -> Any:
            _ = (arguments, context)
            return arguments["text"]

        entered = threading.Event()
        release = threading.Event()
        real = native.register_tool

        def spy(lib: Any, runtime: Any, spec_json: bytes) -> None:
            entered.set()
            release.wait(5.0)
            real(lib, runtime, spec_json)

        with mock.patch.object(native, "register_tool", spy):
            task = asyncio.create_task(rt.register_tool(ECHO_SPEC, handler))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5.0))
                self.assertIs(rt._core.get_handler("echo"), handler)
            finally:
                release.set()
                await task


if __name__ == "__main__":
    unittest.main()
