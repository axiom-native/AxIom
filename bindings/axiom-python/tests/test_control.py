"""Step 5 tests: ControlledSession, approvals, shared hooks, and child pumps."""

from __future__ import annotations

import asyncio
import inspect
import json
import threading
import time
import unittest
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any

import helpers
from axiom_agent import (
    AsyncControlledSession,
    AsyncControlOptions,
    AsyncRuntime,
    AxiomError,
    ControlledSession,
    ControlOptions,
    Runtime,
)
from helpers import ECHO_SPEC, emit_with_retry

_BROAD_ERRORS = (BaseException,)

PROFILE: dict[str, Any] = {
    "provider_id": "script",
    "model": "fixture",
    "tools": [],
}


def _profile(tools: list[str] | None = None) -> dict[str, Any]:
    profile = dict(PROFILE)
    profile["tools"] = [] if tools is None else tools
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


class _CountingExecutor(ThreadPoolExecutor):
    def __init__(self, max_workers: int) -> None:
        super().__init__(max_workers=max_workers)
        self.submissions = 0

    def submit(
        self, fn: Any, /, *args: Any, **kwargs: Any
    ) -> Future[Any]:
        self.submissions += 1
        return super().submit(fn, *args, **kwargs)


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
                "arguments_delta": json.dumps(arguments, separators=(",", ":")),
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


def _last_role(event: dict[str, Any]) -> str:
    messages = event["data"]["request"]["messages"]
    if not messages:
        return ""
    role = messages[-1].get("role")
    return "" if role is None else str(role)


class _SyncDriver:
    def __init__(
        self,
        rt: Runtime,
        responder: Callable[[_SyncDriver, int, int, dict[str, Any]], None],
    ) -> None:
        self.rt = rt
        self.responder = responder
        self.requests = 0
        self.events: list[dict[str, Any]] = []
        self.errors: list[BaseException] = []
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)

    def listener(self, event: dict[str, Any]) -> None:
        with self._cond:
            self.events.append(event)
            self._cond.notify_all()
        if event["type"] != "provider.request":
            return
        with self._lock:
            self.requests += 1
            number = self.requests
        try:
            self.responder(
                self, event["data"]["request_id"], number, event
            )
        except _BROAD_ERRORS as exc:
            with self._cond:
                self.errors.append(exc)
                self._cond.notify_all()

    def wait_for(
        self, predicate: Callable[[], bool], timeout: float = 5.0
    ) -> None:
        deadline = time.monotonic() + timeout
        with self._cond:
            while not predicate():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError("timed out waiting for event")
                self._cond.wait(remaining)

    def snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.events)


class _AsyncDriver:
    def __init__(
        self,
        rt: AsyncRuntime,
        responder: Callable[
            [_AsyncDriver, int, int, dict[str, Any]], Any
        ],
    ) -> None:
        self.rt = rt
        self.responder = responder
        self.requests = 0
        self.events: list[dict[str, Any]] = []
        self.errors: list[BaseException] = []
        self._tasks: set[asyncio.Task[Any]] = set()
        self._lock = threading.Lock()

    def listener(self, event: dict[str, Any]) -> None:
        self.events.append(event)
        if event["type"] != "provider.request":
            return
        with self._lock:
            self.requests += 1
            number = self.requests
        task = asyncio.create_task(
            self._drive(event["data"]["request_id"], number, event)
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _drive(
        self, request_id: int, number: int, event: dict[str, Any]
    ) -> None:
        try:
            outcome = self.responder(self, request_id, number, event)
            if asyncio.iscoroutine(outcome):
                await outcome
        except _BROAD_ERRORS as exc:
            self.errors.append(exc)

    async def drain(self) -> None:
        while self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
            await asyncio.sleep(0)


def _replay_sync(runtime: Runtime, session_id: int) -> list[dict[str, Any]]:
    stream = runtime.session(session_id).events(0)
    events: list[dict[str, Any]] = []
    try:
        batch = stream.poll(200)
        if batch:
            events.extend(batch)
        while True:
            batch = stream.poll(0)
            if not batch:
                break
            events.extend(batch)
    finally:
        stream.close()
    return events


async def _replay_async(
    runtime: AsyncRuntime, session_id: int
) -> list[dict[str, Any]]:
    stream = runtime.session(session_id).events(0)
    events: list[dict[str, Any]] = []
    try:
        while True:
            try:
                event = await asyncio.wait_for(
                    stream.__anext__(), timeout=0.25
                )
            except (TimeoutError, StopAsyncIteration):
                break
            events.append(event)
    finally:
        await stream.aclose()
    return events


class ControlSyncTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    def _runtime(self) -> Runtime:
        rt = Runtime({})
        rt.register_provider_bridge({"id": "script"})
        self.addCleanup(self._safe_shutdown, rt)
        return rt

    @staticmethod
    def _safe_shutdown(rt: Runtime) -> None:
        try:
            rt.shutdown()
        except AxiomError:
            pass

    def _session(
        self,
        rt: Runtime,
        profile: dict[str, Any],
        options: ControlOptions | None = None,
    ) -> ControlledSession:
        session = rt.create_controlled_session(
            {"profile": profile}, options
        )
        self.addCleanup(self._safe_close, session)
        return session

    @staticmethod
    def _safe_close(session: ControlledSession) -> None:
        try:
            session.close()
        except AxiomError:
            pass

    def test_concurrent_first_calls_share_one_consumer(self) -> None:
        rt = self._runtime()
        handler_calls: list[dict[str, Any]] = []
        rt.register_tool(
            ECHO_SPEC,
            lambda args, _ctx: handler_calls.append(args) or args["text"],
        )
        session = self._session(rt, _profile(["echo"]))
        driver = _SyncDriver(
            rt, lambda d, rid, n, e: _emit_text(d.rt, rid, "done")
        )
        barrier = threading.Barrier(3)
        results: list[tuple[str, str, Any]] = []
        results_lock = threading.Lock()

        def worker(name: str, call: Callable[[], Any]) -> None:
            barrier.wait(5)
            try:
                value = call()
                entry: tuple[str, str, Any] = (name, "ok", value)
            except _BROAD_ERRORS as exc:
                entry = (name, "err", exc)
            with results_lock:
                results.append(entry)

        threads = [
            threading.Thread(
                target=worker,
                args=("on_event", lambda: session.on_event(driver.listener)),
            ),
            threading.Thread(
                target=worker,
                args=("submit", lambda: session.submit({"text": ""})),
            ),
            threading.Thread(
                target=worker,
                args=("run", lambda: session.run({"text": ""})),
            ),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
            self.assertFalse(thread.is_alive())
        self.assertEqual(len(results), 3)
        ok = [entry for entry in results if entry[1] == "ok"]
        self.assertEqual([entry[0] for entry in ok], ["on_event"])
        self.assertTrue(callable(ok[0][2]))
        errors = [entry[2] for entry in results if entry[1] == "err"]
        self.assertEqual(len(errors), 2)
        for error in errors:
            self.assertIsInstance(error, AxiomError)
            self.assertEqual(error.code, "invalid_argument")

        outcome = session.run({"text": "go"})
        self.assertEqual(outcome["status"], "completed")
        final = outcome["final_message"]
        self.assertEqual(final["content"][0]["text"], "done")
        self.assertEqual(driver.requests, 1)
        self.assertEqual(handler_calls, [])
        self.assertEqual(driver.errors, [])

    def test_new_and_open_close_lifecycle(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        session.close()
        session.close()
        self.assertEqual(session.export_messages(), [])
        session.set_context({"note": "kept"})
        with self.assertRaises(AxiomError) as ctx:
            session.cancel(99)
        self.assertEqual(ctx.exception.code, "not_found")
        for call in (
            lambda: session.on_event(lambda event: None),
            lambda: session.submit({"text": "go"}),
            lambda: session.run({"text": "go"}),
        ):
            with self.assertRaises(AxiomError) as cm:
                call()
            self.assertEqual(cm.exception.code, "invalid_state")

        opened = self._session(rt, _profile())
        opened.on_event(lambda event: None)
        opened.close()
        self.assertEqual(opened.export_messages(), [])
        for call in (
            lambda: opened.on_event(lambda event: None),
            lambda: opened.submit({"text": "go"}),
            lambda: opened.run({"text": "go"}),
        ):
            with self.assertRaises(AxiomError) as cm:
                call()
            self.assertEqual(cm.exception.code, "invalid_state")

    def test_read_action_auto_allowed_without_approval(self) -> None:
        rt = self._runtime()
        calls: list[dict[str, Any]] = []
        approvals: list[Any] = []
        rt.register_action(
            {"tool": ECHO_SPEC, "title": "Echo file", "risk": "read"},
            lambda args, _ctx: calls.append(args) or args["text"],
        )

        def responder(d: _SyncDriver, rid: int, n: int, e: Any) -> None:
            if n == 1:
                _emit_calls(d.rt, rid, [("echo", {"text": "hi"})])
            else:
                _emit_text(d.rt, rid, "done")

        session = self._session(
            rt,
            _profile(["echo"]),
            ControlOptions(approval=lambda req: approvals.append(req) or True),
        )
        driver = _SyncDriver(rt, responder)
        session.on_event(driver.listener)
        outcome = session.run({"text": "go"})
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(
            outcome["final_message"]["content"][0]["text"], "done"
        )
        self.assertEqual(calls, [{"text": "hi"}])
        self.assertEqual(approvals, [])
        events = driver.snapshot()
        hook_events = [e for e in events if e["type"] == "hook.request"]
        self.assertEqual(len(hook_events), 1)
        self.assertEqual(driver.errors, [])

    def test_write_action_approval_allow_deny_and_failure(self) -> None:
        def execute_case(
            approval: Any,
            *,
            expected_error: str | None,
            expected_calls: int,
        ) -> tuple[list[dict[str, Any]], list[Any]]:
            rt = self._runtime()
            calls: list[dict[str, Any]] = []
            approvals: list[Any] = []
            rt.register_action(
                {"tool": ECHO_SPEC, "title": "Echo file", "risk": "write"},
                lambda args, _ctx: calls.append(args) or args["text"],
            )

            def approval_fn(req: Any) -> bool:
                approvals.append(req)
                if approval == "raise":
                    raise RuntimeError("secret-boom")
                return bool(approval)

            options = None
            if approval is not None:
                options = ControlOptions(approval=approval_fn)

            def responder(d: _SyncDriver, rid: int, n: int, e: Any) -> None:
                if n == 1:
                    _emit_calls(d.rt, rid, [("echo", {"text": "hi"})])
                else:
                    _emit_text(d.rt, rid, "recovered")

            session = self._session(rt, _profile(["echo"]), options)
            driver = _SyncDriver(rt, responder)
            session.on_event(driver.listener)
            outcome = session.run({"text": "go"})
            self.assertEqual(outcome["status"], "completed")
            self.assertEqual(
                outcome["final_message"]["content"][0]["text"], "recovered"
            )
            self.assertEqual(len(calls), expected_calls)
            events = driver.snapshot()
            completed = [e for e in events if e["type"] == "tool.completed"]
            self.assertEqual(len(completed), 1)
            data = completed[0]["data"]
            if expected_error is None:
                self.assertFalse(data["is_error"])
                self.assertEqual(data["result"], "hi")
            else:
                self.assertTrue(data["is_error"])
                self.assertEqual(data["error"]["code"], "permission_denied")
                self.assertEqual(data["error"]["message"], expected_error)
            requests = [
                e for e in events if e["type"] == "provider.request"
            ]
            self.assertEqual(len(requests), 2)
            tool_message = requests[1]["data"]["request"]["messages"][-1]
            self.assertEqual(tool_message["role"], "tool")
            if expected_error is not None:
                self.assertIn(
                    expected_error,
                    tool_message["content"][0]["text"],
                )
            self.assertEqual(
                len([e for e in events if e["type"] == "hook.request"]), 1
            )
            self.assertEqual(driver.errors, [])
            return events, approvals

        events, approvals = execute_case(
            True, expected_error=None, expected_calls=1
        )
        self.assertEqual(len(approvals), 1)
        approval = approvals[0]
        self.assertEqual(approval.tool_name, "echo")
        self.assertEqual(approval.title, "Echo file")
        self.assertEqual(approval.risk, "write")
        self.assertEqual(approval.arguments, {"text": "hi"})
        self.assertEqual(approval.tool_call_id, "call_1")
        self.assertGreater(approval.session_id, 0)
        self.assertGreater(approval.turn_id, 0)
        self.assertGreater(approval.invocation_id, 0)
        self.assertEqual(
            approval.session_id,
            next(
                e for e in events if e["type"] == "provider.request"
            )["session_id"],
        )

        _, approvals = execute_case(
            False, expected_error="denied by user", expected_calls=0
        )
        self.assertEqual(len(approvals), 1)

        _, approvals = execute_case(
            None, expected_error="approval required", expected_calls=0
        )
        self.assertEqual(approvals, [])

        events, approvals = execute_case(
            "raise", expected_error="denied by user", expected_calls=0
        )
        self.assertEqual(len(approvals), 1)
        self.assertNotIn("secret-boom", json.dumps(events))

    def test_shared_approval_hook_refcount_and_plain_session(self) -> None:
        rt = self._runtime()
        calls: list[dict[str, Any]] = []
        rt.register_action(
            {"tool": ECHO_SPEC, "title": "Write echo", "risk": "write"},
            lambda args, _ctx: calls.append(args) or args["text"],
        )
        events_a: list[dict[str, Any]] = []
        approvals_b: list[Any] = []
        approvals_a: list[Any] = []

        def responder(d: _SyncDriver, rid: int, n: int, e: Any) -> None:
            if _last_role(e) == "user":
                _emit_calls(d.rt, rid, [("echo", {"text": "hi"})])
            else:
                _emit_text(d.rt, rid, f"done-{n}")

        first = self._session(
            rt,
            _profile(["echo"]),
            ControlOptions(approval=lambda req: approvals_a.append(req) or True),
        )
        first.on_event(events_a.append)
        second = self._session(
            rt,
            _profile(["echo"]),
            ControlOptions(approval=lambda req: approvals_b.append(req) or True),
        )
        driver = _SyncDriver(rt, responder)
        first.on_event(driver.listener)
        second.on_event(driver.listener)

        self.assertEqual(
            first.run({"text": "go1"})["status"], "completed"
        )
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(approvals_a), 1)
        self.assertEqual(len(approvals_b), 0)
        self.assertEqual(
            len([e for e in driver.snapshot() if e["type"] == "hook.request"]),
            1,
        )
        self.assertEqual(
            len([e for e in events_a if e["type"] == "hook.request"]), 1
        )

        first.close()
        self.assertEqual(
            second.run({"text": "go2"})["status"], "completed"
        )
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(approvals_a), 1)
        self.assertEqual(len(approvals_b), 1)
        self.assertEqual(
            len([e for e in driver.snapshot() if e["type"] == "hook.request"]),
            2,
        )
        self.assertEqual(events_a[0]["type"], "session.created")
        second.close()

        plain = rt.create_session({"profile": _profile(["echo"])})
        stream = plain.events(0)
        plain_events: list[dict[str, Any]] = []
        done = False
        try:
            plain.submit({"text": "plain"})
            deadline = time.monotonic() + 5
            while not done:
                if time.monotonic() > deadline:
                    self.fail("plain session turn timed out")
                batch = stream.poll(100)
                if not batch:
                    continue
                for event in batch:
                    plain_events.append(event)
                    if event["type"] == "provider.request":
                        rid = event["data"]["request_id"]
                        if _last_role(event) == "user":
                            _emit_calls(
                                rt, rid, [("echo", {"text": "plain"})]
                            )
                        else:
                            _emit_text(rt, rid, "plain-done")
                    elif event["type"] == "tool.invocation_requested":
                        rt.complete_tool(
                            event["data"]["invocation_id"],
                            {"is_error": False, "result": "manual"},
                        )
                    elif event["type"] == "turn.completed":
                        done = True
        finally:
            stream.close()
        self.assertEqual(
            [e for e in plain_events if e["type"] == "hook.request"], []
        )
        self.assertEqual(
            len(
                [
                    e
                    for e in plain_events
                    if e["type"] == "tool.invocation_requested"
                ]
            ),
            1,
        )
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            plain_events[-1]["data"]["final_message"]["content"][0]["text"],
            "plain-done",
        )
        self.assertEqual(
            [m["role"] for m in plain.export_messages()],
            ["user", "assistant", "tool", "assistant"],
        )

    def test_terminal_listener_precedes_run_return(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        driver = _SyncDriver(
            rt, lambda d, rid, n, e: _emit_text(d.rt, rid, "done")
        )
        observed = False
        order: list[str] = []

        def listener(event: dict[str, Any]) -> None:
            nonlocal observed
            if event["type"] == "turn.completed":
                order.append("listener-start")
                time.sleep(0.05)
                observed = True
                order.append("listener-end")

        session.on_event(listener)
        session.on_event(driver.listener)
        outcome = session.run({"text": "go"})
        order.append("run-return")
        self.assertEqual(outcome["status"], "completed")
        self.assertTrue(observed)
        self.assertEqual(
            order, ["listener-start", "listener-end", "run-return"]
        )
        self.assertEqual(driver.errors, [])

    def test_close_from_listener_defers_without_deadlock(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        driver = _SyncDriver(
            rt, lambda d, rid, n, e: _emit_text(d.rt, rid, "done")
        )
        closed_inside = False

        def listener(event: dict[str, Any]) -> None:
            nonlocal closed_inside
            if event["type"] == "turn.completed" and not closed_inside:
                closed_inside = True
                session.close()

        session.on_event(listener)
        session.on_event(driver.listener)
        outcome_box: list[Any] = []
        error_box: list[BaseException] = []

        def run_turn() -> None:
            try:
                outcome_box.append(session.run({"text": "go"}))
            except _BROAD_ERRORS as exc:
                error_box.append(exc)

        thread = threading.Thread(target=run_turn)
        thread.start()
        thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(error_box, [])
        self.assertEqual(len(outcome_box), 1)
        self.assertEqual(outcome_box[0]["status"], "cancelled")
        self.assertTrue(closed_inside)
        with self.assertRaises(AxiomError) as cm:
            session.submit({"text": "later"})
        self.assertEqual(cm.exception.code, "invalid_state")
        session.close()
        self.assertEqual(driver.errors, [])

    def test_barrier_run_and_close_settle_without_partial_history(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        barrier = threading.Barrier(2)
        results: list[tuple[str, Any]] = []
        lock = threading.Lock()

        def run_worker() -> None:
            barrier.wait(5)
            try:
                entry: tuple[str, Any] = ("ok", session.run({"text": "go"}))
            except _BROAD_ERRORS as exc:
                entry = ("err", exc)
            with lock:
                results.append(("run", entry))

        def close_worker() -> None:
            barrier.wait(5)
            try:
                session.close()
                entry: tuple[str, Any] = ("ok", None)
            except _BROAD_ERRORS as exc:
                entry = ("err", exc)
            with lock:
                results.append(("close", entry))

        threads = [
            threading.Thread(target=run_worker),
            threading.Thread(target=close_worker),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
            self.assertFalse(thread.is_alive())
        by_name = dict(results)
        self.assertEqual(by_name["close"], ("ok", None))
        kind, value = by_name["run"]
        if kind == "ok":
            self.assertEqual(value["status"], "cancelled")
        else:
            self.assertIsInstance(value, AxiomError)
            self.assertEqual(value.code, "invalid_state")
        self.assertEqual(session.export_messages(), [])
        replayed = _replay_sync(rt, session.id)
        self.assertEqual(
            [e for e in replayed if e["type"] in ("turn.completed", "turn.failed")],
            [],
        )
        self.assertEqual(
            [e for e in replayed if e["type"] == "tool.invocation_requested"],
            [],
        )

    def test_concurrent_close_waits_for_single_cleanup(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        original = ControlledSession._run_cleanup
        started = threading.Event()
        gate = threading.Event()
        calls = 0
        calls_lock = threading.Lock()

        def wrapped(
            inner_self: ControlledSession, *args: Any, **kwargs: Any
        ) -> None:
            nonlocal calls
            with calls_lock:
                calls += 1
            started.set()
            self.assertTrue(gate.wait(5))
            original(inner_self, *args, **kwargs)

        ControlledSession._run_cleanup = wrapped  # type: ignore[method-assign]
        errors: list[BaseException] = []

        def closer() -> None:
            try:
                session.close()
            except _BROAD_ERRORS as exc:
                errors.append(exc)

        try:
            first = threading.Thread(target=closer)
            first.start()
            self.assertTrue(started.wait(5))
            second = threading.Thread(target=closer)
            second.start()
            time.sleep(0.05)
            self.assertTrue(second.is_alive())
            gate.set()
            first.join(5)
            second.join(5)
            self.assertFalse(first.is_alive())
            self.assertFalse(second.is_alive())
            self.assertEqual(calls, 1)
            self.assertEqual(errors, [])
            session.close()
            self.assertEqual(calls, 1)
        finally:
            gate.set()
            ControlledSession._run_cleanup = original  # type: ignore[method-assign]

    def test_closed_controlled_stream_replay_does_not_dispatch_handler(self) -> None:
        rt = self._runtime()
        handler_calls: list[dict[str, Any]] = []
        rt.register_tool(
            ECHO_SPEC,
            lambda args, _ctx: handler_calls.append(args) or args["text"],
        )

        def responder(d: _SyncDriver, rid: int, n: int, e: Any) -> None:
            if n == 1:
                _emit_calls(d.rt, rid, [("echo", {"text": "hi"})])
            else:
                _emit_text(d.rt, rid, "done")

        session = self._session(rt, _profile(["echo"]))
        driver = _SyncDriver(rt, responder)
        session.on_event(driver.listener)
        outcome = session.run({"text": "go"})
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(handler_calls, [{"text": "hi"}])
        last_seq = max(e["seq"] for e in driver.snapshot())

        session.close()
        replayed = _replay_sync(rt, session.id)
        self.assertEqual(len(handler_calls), 1)
        replay_types = [e["type"] for e in replayed]
        self.assertIn("tool.invocation_requested", replay_types)
        self.assertIn("turn.completed", replay_types)
        self.assertEqual(max(e["seq"] for e in replayed), last_seq)
        self.assertEqual(
            [i for i, e in enumerate(replayed, 1) if e["seq"] != i], []
        )

    def _register_child_action(self, rt: Runtime, calls: list[Any]) -> None:
        spec = dict(ECHO_SPEC)
        spec["name"] = "echo-child"
        spec["description"] = "Echo from child"
        rt.register_action(
            {"tool": spec, "title": "Echo child", "risk": "read"},
            lambda args, _ctx: calls.append(args) or args["text"],
        )

    def test_nested_child_pump_and_history_isolation(self) -> None:
        rt = self._runtime()
        child_calls: list[dict[str, Any]] = []
        self._register_child_action(rt, child_calls)
        root_id = 0

        def responder(d: _SyncDriver, rid: int, n: int, e: Any) -> None:
            is_root = e["session_id"] == root_id
            role = _last_role(e)
            if is_root:
                if role == "user":
                    _emit_calls(
                        d.rt,
                        rid,
                        [("axiom_spawn_subagent", {"task": "do child job"})],
                    )
                else:
                    _emit_text(d.rt, rid, "root-done")
            elif role == "user":
                _emit_calls(d.rt, rid, [("echo-child", {"text": "from-child"})])
            else:
                _emit_text(d.rt, rid, "child-answer")

        session = self._session(
            rt, _profile(["axiom_spawn_subagent", "echo-child"])
        )
        root_id = session.id
        driver = _SyncDriver(rt, responder)
        session.on_event(driver.listener)
        outcome = session.run({"text": "go"})
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(
            outcome["final_message"]["content"][0]["text"], "root-done"
        )
        self.assertEqual(driver.errors, [])
        self.assertEqual(child_calls, [{"text": "from-child"}])

        events = driver.snapshot()
        started = [e for e in events if e["type"] == "subagent.started"]
        self.assertEqual(len(started), 1)
        child_id = started[0]["data"]["child_session_id"]
        self.assertNotEqual(child_id, root_id)
        root_events = [e for e in events if e["session_id"] == root_id]
        child_events = [e for e in events if e["session_id"] == child_id]
        self.assertTrue(child_events)
        self.assertEqual(
            sorted(e["seq"] for e in root_events),
            list(range(1, len(root_events) + 1)),
        )
        self.assertEqual(
            sorted(e["seq"] for e in child_events),
            list(range(1, len(child_events) + 1)),
        )
        self.assertEqual(len(root_events) + len(child_events), len(events))
        self.assertIn(
            "subagent.finished", [e["type"] for e in root_events]
        )
        self.assertIn(
            "tool.invocation_requested", [e["type"] for e in child_events]
        )
        child_completed = [
            e
            for e in child_events
            if e["type"] == "tool.completed"
            and e["data"]["tool_call_id"] == "call_1"
        ]
        self.assertEqual(len(child_completed), 1)
        self.assertEqual(child_completed[0]["data"]["result"], "from-child")
        root_completed = [
            e
            for e in root_events
            if e["type"] == "tool.completed"
            and e["data"]["tool_call_id"] == "call_1"
        ]
        self.assertEqual(len(root_completed), 1)
        self.assertNotEqual(
            root_completed[0]["data"].get("result"), "from-child"
        )

        root_history = session.export_messages()
        self.assertEqual(
            [m["role"] for m in root_history],
            ["user", "assistant", "tool", "assistant"],
        )
        self.assertEqual(
            root_history[-1]["content"][0]["text"], "root-done"
        )
        self.assertNotIn("from-child", json.dumps(root_history))
        child_history = rt.session(child_id).export_messages()
        self.assertEqual(
            [m["role"] for m in child_history],
            ["user", "assistant", "tool", "assistant"],
        )
        self.assertEqual(
            child_history[-1]["content"][0]["text"], "child-answer"
        )
        self.assertIn("from-child", json.dumps(child_history))
        self.assertIn(child_id, rt.list_sessions())

    def test_terminal_event_clears_child_session_cancel_state(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        core = rt._core
        child_id = 4242
        core.register_child_session(session.id, child_id)
        with core._cancel_cond:
            core._cancelled_turns.add((child_id, 7))
        event: dict[str, Any] = {
            "session_id": child_id,
            "turn_id": 7,
            "type": "turn.completed",
            "seq": 1,
            "data": {"reason": "complete", "final_message": {}, "usage": {}},
        }
        session._record_terminal_sync(event, {})
        self.assertNotIn((child_id, 7), core._cancelled_turns)

    def test_close_clears_wrapper_cancel_state(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        core = rt._core
        with core._cancel_cond:
            core._cancelled_turns.add((session.id, 99))
            core._cancelled_invocations[999] = session.id
        session.close()
        self.assertNotIn((session.id, 99), core._cancelled_turns)
        self.assertNotIn(999, core._cancelled_invocations)

    def test_context_manager_closes_and_delegates_export(self) -> None:
        rt = self._runtime()
        session = self._session(rt, _profile())
        with session as entered:
            self.assertIs(entered, session)
            entered.on_event(lambda event: None)
        self.assertEqual(session.export_messages(), [])
        with self.assertRaises(AxiomError) as cm:
            session.submit({"text": "go"})
        self.assertEqual(cm.exception.code, "invalid_state")


class ControlAsyncTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    async def _runtime(self) -> AsyncRuntime:
        rt = AsyncRuntime({})
        self.addAsyncCleanup(self._safe_shutdown, rt)
        await rt.register_provider_bridge({"id": "script"})
        return rt

    @staticmethod
    async def _safe_shutdown(rt: AsyncRuntime) -> None:
        try:
            await rt.shutdown()
        except AxiomError:
            pass

    async def _session(
        self,
        rt: AsyncRuntime,
        profile: dict[str, Any],
        options: AsyncControlOptions | None = None,
    ) -> AsyncControlledSession:
        session = await rt.create_controlled_session(
            {"profile": profile}, options
        )
        self.addAsyncCleanup(self._safe_close, session)
        return session

    @staticmethod
    async def _safe_close(session: AsyncControlledSession) -> None:
        try:
            await session.close()
        except AxiomError:
            pass

    async def test_concurrent_first_calls_share_one_consumer(self) -> None:
        rt = await self._runtime()
        handler_calls: list[dict[str, Any]] = []

        async def handler(args: dict[str, Any], _ctx: Any) -> Any:
            handler_calls.append(args)
            return args["text"]

        await rt.register_tool(ECHO_SPEC, handler)
        session = await self._session(rt, _profile(["echo"]))
        driver = _AsyncDriver(
            rt, lambda d, rid, n, e: _emit_text_async(d.rt, rid, "done")
        )
        tasks = [
            asyncio.create_task(
                self._call_result(session.on_event, driver.listener)
            ),
            asyncio.create_task(
                self._call_result(session.submit, {"text": ""})
            ),
            asyncio.create_task(
                self._call_result(session.run, {"text": ""})
            ),
        ]
        outcomes = await asyncio.gather(*tasks)
        self.assertTrue(callable(outcomes[0]))
        for result in outcomes[1:]:
            self.assertIsInstance(result, AxiomError)
            self.assertEqual(result.code, "invalid_argument")

        outcome = await session.run({"text": "go"})
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(
            outcome["final_message"]["content"][0]["text"], "done"
        )
        await driver.drain()
        self.assertEqual(driver.requests, 1)
        self.assertEqual(handler_calls, [])
        self.assertEqual(driver.errors, [])

    @staticmethod
    async def _call_result(function: Callable[..., Any], argument: Any) -> Any:
        try:
            result = function(argument)
            if inspect.isawaitable(result):
                result = await result
            return result
        except _BROAD_ERRORS as exc:
            return exc

    async def test_new_and_open_close_lifecycle(self) -> None:
        rt = await self._runtime()
        session = await self._session(rt, _profile())
        await session.close()
        await session.close()
        self.assertEqual(await session.export_messages(), [])
        await session.set_context({"note": "kept"})
        with self.assertRaises(AxiomError) as ctx:
            await session.cancel(99)
        self.assertEqual(ctx.exception.code, "not_found")
        for call in (
            lambda: session.on_event(lambda event: None),
            lambda: session.submit({"text": "go"}),
            lambda: session.run({"text": "go"}),
        ):
            with self.assertRaises(AxiomError) as cm:
                await call()
            self.assertEqual(cm.exception.code, "invalid_state")

        opened = await self._session(rt, _profile())
        opened.on_event(lambda event: None)
        await opened.close()
        self.assertEqual(await opened.export_messages(), [])
        for call in (
            lambda: opened.on_event(lambda event: None),
            lambda: opened.submit({"text": "go"}),
            lambda: opened.run({"text": "go"}),
        ):
            with self.assertRaises(AxiomError) as cm:
                await call()
            self.assertEqual(cm.exception.code, "invalid_state")

    async def test_read_action_auto_allowed_without_approval(self) -> None:
        rt = await self._runtime()
        calls: list[dict[str, Any]] = []
        approvals: list[Any] = []

        async def handler(args: dict[str, Any], _ctx: Any) -> Any:
            calls.append(args)
            return args["text"]

        await rt.register_action(
            {"tool": ECHO_SPEC, "title": "Echo file", "risk": "read"},
            handler,
        )

        async def responder(
            d: _AsyncDriver, rid: int, n: int, e: Any
        ) -> None:
            if n == 1:
                await _emit_calls_async(d.rt, rid, [("echo", {"text": "hi"})])
            else:
                await _emit_text_async(d.rt, rid, "done")

        session = await self._session(
            rt,
            _profile(["echo"]),
            AsyncControlOptions(
                approval=lambda req: approvals.append(req) or True
            ),
        )
        driver = _AsyncDriver(rt, responder)
        session.on_event(driver.listener)
        outcome = await session.run({"text": "go"})
        await driver.drain()
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(
            outcome["final_message"]["content"][0]["text"], "done"
        )
        self.assertEqual(calls, [{"text": "hi"}])
        self.assertEqual(approvals, [])
        hook_events = [
            e for e in driver.events if e["type"] == "hook.request"
        ]
        self.assertEqual(len(hook_events), 1)
        self.assertEqual(driver.errors, [])

    async def test_write_action_approval_allow_deny_and_failure(self) -> None:
        async def execute_case(
            approval: Any,
            *,
            expected_error: str | None,
            expected_calls: int,
        ) -> tuple[list[dict[str, Any]], list[Any]]:
            rt = await self._runtime()
            calls: list[dict[str, Any]] = []
            approvals: list[Any] = []

            async def handler(args: dict[str, Any], _ctx: Any) -> Any:
                calls.append(args)
                return args["text"]

            await rt.register_action(
                {"tool": ECHO_SPEC, "title": "Echo file", "risk": "write"},
                handler,
            )

            def approval_fn(req: Any) -> Any:
                approvals.append(req)
                if approval == "raise":
                    raise RuntimeError("secret-boom")

                async def decide() -> bool:
                    await asyncio.sleep(0)
                    return bool(approval)

                return decide()

            options = None
            if approval is not None:
                options = AsyncControlOptions(approval=approval_fn)

            async def responder(
                d: _AsyncDriver, rid: int, n: int, e: Any
            ) -> None:
                if n == 1:
                    await _emit_calls_async(
                        d.rt, rid, [("echo", {"text": "hi"})]
                    )
                else:
                    await _emit_text_async(d.rt, rid, "recovered")

            session = await self._session(rt, _profile(["echo"]), options)
            driver = _AsyncDriver(rt, responder)
            session.on_event(driver.listener)
            outcome = await session.run({"text": "go"})
            await driver.drain()
            self.assertEqual(outcome["status"], "completed")
            self.assertEqual(
                outcome["final_message"]["content"][0]["text"], "recovered"
            )
            self.assertEqual(len(calls), expected_calls)
            events = list(driver.events)
            completed = [e for e in events if e["type"] == "tool.completed"]
            self.assertEqual(len(completed), 1)
            data = completed[0]["data"]
            if expected_error is None:
                self.assertFalse(data["is_error"])
                self.assertEqual(data["result"], "hi")
            else:
                self.assertTrue(data["is_error"])
                self.assertEqual(data["error"]["code"], "permission_denied")
                self.assertEqual(data["error"]["message"], expected_error)
            requests = [
                e for e in events if e["type"] == "provider.request"
            ]
            self.assertEqual(len(requests), 2)
            tool_message = requests[1]["data"]["request"]["messages"][-1]
            self.assertEqual(tool_message["role"], "tool")
            if expected_error is not None:
                self.assertIn(
                    expected_error, tool_message["content"][0]["text"]
                )
            self.assertEqual(
                len([e for e in events if e["type"] == "hook.request"]), 1
            )
            self.assertEqual(driver.errors, [])
            return events, approvals

        events, approvals = await execute_case(
            True, expected_error=None, expected_calls=1
        )
        self.assertEqual(len(approvals), 1)
        approval = approvals[0]
        self.assertEqual(approval.tool_name, "echo")
        self.assertEqual(approval.title, "Echo file")
        self.assertEqual(approval.risk, "write")
        self.assertEqual(approval.arguments, {"text": "hi"})
        self.assertEqual(approval.tool_call_id, "call_1")
        self.assertGreater(approval.session_id, 0)
        self.assertGreater(approval.turn_id, 0)
        self.assertGreater(approval.invocation_id, 0)
        self.assertEqual(
            approval.session_id,
            next(
                e for e in events if e["type"] == "provider.request"
            )["session_id"],
        )

        _, approvals = await execute_case(
            False, expected_error="denied by user", expected_calls=0
        )
        self.assertEqual(len(approvals), 1)

        _, approvals = await execute_case(
            None, expected_error="approval required", expected_calls=0
        )
        self.assertEqual(approvals, [])

        events, approvals = await execute_case(
            "raise", expected_error="denied by user", expected_calls=0
        )
        self.assertEqual(len(approvals), 1)
        self.assertNotIn("secret-boom", json.dumps(events))

    async def test_async_register_tool_rejects_sync_handler(self) -> None:
        rt = await self._runtime()
        with self.assertRaises(AxiomError) as cm:
            await rt.register_tool(
                ECHO_SPEC, lambda args, ctx: args["text"]
            )
        self.assertEqual(cm.exception.code, "invalid_argument")
        self.assertEqual(
            cm.exception.message,
            "AsyncRuntime requires an async tool handler",
        )

    async def test_shared_approval_hook_refcount_and_plain_session(self) -> None:
        rt = await self._runtime()
        calls: list[dict[str, Any]] = []
        approvals_a: list[Any] = []
        approvals_b: list[Any] = []

        async def handler(args: dict[str, Any], _ctx: Any) -> Any:
            calls.append(args)
            return args["text"]

        await rt.register_action(
            {"tool": ECHO_SPEC, "title": "Write echo", "risk": "write"},
            handler,
        )
        events_a: list[dict[str, Any]] = []

        async def responder(
            d: _AsyncDriver, rid: int, n: int, e: Any
        ) -> None:
            if _last_role(e) == "user":
                await _emit_calls_async(d.rt, rid, [("echo", {"text": "hi"})])
            else:
                await _emit_text_async(d.rt, rid, f"done-{n}")

        first = await self._session(
            rt,
            _profile(["echo"]),
            AsyncControlOptions(
                approval=lambda req: approvals_a.append(req) or True
            ),
        )
        first.on_event(events_a.append)
        second = await self._session(
            rt,
            _profile(["echo"]),
            AsyncControlOptions(
                approval=lambda req: approvals_b.append(req) or True
            ),
        )
        driver = _AsyncDriver(rt, responder)
        first.on_event(driver.listener)
        second.on_event(driver.listener)

        self.assertEqual(
            (await first.run({"text": "go1"}))["status"], "completed"
        )
        await driver.drain()
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(approvals_a), 1)
        self.assertEqual(len(approvals_b), 0)
        self.assertEqual(
            len([e for e in driver.events if e["type"] == "hook.request"]),
            1,
        )
        self.assertEqual(
            len([e for e in events_a if e["type"] == "hook.request"]), 1
        )

        await first.close()
        self.assertEqual(
            (await second.run({"text": "go2"}))["status"], "completed"
        )
        await driver.drain()
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(approvals_a), 1)
        self.assertEqual(len(approvals_b), 1)
        self.assertEqual(
            len([e for e in driver.events if e["type"] == "hook.request"]),
            2,
        )
        self.assertEqual(events_a[0]["type"], "session.created")
        await second.close()

        plain = await rt.create_session({"profile": _profile(["echo"])})
        stream = plain.events(0)
        plain_events: list[dict[str, Any]] = []
        try:
            await plain.submit({"text": "plain"})
            while True:
                event = await asyncio.wait_for(stream.__anext__(), 5.0)
                plain_events.append(event)
                if event["type"] == "provider.request":
                    rid = event["data"]["request_id"]
                    if _last_role(event) == "user":
                        await _emit_calls_async(
                            rt, rid, [("echo", {"text": "plain"})]
                        )
                    else:
                        await _emit_text_async(rt, rid, "plain-done")
                elif event["type"] == "tool.invocation_requested":
                    await rt.complete_tool(
                        event["data"]["invocation_id"],
                        {"is_error": False, "result": "manual"},
                    )
                elif event["type"] == "turn.completed":
                    break
        finally:
            await stream.aclose()
        self.assertEqual(
            [e for e in plain_events if e["type"] == "hook.request"], []
        )
        self.assertEqual(
            len(
                [
                    e
                    for e in plain_events
                    if e["type"] == "tool.invocation_requested"
                ]
            ),
            1,
        )
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            plain_events[-1]["data"]["final_message"]["content"][0]["text"],
            "plain-done",
        )
        self.assertEqual(
            [m["role"] for m in await plain.export_messages()],
            ["user", "assistant", "tool", "assistant"],
        )

    async def test_terminal_listener_precedes_run_return(self) -> None:
        rt = await self._runtime()
        session = await self._session(rt, _profile())
        driver = _AsyncDriver(
            rt, lambda d, rid, n, e: _emit_text_async(d.rt, rid, "done")
        )
        observed = False
        order: list[str] = []

        def listener(event: dict[str, Any]) -> None:
            nonlocal observed
            if event["type"] == "turn.completed":
                order.append("listener-start")
                time.sleep(0.05)
                observed = True
                order.append("listener-end")

        session.on_event(listener)
        session.on_event(driver.listener)
        outcome = await session.run({"text": "go"})
        order.append("run-return")
        self.assertEqual(outcome["status"], "completed")
        self.assertTrue(observed)
        self.assertEqual(
            order, ["listener-start", "listener-end", "run-return"]
        )
        await driver.drain()
        self.assertEqual(driver.errors, [])

    async def test_barrier_run_and_close_settle_without_partial_history(
        self,
    ) -> None:
        rt = await self._runtime()
        session = await self._session(rt, _profile())
        run_task = asyncio.create_task(session.run({"text": "go"}))
        close_task = asyncio.create_task(session.close())
        results = await asyncio.wait_for(
            asyncio.gather(run_task, close_task, return_exceptions=True),
            timeout=5.0,
        )
        self.assertIsNone(results[1])
        run_result = results[0]
        if isinstance(run_result, AxiomError):
            self.assertEqual(run_result.code, "invalid_state")
        elif isinstance(run_result, dict):
            self.assertEqual(run_result["status"], "cancelled")
        else:
            self.fail(f"unexpected run result: {run_result!r}")
        self.assertEqual(await session.export_messages(), [])
        replayed = await _replay_async(rt, session.id)
        self.assertEqual(
            [
                e
                for e in replayed
                if e["type"] in ("turn.completed", "turn.failed")
            ],
            [],
        )
        self.assertEqual(
            [
                e
                for e in replayed
                if e["type"] == "tool.invocation_requested"
            ],
            [],
        )

    async def test_concurrent_close_waits_for_single_cleanup(self) -> None:
        rt = await self._runtime()
        session = await self._session(rt, _profile())
        original = AsyncControlledSession._cleanup_async
        started = asyncio.Event()
        gate = asyncio.Event()
        calls = 0

        async def wrapped(
            inner_self: AsyncControlledSession, *args: Any, **kwargs: Any
        ) -> None:
            nonlocal calls
            calls += 1
            started.set()
            await gate.wait()
            await original(inner_self, *args, **kwargs)

        AsyncControlledSession._cleanup_async = wrapped  # type: ignore[method-assign]
        try:
            first = asyncio.create_task(session.close())
            await asyncio.wait_for(started.wait(), 5.0)
            second = asyncio.create_task(session.close())
            await asyncio.sleep(0.05)
            self.assertFalse(second.done())
            gate.set()
            await asyncio.gather(first, second)
            self.assertEqual(calls, 1)
            await session.close()
            self.assertEqual(calls, 1)
        finally:
            gate.set()
            AsyncControlledSession._cleanup_async = original  # type: ignore[method-assign]

    async def test_closed_controlled_stream_replay_does_not_dispatch_handler(
        self,
    ) -> None:
        rt = await self._runtime()
        handler_calls: list[dict[str, Any]] = []

        async def handler(args: dict[str, Any], _ctx: Any) -> Any:
            handler_calls.append(args)
            return args["text"]

        await rt.register_tool(ECHO_SPEC, handler)

        async def responder(
            d: _AsyncDriver, rid: int, n: int, e: Any
        ) -> None:
            if n == 1:
                await _emit_calls_async(d.rt, rid, [("echo", {"text": "hi"})])
            else:
                await _emit_text_async(d.rt, rid, "done")

        session = await self._session(rt, _profile(["echo"]))
        driver = _AsyncDriver(rt, responder)
        session.on_event(driver.listener)
        outcome = await session.run({"text": "go"})
        await driver.drain()
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(handler_calls, [{"text": "hi"}])
        last_seq = max(e["seq"] for e in driver.events)

        await session.close()
        replayed = await _replay_async(rt, session.id)
        self.assertEqual(len(handler_calls), 1)
        replay_types = [e["type"] for e in replayed]
        self.assertIn("tool.invocation_requested", replay_types)
        self.assertIn("turn.completed", replay_types)
        self.assertEqual(max(e["seq"] for e in replayed), last_seq)
        self.assertEqual(
            [i for i, e in enumerate(replayed, 1) if e["seq"] != i], []
        )

    async def test_run_task_cancel_cancels_corresponding_turn(self) -> None:
        rt = await self._runtime()
        session = await self._session(rt, _profile())
        started = asyncio.Event()
        terminal = asyncio.Event()

        async def responder(
            d: _AsyncDriver, rid: int, n: int, e: Any
        ) -> None:
            if n == 1:
                return
            await _emit_text_async(d.rt, rid, "second-done")

        def listener(event: dict[str, Any]) -> None:
            if event["type"] == "provider.request":
                started.set()
            if event["type"] == "turn.cancelled":
                terminal.set()

        driver = _AsyncDriver(rt, responder)
        session.on_event(listener)
        session.on_event(driver.listener)
        run_task = asyncio.create_task(session.run({"text": "first"}))
        await asyncio.wait_for(started.wait(), 5.0)
        self.assertFalse(run_task.done())
        run_task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await run_task
        await asyncio.wait_for(terminal.wait(), 5.0)
        self.assertEqual(driver.requests, 1)
        self.assertEqual(await session.export_messages(), [])

        outcome = await session.run({"text": "second"})
        await driver.drain()
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(
            outcome["final_message"]["content"][0]["text"], "second-done"
        )
        self.assertEqual(driver.requests, 2)
        self.assertEqual(driver.errors, [])

    async def test_nested_child_pump_and_history_isolation(self) -> None:
        rt = await self._runtime()
        child_calls: list[dict[str, Any]] = []
        spec = dict(ECHO_SPEC)
        spec["name"] = "echo-child"
        spec["description"] = "Echo from child"

        async def child_handler(args: dict[str, Any], _ctx: Any) -> Any:
            child_calls.append(args)
            return args["text"]

        await rt.register_action(
            {"tool": spec, "title": "Echo child", "risk": "read"},
            child_handler,
        )
        root_id = 0

        async def responder(
            d: _AsyncDriver, rid: int, n: int, e: Any
        ) -> None:
            is_root = e["session_id"] == root_id
            role = _last_role(e)
            if is_root:
                if role == "user":
                    await _emit_calls_async(
                        d.rt,
                        rid,
                        [("axiom_spawn_subagent", {"task": "do child job"})],
                    )
                else:
                    await _emit_text_async(d.rt, rid, "root-done")
            elif role == "user":
                await _emit_calls_async(
                    d.rt, rid, [("echo-child", {"text": "from-child"})]
                )
            else:
                await _emit_text_async(d.rt, rid, "child-answer")

        session = await self._session(
            rt, _profile(["axiom_spawn_subagent", "echo-child"])
        )
        root_id = session.id
        driver = _AsyncDriver(rt, responder)
        session.on_event(driver.listener)
        outcome = await session.run({"text": "go"})
        await driver.drain()
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(
            outcome["final_message"]["content"][0]["text"], "root-done"
        )
        self.assertEqual(driver.errors, [])
        self.assertEqual(child_calls, [{"text": "from-child"}])

        events = list(driver.events)
        started = [e for e in events if e["type"] == "subagent.started"]
        self.assertEqual(len(started), 1)
        child_id = started[0]["data"]["child_session_id"]
        self.assertNotEqual(child_id, root_id)
        root_events = [e for e in events if e["session_id"] == root_id]
        child_events = [e for e in events if e["session_id"] == child_id]
        self.assertTrue(child_events)
        self.assertEqual(
            sorted(e["seq"] for e in root_events),
            list(range(1, len(root_events) + 1)),
        )
        self.assertEqual(
            sorted(e["seq"] for e in child_events),
            list(range(1, len(child_events) + 1)),
        )
        self.assertEqual(len(root_events) + len(child_events), len(events))
        self.assertIn(
            "subagent.finished", [e["type"] for e in root_events]
        )
        self.assertIn(
            "tool.invocation_requested", [e["type"] for e in child_events]
        )
        child_completed = [
            e
            for e in child_events
            if e["type"] == "tool.completed"
            and e["data"]["tool_call_id"] == "call_1"
        ]
        self.assertEqual(len(child_completed), 1)
        self.assertEqual(child_completed[0]["data"]["result"], "from-child")
        root_completed = [
            e
            for e in root_events
            if e["type"] == "tool.completed"
            and e["data"]["tool_call_id"] == "call_1"
        ]
        self.assertEqual(len(root_completed), 1)
        self.assertNotEqual(
            root_completed[0]["data"].get("result"), "from-child"
        )

        root_history = await session.export_messages()
        self.assertEqual(
            [m["role"] for m in root_history],
            ["user", "assistant", "tool", "assistant"],
        )
        self.assertEqual(
            root_history[-1]["content"][0]["text"], "root-done"
        )
        self.assertNotIn("from-child", json.dumps(root_history))
        child_history = await rt.session(child_id).export_messages()
        self.assertEqual(
            [m["role"] for m in child_history],
            ["user", "assistant", "tool", "assistant"],
        )
        self.assertEqual(
            child_history[-1]["content"][0]["text"], "child-answer"
        )
        self.assertIn("from-child", json.dumps(child_history))
        self.assertIn(child_id, await rt.list_sessions())

    async def test_async_context_manager_closes_and_delegates_export(
        self,
    ) -> None:
        rt = await self._runtime()
        session = await self._session(rt, _profile())
        async with session as entered:
            self.assertIs(entered, session)
            entered.on_event(lambda event: None)
        self.assertEqual(await session.export_messages(), [])
        with self.assertRaises(AxiomError) as cm:
            await session.submit({"text": "go"})
        self.assertEqual(cm.exception.code, "invalid_state")

    async def test_async_controlled_pump_uses_dedicated_executor(self) -> None:
        loop = asyncio.get_running_loop()
        counting = _CountingExecutor(max_workers=1)
        loop.set_default_executor(counting)
        rt = await self._runtime()
        session = await rt.create_controlled_session({"profile": _profile()})
        session.on_event(lambda event: None)
        baseline = counting.submissions
        await asyncio.sleep(0.2)
        self.assertEqual(counting.submissions, baseline)
        await session.close()
        await rt.shutdown()
