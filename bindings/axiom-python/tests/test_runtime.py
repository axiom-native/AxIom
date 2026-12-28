"""Step 2 tests: synchronous Runtime, Session, EventStream, and core gating."""

from __future__ import annotations

import json
import threading
import time
import unittest
from typing import Any

import helpers
from axiom_agent import AxiomError, EventStream, Runtime, Session
from axiom_agent._core import _TEARDOWN_PERMIT
from helpers import ECHO_SPEC, emit_with_retry

PROFILE: dict[str, Any] = {
    "provider_id": "script",
    "model": "fixture",
    "tools": [],
}


def _profile(tools: list[str] | None = None) -> dict[str, Any]:
    profile = dict(PROFILE)
    profile["tools"] = [] if tools is None else tools
    return profile


class RuntimeTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    def _new_runtime(self) -> Runtime:
        rt = Runtime({})
        self.addCleanup(self._safe_shutdown, rt)
        rt.register_provider_bridge({"id": "script"})
        return rt

    @staticmethod
    def _safe_shutdown(rt: Runtime) -> None:
        try:
            rt.shutdown()
        except AxiomError:
            pass

    def _respond_text(self, rt: Runtime, request_id: int, text: str = "ok") -> None:
        emit_with_retry(rt, request_id, {"type": "text_delta", "delta": text})
        emit_with_retry(rt, request_id, {"type": "finish", "reason": "stop"})
        rt.provider_complete(request_id)

    def _pump_text_turn(
        self,
        rt: Runtime,
        stream: EventStream,
        *,
        requests: list[dict[str, Any]] | None = None,
        final_text: str = "ok",
    ) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            batch = stream.poll(200)
            if batch is None:
                continue
            for event in batch:
                events.append(event)
                if event["type"] == "provider.request":
                    request = event["data"]["request"]
                    if requests is not None:
                        requests.append(request)
                    self._respond_text(
                        rt, int(event["data"]["request_id"]), final_text
                    )
                if event["type"] in {
                    "turn.completed",
                    "turn.failed",
                    "turn.cancelled",
                }:
                    return events
        self.fail("turn did not reach a terminal event before timeout")

    def test_create_list_info_restore_delete(self) -> None:
        rt = self._new_runtime()
        s1 = rt.create_session({"profile": _profile()})
        self.assertIsInstance(s1, Session)
        self.assertEqual(s1.id, 1)
        self.assertEqual(rt.list_sessions(), [1])
        infos = rt.list_session_infos()
        self.assertEqual([info["session_id"] for info in infos], [1])
        self.assertEqual(infos[0]["profile"]["provider_id"], "script")

        s2 = rt.create_session({"profile": _profile()})
        self.assertEqual(s2.id, 2)
        rt.delete_session(1)
        self.assertEqual(rt.list_sessions(), [2])
        with self.assertRaises(AxiomError) as ctx:
            rt.delete_session(1)
        self.assertEqual(ctx.exception.code, "not_found")

        history = [
            {
                "role": "user",
                "content": [{"type": "text", "text": "restored"}],
                "tool_calls": [],
            },
            {
                "role": "assistant",
                "content": [{"type": "text", "text": "history"}],
                "tool_calls": [],
            },
        ]
        restored = rt.restore_session(
            {
                "session_id": 10,
                "profile": _profile(),
                "messages": history,
            }
        )
        self.assertEqual(restored.id, 10)
        self.assertEqual(restored.export_messages(), history)
        self.assertEqual(rt.list_sessions(), [2, 10])
        with self.assertRaises(AxiomError) as ctx2:
            rt.restore_session(
                {
                    "session_id": 10,
                    "profile": _profile(),
                    "messages": history,
                }
            )
        self.assertEqual(ctx2.exception.code, "invalid_state")

        s3 = rt.create_session({"profile": _profile()})
        self.assertEqual(s3.id, 11)

    def test_submit_events_iteration_resubscribe_and_export(self) -> None:
        rt = self._new_runtime()
        session = rt.create_session({"profile": _profile()})

        lazy = session.events(0)
        active = session.events(0)
        turn_id = session.submit({"text": "hello"})
        self.assertGreater(turn_id, 0)
        events = self._pump_text_turn(rt, active, final_text="world")
        self.assertEqual(events[-1]["type"], "turn.completed")
        self.assertEqual(events[-1]["data"]["final_message"]["content"][0]["text"], "world")
        self.assertEqual(events[-1]["data"]["usage"], {"input_tokens": 0, "output_tokens": 0})

        with self.assertRaises(AxiomError) as ctx:
            lazy.poll(0)
        self.assertEqual(ctx.exception.code, "invalid_state")

        exported = session.export_messages()
        self.assertEqual([m["role"] for m in exported], ["user", "assistant"])
        self.assertEqual(exported[0]["content"][0]["text"], "hello")
        self.assertEqual(exported[1]["content"][0]["text"], "world")

        last_seq = events[-1]["seq"]
        active.close()
        active.close()
        with self.assertRaises(AxiomError) as ctx2:
            active.poll(0)
        self.assertEqual(ctx2.exception.code, "invalid_state")

        replay = session.events(last_seq - 1)
        try:
            batch = replay.poll(0)
            assert batch is not None
            self.assertEqual([event["seq"] for event in batch], [last_seq])
            self.assertEqual(batch[0]["type"], "turn.completed")
        finally:
            replay.close()

        fresh = session.events(last_seq)
        try:
            self.assertIsNone(fresh.poll(0))
        finally:
            fresh.close()

        iterator_stream = session.events(0)
        iterator = iter(iterator_stream)
        first = next(iterator)
        self.assertEqual(first["seq"], 1)
        iterator_stream.close()
        with self.assertRaises(StopIteration):
            next(iterator)
        with self.assertRaises(AxiomError) as ctx3:
            iterator_stream.poll(0)
        self.assertEqual(ctx3.exception.code, "invalid_state")

    def test_poll_timeout_and_single_inflight_poll(self) -> None:
        rt = self._new_runtime()
        session = rt.create_session({"profile": _profile()})
        stream = session.events(0)
        self.addCleanup(stream.close)
        self.assertIsNotNone(stream.poll(0))
        self.assertIsNone(stream.poll(0))
        self.assertIsNone(stream.poll(20))

        with self.assertRaises(AxiomError) as ctx:
            stream.poll(-1)
        self.assertEqual(ctx.exception.code, "invalid_argument")
        with self.assertRaises(AxiomError) as ctx2:
            stream.poll(1 << 32)
        self.assertEqual(ctx2.exception.code, "invalid_argument")
        with self.assertRaises(AxiomError) as ctx3:
            stream.poll(True)  # type: ignore[arg-type]
        self.assertEqual(ctx3.exception.code, "invalid_argument")

        result: dict[str, Any] = {}
        started = threading.Event()

        def first_poll() -> None:
            started.set()
            try:
                result["value"] = stream.poll(300)
            except AxiomError as exc:  # pragma: no cover - captured for assertion
                result["error"] = exc

        worker = threading.Thread(target=first_poll)
        worker.start()
        self.assertTrue(started.wait(1.0))
        time.sleep(0.03)
        with self.assertRaises(AxiomError) as ctx4:
            stream.poll(0)
        self.assertEqual(ctx4.exception.code, "invalid_state")
        worker.join(1.0)
        self.assertFalse(worker.is_alive())
        self.assertIn("value", result)
        self.assertIsNone(result["value"])

        with self.assertRaises(AxiomError) as ctx5:
            session.events(0).poll(0)
        self.assertEqual(ctx5.exception.code, "invalid_state")

    def test_cancel_turn_and_late_provider_complete(self) -> None:
        rt = self._new_runtime()
        session = rt.create_session({"profile": _profile()})
        stream = session.events(0)
        self.addCleanup(stream.close)
        turn_id = session.submit({"text": "cancel me"})

        request_id: int | None = None
        events: list[dict[str, Any]] = []
        deadline = time.monotonic() + 5.0
        while request_id is None and time.monotonic() < deadline:
            batch = stream.poll(200)
            if batch is None:
                continue
            for event in batch:
                events.append(event)
                if event["type"] == "provider.request":
                    request_id = int(event["data"]["request_id"])
        self.assertIsNotNone(request_id)

        session.cancel(turn_id)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            terminal = [e for e in events if e["type"].startswith("turn.")]
            terminal = [
                e
                for e in terminal
                if e["type"] in {"turn.completed", "turn.failed", "turn.cancelled"}
            ]
            if terminal:
                break
            batch = stream.poll(200)
            if batch is not None:
                events.extend(batch)
        terminal = [
            e
            for e in events
            if e["type"] in {"turn.completed", "turn.failed", "turn.cancelled"}
        ]
        self.assertEqual([e["type"] for e in terminal], ["turn.cancelled"])
        self.assertEqual(session.export_messages(), [])

        assert request_id is not None
        with self.assertRaises(AxiomError) as ctx:
            rt.provider_complete(request_id)
        self.assertEqual(ctx.exception.code, "not_found")

        with self.assertRaises(AxiomError) as ctx2:
            session.cancel(turn_id)
        self.assertIn(ctx2.exception.code, {"not_found", "invalid_state"})

    def test_plain_session_cancel_does_not_retain_cancel_state(self) -> None:
        rt = self._new_runtime()
        session = rt.create_session({"profile": _profile()})
        stream = session.events(0)
        self.addCleanup(stream.close)
        first = stream.poll(1000)
        self.assertIsNotNone(first)
        assert first is not None
        self.assertEqual(first[0]["type"], "session.created")

        turn_id = session.submit({"text": "hi"})
        events: list[dict[str, Any]] = []
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if any(e["type"] == "provider.request" for e in events):
                break
            batch = stream.poll(200)
            if batch is not None:
                events.extend(batch)
        self.assertTrue(
            any(e["type"] == "provider.request" for e in events)
        )

        session.cancel(turn_id)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if any(
                e["type"]
                in {"turn.completed", "turn.failed", "turn.cancelled"}
                for e in events
            ):
                break
            batch = stream.poll(200)
            if batch is not None:
                events.extend(batch)
        terminal = [
            e
            for e in events
            if e["type"]
            in {"turn.completed", "turn.failed", "turn.cancelled"}
        ]
        self.assertEqual([e["type"] for e in terminal], ["turn.cancelled"])
        self.assertEqual(rt._core._cancelled_turns, set())
        self.assertEqual(rt._core._cancelled_invocations, {})

    def test_set_context_is_temporary_and_validated(self) -> None:
        rt = self._new_runtime()
        session = rt.create_session({"profile": _profile()})
        stream = session.events(0)
        self.addCleanup(stream.close)

        session.set_context("context-sentinel")
        first_requests: list[dict[str, Any]] = []
        session.submit({"text": "first"})
        events = self._pump_text_turn(rt, stream, requests=first_requests)
        self.assertEqual(events[-1]["type"], "turn.completed")
        self.assertIn(
            "context-sentinel",
            json.dumps(first_requests[0], ensure_ascii=False),
        )
        self.assertNotIn(
            "context-sentinel",
            json.dumps(session.export_messages(), ensure_ascii=False),
        )

        session.set_context(None)
        second_requests: list[dict[str, Any]] = []
        session.submit({"text": "second"})
        events2 = self._pump_text_turn(rt, stream, requests=second_requests)
        self.assertEqual(events2[-1]["type"], "turn.completed")
        self.assertNotIn(
            "context-sentinel",
            json.dumps(second_requests[0], ensure_ascii=False),
        )

        with self.assertRaises(AxiomError) as ctx:
            session.set_context("bad\x00context")
        self.assertEqual(ctx.exception.code, "invalid_argument")
        with self.assertRaises(AxiomError) as ctx2:
            session.set_context(123)  # type: ignore[arg-type]
        self.assertEqual(ctx2.exception.code, "invalid_argument")

    def test_shutdown_wakes_poll_and_concurrent_shutdown_is_idempotent(self) -> None:
        rt = Runtime({})
        rt.register_provider_bridge({"id": "script"})
        session = rt.create_session({"profile": _profile()})
        stream = session.events(0)
        self.assertIsNotNone(stream.poll(0))
        self.assertIsNone(stream.poll(0))

        outcome: dict[str, Any] = {}
        started = threading.Event()

        def blocked_poll() -> None:
            started.set()
            try:
                outcome["value"] = stream.poll(2000)
            except AxiomError as exc:
                outcome["error"] = exc

        worker = threading.Thread(target=blocked_poll)
        worker.start()
        self.assertTrue(started.wait(1.0))
        time.sleep(0.05)
        began = time.monotonic()
        rt.shutdown()
        elapsed = time.monotonic() - began
        self.assertLess(elapsed, 1.0)
        worker.join(1.0)
        self.assertFalse(worker.is_alive())
        self.assertIn("error", outcome)
        self.assertIsInstance(outcome["error"], AxiomError)
        self.assertEqual(outcome["error"].code, "invalid_state")
        stream.close()
        stream.close()
        with self.assertRaises(AxiomError) as ctx:
            stream.poll(0)
        self.assertEqual(ctx.exception.code, "invalid_state")
        rt.shutdown()

        rt2 = Runtime({})
        barrier = threading.Barrier(3)
        results: list[str] = []
        errors: list[AxiomError] = []
        lock = threading.Lock()

        def shutdown_worker() -> None:
            barrier.wait()
            try:
                rt2.shutdown()
                with lock:
                    results.append("ok")
            except AxiomError as exc:  # pragma: no cover - captured for assertion
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=shutdown_worker) for _ in range(2)]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join(2.0)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(results, ["ok", "ok"])
        rt2.shutdown()

    def test_teardown_permit_gating_and_internal_rollback(self) -> None:
        rt = self._new_runtime()
        rt.register_host_tool(ECHO_SPEC)
        session = rt.create_session({"profile": _profile(["echo"])})
        stream = session.events(0)
        self.addCleanup(stream.close)
        turn_id = session.submit({"text": "echo please"})

        invocation_id: int | None = None
        deadline = time.monotonic() + 5.0
        while invocation_id is None and time.monotonic() < deadline:
            batch = stream.poll(200)
            if batch is None:
                continue
            for event in batch:
                if event["type"] == "provider.request":
                    request_id = int(event["data"]["request_id"])
                    emit_with_retry(
                        rt,
                        request_id,
                        {
                            "type": "tool_call_delta",
                            "index": 0,
                            "id": "call_1",
                            "name": "echo",
                            "arguments_delta": '{"text":"x"}',
                        },
                    )
                    emit_with_retry(
                        rt, request_id, {"type": "finish", "reason": "tool_calls"}
                    )
                    rt.provider_complete(request_id)
                elif event["type"] == "tool.invocation_requested":
                    invocation_id = int(event["data"]["invocation_id"])
        self.assertIsNotNone(invocation_id)

        core = rt._core
        core.begin_shutdown()
        assert invocation_id is not None
        with self.assertRaises(AxiomError) as ctx:
            rt.complete_tool(invocation_id, {"is_error": False, "result": "x"})
        self.assertEqual(ctx.exception.code, "invalid_state")
        with self.assertRaises(AxiomError) as ctx2:
            rt.tool_progress(invocation_id, "late")
        self.assertEqual(ctx2.exception.code, "invalid_state")
        core.cancel_turn(session.id, turn_id, permit=_TEARDOWN_PERMIT)
        core.finish_shutdown()
        with self.assertRaises(AxiomError) as ctx3:
            core.cancel_turn(session.id, turn_id, permit=_TEARDOWN_PERMIT)
        self.assertEqual(ctx3.exception.code, "invalid_state")

        rt2 = self._new_runtime()
        rt2.create_session({"profile": _profile()})
        hook_id = rt2.register_hook(
            {"kind": "on_tool_call", "approval_policy": {"auto_allow": ["read"]}}
        )
        core2 = rt2._core
        core2.begin_shutdown()
        with self.assertRaises(AxiomError) as ctx4:
            rt2.unregister_hook(hook_id)
        self.assertEqual(ctx4.exception.code, "invalid_state")
        with self.assertRaises(AxiomError) as ctx5:
            rt2.hook_respond(1, {"result": {}})
        self.assertEqual(ctx5.exception.code, "invalid_state")
        core2.unregister_hook(hook_id, permit=_TEARDOWN_PERMIT)
        with self.assertRaises(AxiomError) as ctx6:
            core2.unregister_hook(hook_id, permit=_TEARDOWN_PERMIT)
        self.assertEqual(ctx6.exception.code, "not_found")
        core2.finish_shutdown()
        with self.assertRaises(AxiomError) as ctx7:
            core2.unregister_hook(hook_id, permit=_TEARDOWN_PERMIT)
        self.assertEqual(ctx7.exception.code, "invalid_state")

    def test_id_validation_and_context_manager(self) -> None:
        rt = self._new_runtime()
        for bad in (0, -1, True, 1.5, 2**53):
            with self.subTest(bad=bad):
                with self.assertRaises(AxiomError) as ctx:
                    rt.session(bad)  # type: ignore[arg-type]
                self.assertEqual(ctx.exception.code, "invalid_argument")
        session = rt.session(999)
        self.assertEqual(session.id, 999)
        with self.assertRaises(AxiomError) as ctx:
            session.events(-1)
        self.assertEqual(ctx.exception.code, "invalid_argument")
        with self.assertRaises(AxiomError) as ctx2:
            session.cancel(0)
        self.assertEqual(ctx2.exception.code, "invalid_argument")
        with self.assertRaises(AxiomError) as ctx3:
            rt.provider_emit(True, {"type": "finish", "reason": "stop"})  # type: ignore[arg-type]
        self.assertEqual(ctx3.exception.code, "invalid_argument")

        with Runtime({}) as scoped:
            scoped.register_provider_bridge({"id": "script"})
            created = scoped.create_session({"profile": _profile()})
            self.assertEqual(created.id, 1)
        with self.assertRaises(AxiomError) as ctx4:
            created.export_messages()
        self.assertEqual(ctx4.exception.code, "invalid_state")


if __name__ == "__main__":
    unittest.main()
