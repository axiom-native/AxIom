"""Step 7 behavior matrix tests for sync and asyncio Python hosts."""

from __future__ import annotations

import asyncio
import json
import time
import unittest
from typing import Any

import helpers
from axiom_agent import (
    AsyncEventStream,
    AsyncRuntime,
    AxiomError,
    EventStream,
    Runtime,
)
from helpers import ECHO_SPEC, emit_with_retry

_TERMINALS = {"turn.completed", "turn.failed", "turn.cancelled"}
_SAFE_ERRORS = (AxiomError,)


def _profile(tools: list[str] | None = None, **extra: Any) -> dict[str, Any]:
    profile: dict[str, Any] = {
        "provider_id": "script",
        "model": "fixture",
        "tools": [] if tools is None else tools,
    }
    profile.update(extra)
    return profile


def _emit_text_sync(
    rt: Runtime,
    request_id: int,
    text: str,
    *,
    input_tokens: int = 1,
    output_tokens: int = 1,
) -> None:
    emit_with_retry(rt, request_id, {"type": "text_delta", "delta": text})
    emit_with_retry(
        rt,
        request_id,
        {
            "type": "usage",
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
            },
        },
    )
    emit_with_retry(rt, request_id, {"type": "finish", "reason": "stop"})
    rt.provider_complete(request_id)


def _emit_calls_sync(
    rt: Runtime,
    request_id: int,
    calls: list[tuple[str, dict[str, Any]]],
    *,
    input_tokens: int = 2,
    output_tokens: int = 1,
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
                "arguments_delta": json.dumps(
                    arguments, ensure_ascii=False, separators=(",", ":")
                ),
            },
        )
    emit_with_retry(
        rt,
        request_id,
        {
            "type": "usage",
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
            },
        },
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
            if (
                exc.code == "invalid_state"
                and exc.message == "provider_queue_full"
            ):
                await asyncio.sleep(0.001)
                continue
            raise


async def _emit_text_async(
    rt: AsyncRuntime,
    request_id: int,
    text: str,
    *,
    input_tokens: int = 1,
    output_tokens: int = 1,
) -> None:
    await _emit_with_retry_async(
        rt, request_id, {"type": "text_delta", "delta": text}
    )
    await _emit_with_retry_async(
        rt,
        request_id,
        {
            "type": "usage",
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
            },
        },
    )
    await _emit_with_retry_async(
        rt, request_id, {"type": "finish", "reason": "stop"}
    )
    await rt.provider_complete(request_id)


async def _emit_calls_async(
    rt: AsyncRuntime,
    request_id: int,
    calls: list[tuple[str, dict[str, Any]]],
    *,
    input_tokens: int = 2,
    output_tokens: int = 1,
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
                    arguments, ensure_ascii=False, separators=(",", ":")
                ),
            },
        )
    await _emit_with_retry_async(
        rt,
        request_id,
        {
            "type": "usage",
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
            },
        },
    )
    await _emit_with_retry_async(
        rt, request_id, {"type": "finish", "reason": "tool_calls"}
    )
    await rt.provider_complete(request_id)


def _pump_sync(
    rt: Runtime,
    session: Any,
    responder: Any,
    on_event: Any = None,
) -> list[dict[str, Any]]:
    stream = session.events()
    events: list[dict[str, Any]] = []
    try:
        while True:
            batch = stream.next_batch()
            for event in batch:
                events.append(event)
                if event["type"] == "provider.request":
                    responder(rt, event)
                if on_event is not None:
                    on_event(rt, session, event)
                if event["type"] in _TERMINALS:
                    return events
    finally:
        stream.close()


async def _pump_async(
    rt: AsyncRuntime,
    session: Any,
    responder: Any,
    on_event: Any = None,
) -> list[dict[str, Any]]:
    stream = session.events()
    events: list[dict[str, Any]] = []
    try:
        async for event in stream:
            events.append(event)
            if event["type"] == "provider.request":
                await responder(rt, event)
            if on_event is not None:
                await on_event(rt, session, event)
            if event["type"] in _TERMINALS:
                return events
        raise AssertionError("stream ended before a terminal event")
    finally:
        await stream.aclose()


def _emit_with_queue_resend_sync(
    rt: Runtime,
    stream: EventStream,
    request_id: int,
    chunk: dict[str, Any],
    collected: list[dict[str, Any]],
) -> bool:
    """Emit a chunk, polling the stream to relieve backpressure on full queue."""
    saw_full = False
    while True:
        try:
            rt.provider_emit(request_id, chunk)
            return saw_full
        except AxiomError as exc:
            if (
                exc.code == "invalid_state"
                and exc.message == "provider_queue_full"
            ):
                saw_full = True
                batch = stream.poll(0)
                if batch:
                    collected.extend(batch)
                time.sleep(0.001)
                continue
            raise


async def _emit_with_queue_resend_async(
    rt: AsyncRuntime,
    stream: AsyncEventStream,
    request_id: int,
    chunk: dict[str, Any],
    collected: list[dict[str, Any]],
) -> bool:
    saw_full = False
    while True:
        try:
            await rt.provider_emit(request_id, chunk)
            return saw_full
        except AxiomError as exc:
            if (
                exc.code == "invalid_state"
                and exc.message == "provider_queue_full"
            ):
                saw_full = True
                event = await asyncio.wait_for(stream.__anext__(), 2.0)
                collected.append(event)
                await asyncio.sleep(0.001)
                continue
            raise


class SyncBehaviorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    @staticmethod
    def _safe_shutdown(rt: Runtime) -> None:
        try:
            rt.shutdown()
        except _SAFE_ERRORS:
            pass

    def _runtime(self, config: dict[str, Any] | None = None) -> Runtime:
        rt = Runtime({} if config is None else config)
        self.addCleanup(self._safe_shutdown, rt)
        rt.register_provider_bridge({"id": "script"})
        return rt

    def test_manual_host_tool_full_loop(self) -> None:
        rt = self._runtime()
        rt.register_host_tool(ECHO_SPEC)
        session = rt.create_session({"profile": _profile(["echo"])})

        def responder(runtime: Runtime, event: dict[str, Any]) -> None:
            data = event["data"]
            request_id = int(data["request_id"])
            messages = data["request"].get("messages") or []
            has_tool = any(
                isinstance(message, dict) and message.get("role") == "tool"
                for message in messages
            )
            if has_tool:
                _emit_text_sync(
                    runtime,
                    request_id,
                    "AxIom",
                    input_tokens=5,
                    output_tokens=1,
                )
            else:
                _emit_calls_sync(
                    runtime,
                    request_id,
                    [("echo", {"text": "AxIom"})],
                    input_tokens=3,
                    output_tokens=2,
                )

        def on_event(
            runtime: Runtime, _session: Any, event: dict[str, Any]
        ) -> None:
            if event["type"] == "tool.invocation_requested":
                data = event["data"]
                runtime.complete_tool(
                    int(data["invocation_id"]),
                    {"is_error": False, "result": data["arguments"]["text"]},
                )

        session.submit({"text": "回显 AxIom"})
        events = _pump_sync(rt, session, responder, on_event)
        self.assertEqual(
            [event["type"] for event in events],
            [
                "session.created",
                "turn.started",
                "iteration.started",
                "provider.request",
                "message.completed",
                "tool.invocation_requested",
                "tool.completed",
                "iteration.started",
                "provider.request",
                "text.delta",
                "message.completed",
                "turn.completed",
            ],
        )
        terminal = events[-1]["data"]
        self.assertEqual(terminal["reason"], "complete")
        self.assertEqual(
            terminal["final_message"]["content"][0]["text"], "AxIom"
        )
        self.assertEqual(
            terminal["usage"], {"input_tokens": 8, "output_tokens": 3}
        )
        exported = session.export_messages()
        self.assertEqual(
            [message["role"] for message in exported],
            ["user", "assistant", "tool", "assistant"],
        )
        self.assertEqual(
            exported[-1]["content"][0]["text"], "AxIom"
        )

    def test_provider_queue_full_resends_same_chunk(self) -> None:
        rt = self._runtime({"event_capacity": 4})
        session = rt.create_session({"profile": _profile()})
        stream = session.events()
        self.addCleanup(stream.close)
        session.submit({"text": "go"})

        collected: list[dict[str, Any]] = []
        request_event: dict[str, Any] | None = None
        deadline = time.monotonic() + 5.0
        while request_event is None:
            batch = stream.poll(200)
            if batch:
                collected.extend(batch)
                request_event = next(
                    (
                        event
                        for event in batch
                        if event["type"] == "provider.request"
                    ),
                    None,
                )
            if time.monotonic() > deadline:
                self.fail("provider.request was not delivered")
        request_id = int(request_event["data"]["request_id"])
        deltas = [f"d{index}" for index in range(32)]
        saw_full = False
        for delta in deltas:
            saw_full |= _emit_with_queue_resend_sync(
                rt,
                stream,
                request_id,
                {"type": "text_delta", "delta": delta},
                collected,
            )
        saw_full |= _emit_with_queue_resend_sync(
            rt,
            stream,
            request_id,
            {
                "type": "usage",
                "usage": {"input_tokens": 1, "output_tokens": 1},
            },
            collected,
        )
        saw_full |= _emit_with_queue_resend_sync(
            rt,
            stream,
            request_id,
            {"type": "finish", "reason": "stop"},
            collected,
        )
        rt.provider_complete(request_id)
        self.assertTrue(saw_full, "provider queue never reported full")
        deadline = time.monotonic() + 5.0
        while not any(
            event["type"] in _TERMINALS for event in collected
        ):
            batch = stream.poll(200)
            if batch:
                collected.extend(batch)
            if time.monotonic() > deadline:
                self.fail("turn did not reach a terminal event")
        terminal = next(
            event for event in collected if event["type"] in _TERMINALS
        )
        self.assertEqual(terminal["type"], "turn.completed")
        self.assertEqual(
            terminal["data"]["final_message"]["content"][0]["text"],
            "".join(deltas),
        )
        text_events = [
            event["data"]["delta"]
            for event in collected
            if event["type"] == "text.delta"
        ]
        self.assertEqual(text_events, deltas)

    def test_tool_progress_queue_full_resends_same_delta(self) -> None:
        rt = self._runtime({"event_capacity": 4})
        rt.register_host_tool(ECHO_SPEC)
        session = rt.create_session({"profile": _profile(["echo"])})
        stream = session.events()
        self.addCleanup(stream.close)
        session.submit({"text": "go"})

        collected: list[dict[str, Any]] = []
        invocation_id: int | None = None
        deadline = time.monotonic() + 5.0
        while invocation_id is None:
            batch = stream.poll(200)
            if batch:
                for event in batch:
                    collected.append(event)
                    if event["type"] == "provider.request":
                        _emit_calls_sync(
                            rt,
                            int(event["data"]["request_id"]),
                            [("echo", {"text": "hi"})],
                        )
                    elif event["type"] == "tool.invocation_requested":
                        invocation_id = int(
                            event["data"]["invocation_id"]
                        )
            if time.monotonic() > deadline:
                self.fail("tool invocation was not delivered")
        deltas = [f"p{index}" for index in range(24)]
        saw_full = False
        for delta in deltas:
            while True:
                try:
                    rt.tool_progress(invocation_id, delta)
                    break
                except AxiomError as exc:
                    if (
                        exc.code == "invalid_state"
                        and exc.message == "tool_progress_queue_full"
                    ):
                        saw_full = True
                        batch = stream.poll(0)
                        if batch:
                            collected.extend(batch)
                        time.sleep(0.001)
                        continue
                    raise
        self.assertTrue(saw_full, "tool progress queue never reported full")
        rt.complete_tool(
            invocation_id, {"is_error": False, "result": "hi"}
        )
        while not any(event["type"] in _TERMINALS for event in collected):
            batch = stream.poll(200)
            if batch:
                for event in batch:
                    collected.append(event)
                    if event["type"] == "provider.request":
                        _emit_text_sync(
                            rt, int(event["data"]["request_id"]), "done"
                        )
            if time.monotonic() > deadline:
                self.fail("turn did not reach a terminal event")
        terminal = next(
            event for event in collected if event["type"] in _TERMINALS
        )
        self.assertEqual(terminal["type"], "turn.completed")
        completed = [
            event
            for event in collected
            if event["type"] == "tool.completed"
        ]
        self.assertEqual(len(completed), 1)
        progress = [
            event["data"]["delta"]
            for event in collected
            if event["type"] == "tool.progress"
        ]
        self.assertEqual(progress, deltas)
        self.assertTrue(
            all(
                event["seq"] < completed[0]["seq"]
                for event in collected
                if event["type"] == "tool.progress"
            )
        )

    def test_hook_erroneous_responses_are_correctable(self) -> None:
        rt = self._runtime()
        rt.register_hook({"kind": "prompt_source"})
        session = rt.create_session({"profile": _profile()})
        seen_system = False

        def responder(runtime: Runtime, event: dict[str, Any]) -> None:
            nonlocal seen_system
            data = event["data"]
            messages = data["request"].get("messages") or []
            seen_system = any(
                part.get("type") == "text" and part.get("text") == "S"
                for message in messages
                if isinstance(message, dict)
                for part in (message.get("content") or [])
                if isinstance(part, dict)
            )
            _emit_text_sync(runtime, int(data["request_id"]), "done")

        def on_event(
            runtime: Runtime, _session: Any, event: dict[str, Any]
        ) -> None:
            if event["type"] != "hook.request":
                return
            request_id = int(event["data"]["request_id"])
            with self.assertRaises(AxiomError) as wrong:
                runtime.hook_respond(
                    request_id, {"result": {"arguments": {}}}
                )
            self.assertEqual(wrong.exception.code, "invalid_argument")
            with self.assertRaises(AxiomError) as neither:
                runtime.hook_respond(request_id, {})
            self.assertEqual(neither.exception.code, "invalid_argument")
            with self.assertRaises(AxiomError) as both:
                runtime.hook_respond(
                    request_id,
                    {
                        "result": {"fragments": []},
                        "error": {
                            "code": "invalid_argument",
                            "message": "both",
                        },
                    },
                )
            self.assertEqual(both.exception.code, "invalid_argument")
            with self.assertRaises(AxiomError) as unknown:
                runtime.hook_respond(
                    999, {"result": {"fragments": []}}
                )
            self.assertEqual(unknown.exception.code, "not_found")
            runtime.hook_respond(
                request_id,
                {
                    "result": {
                        "fragments": [
                            {
                                "role": "system",
                                "content": [
                                    {"type": "text", "text": "S"}
                                ],
                                "tool_calls": [],
                            }
                        ]
                    }
                },
            )
            with self.assertRaises(AxiomError) as duplicate:
                runtime.hook_respond(
                    request_id, {"result": {"fragments": []}}
                )
            self.assertEqual(duplicate.exception.code, "not_found")

        session.submit({"text": "go"})
        events = _pump_sync(rt, session, responder, on_event)
        self.assertTrue(seen_system)
        self.assertEqual(events[-1]["type"], "turn.completed")

    def test_hook_error_response_fails_turn_without_history(self) -> None:
        rt = self._runtime()
        rt.register_host_tool(ECHO_SPEC)
        rt.register_hook({"kind": "on_tool_call"})
        session = rt.create_session({"profile": _profile(["echo"])})

        def responder(runtime: Runtime, event: dict[str, Any]) -> None:
            data = event["data"]
            _emit_calls_sync(
                runtime,
                int(data["request_id"]),
                [("echo", {"text": "x"})],
            )

        def on_event(
            runtime: Runtime, _session: Any, event: dict[str, Any]
        ) -> None:
            if event["type"] == "hook.request":
                runtime.hook_respond(
                    int(event["data"]["request_id"]),
                    {
                        "error": {
                            "code": "invalid_argument",
                            "message": "blocked",
                        }
                    },
                )

        session.submit({"text": "go"})
        events = _pump_sync(rt, session, responder, on_event)
        self.assertEqual(events[-1]["type"], "turn.failed")
        error = events[-1]["data"]["error"]
        self.assertEqual(error["code"], "invalid_argument")
        self.assertEqual(error["message"], "blocked")
        self.assertFalse(
            any(
                event["type"] == "tool.invocation_requested"
                for event in events
            )
        )
        self.assertEqual(session.export_messages(), [])


class AsyncBehaviorTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    @staticmethod
    async def _safe_shutdown(rt: AsyncRuntime) -> None:
        try:
            await rt.shutdown()
        except _SAFE_ERRORS:
            pass

    async def _runtime(
        self, config: dict[str, Any] | None = None
    ) -> AsyncRuntime:
        rt = AsyncRuntime({} if config is None else config)
        self.addAsyncCleanup(self._safe_shutdown, rt)
        await rt.register_provider_bridge({"id": "script"})
        return rt

    async def test_manual_host_tool_full_loop(self) -> None:
        rt = await self._runtime()
        await rt.register_host_tool(ECHO_SPEC)
        session = await rt.create_session(
            {"profile": _profile(["echo"])}
        )

        async def responder(
            runtime: AsyncRuntime, event: dict[str, Any]
        ) -> None:
            data = event["data"]
            request_id = int(data["request_id"])
            messages = data["request"].get("messages") or []
            has_tool = any(
                isinstance(message, dict) and message.get("role") == "tool"
                for message in messages
            )
            if has_tool:
                await _emit_text_async(
                    runtime,
                    request_id,
                    "AxIom",
                    input_tokens=5,
                    output_tokens=1,
                )
            else:
                await _emit_calls_async(
                    runtime,
                    request_id,
                    [("echo", {"text": "AxIom"})],
                    input_tokens=3,
                    output_tokens=2,
                )

        async def on_event(
            runtime: AsyncRuntime,
            _session: Any,
            event: dict[str, Any],
        ) -> None:
            if event["type"] == "tool.invocation_requested":
                data = event["data"]
                await runtime.complete_tool(
                    int(data["invocation_id"]),
                    {"is_error": False, "result": data["arguments"]["text"]},
                )

        await session.submit({"text": "回显 AxIom"})
        events = await _pump_async(rt, session, responder, on_event)
        self.assertEqual(
            [event["type"] for event in events],
            [
                "session.created",
                "turn.started",
                "iteration.started",
                "provider.request",
                "message.completed",
                "tool.invocation_requested",
                "tool.completed",
                "iteration.started",
                "provider.request",
                "text.delta",
                "message.completed",
                "turn.completed",
            ],
        )
        terminal = events[-1]["data"]
        self.assertEqual(terminal["reason"], "complete")
        self.assertEqual(
            terminal["final_message"]["content"][0]["text"], "AxIom"
        )
        self.assertEqual(
            terminal["usage"], {"input_tokens": 8, "output_tokens": 3}
        )
        exported = await session.export_messages()
        self.assertEqual(
            [message["role"] for message in exported],
            ["user", "assistant", "tool", "assistant"],
        )
        self.assertEqual(exported[-1]["content"][0]["text"], "AxIom")

    async def test_provider_queue_full_resends_same_chunk(self) -> None:
        rt = await self._runtime({"event_capacity": 4})
        session = await rt.create_session({"profile": _profile()})
        stream = session.events()
        await session.submit({"text": "go"})

        collected: list[dict[str, Any]] = []
        request_event: dict[str, Any] | None = None
        deadline = time.monotonic() + 5.0
        while request_event is None:
            event = await asyncio.wait_for(stream.__anext__(), 5.0)
            collected.append(event)
            if event["type"] == "provider.request":
                request_event = event
            if time.monotonic() > deadline:
                self.fail("provider.request was not delivered")
        request_id = int(request_event["data"]["request_id"])
        deltas = [f"d{index}" for index in range(32)]
        saw_full = False
        for delta in deltas:
            saw_full |= await _emit_with_queue_resend_async(
                rt,
                stream,
                request_id,
                {"type": "text_delta", "delta": delta},
                collected,
            )
        saw_full |= await _emit_with_queue_resend_async(
            rt,
            stream,
            request_id,
            {
                "type": "usage",
                "usage": {"input_tokens": 1, "output_tokens": 1},
            },
            collected,
        )
        saw_full |= await _emit_with_queue_resend_async(
            rt,
            stream,
            request_id,
            {"type": "finish", "reason": "stop"},
            collected,
        )
        await rt.provider_complete(request_id)
        self.assertTrue(saw_full, "provider queue never reported full")
        deadline = time.monotonic() + 5.0
        while not any(
            event["type"] in _TERMINALS for event in collected
        ):
            event = await asyncio.wait_for(stream.__anext__(), 5.0)
            collected.append(event)
            if time.monotonic() > deadline:
                self.fail("turn did not reach a terminal event")
        await stream.aclose()
        terminal = next(
            event for event in collected if event["type"] in _TERMINALS
        )
        self.assertEqual(terminal["type"], "turn.completed")
        self.assertEqual(
            terminal["data"]["final_message"]["content"][0]["text"],
            "".join(deltas),
        )
        text_events = [
            event["data"]["delta"]
            for event in collected
            if event["type"] == "text.delta"
        ]
        self.assertEqual(text_events, deltas)

    async def test_tool_progress_queue_full_resends_same_delta(self) -> None:
        rt = await self._runtime({"event_capacity": 4})
        await rt.register_host_tool(ECHO_SPEC)
        session = await rt.create_session(
            {"profile": _profile(["echo"])}
        )
        stream = session.events()
        await session.submit({"text": "go"})

        collected: list[dict[str, Any]] = []
        invocation_id: int | None = None
        while invocation_id is None:
            event = await asyncio.wait_for(stream.__anext__(), 5.0)
            collected.append(event)
            if event["type"] == "provider.request":
                await _emit_calls_async(
                    rt,
                    int(event["data"]["request_id"]),
                    [("echo", {"text": "hi"})],
                )
            elif event["type"] == "tool.invocation_requested":
                invocation_id = int(event["data"]["invocation_id"])
        deltas = [f"p{index}" for index in range(24)]
        saw_full = False
        for delta in deltas:
            while True:
                try:
                    await rt.tool_progress(invocation_id, delta)
                    break
                except AxiomError as exc:
                    if (
                        exc.code == "invalid_state"
                        and exc.message == "tool_progress_queue_full"
                    ):
                        saw_full = True
                        event = await asyncio.wait_for(
                            stream.__anext__(), 2.0
                        )
                        collected.append(event)
                        await asyncio.sleep(0.001)
                        continue
                    raise
        self.assertTrue(saw_full, "tool progress queue never reported full")
        await rt.complete_tool(
            invocation_id, {"is_error": False, "result": "hi"}
        )
        deadline = time.monotonic() + 5.0
        while not any(event["type"] in _TERMINALS for event in collected):
            event = await asyncio.wait_for(stream.__anext__(), 5.0)
            collected.append(event)
            if event["type"] == "provider.request":
                await _emit_text_async(
                    rt, int(event["data"]["request_id"]), "done"
                )
            if time.monotonic() > deadline:
                self.fail("turn did not reach a terminal event")
        await stream.aclose()
        terminal = next(
            event for event in collected if event["type"] in _TERMINALS
        )
        self.assertEqual(terminal["type"], "turn.completed")
        completed = [
            event
            for event in collected
            if event["type"] == "tool.completed"
        ]
        self.assertEqual(len(completed), 1)
        progress = [
            event["data"]["delta"]
            for event in collected
            if event["type"] == "tool.progress"
        ]
        self.assertEqual(progress, deltas)
        self.assertTrue(
            all(
                event["seq"] < completed[0]["seq"]
                for event in collected
                if event["type"] == "tool.progress"
            )
        )

    async def test_hook_erroneous_responses_are_correctable(self) -> None:
        rt = await self._runtime()
        await rt.register_hook({"kind": "prompt_source"})
        session = await rt.create_session({"profile": _profile()})
        seen_system = False

        async def responder(
            runtime: AsyncRuntime, event: dict[str, Any]
        ) -> None:
            nonlocal seen_system
            data = event["data"]
            messages = data["request"].get("messages") or []
            seen_system = any(
                part.get("type") == "text" and part.get("text") == "S"
                for message in messages
                if isinstance(message, dict)
                for part in (message.get("content") or [])
                if isinstance(part, dict)
            )
            await _emit_text_async(
                runtime, int(data["request_id"]), "done"
            )

        async def on_event(
            runtime: AsyncRuntime,
            _session: Any,
            event: dict[str, Any],
        ) -> None:
            if event["type"] != "hook.request":
                return
            request_id = int(event["data"]["request_id"])
            with self.assertRaises(AxiomError) as wrong:
                await runtime.hook_respond(
                    request_id, {"result": {"arguments": {}}}
                )
            self.assertEqual(wrong.exception.code, "invalid_argument")
            with self.assertRaises(AxiomError) as neither:
                await runtime.hook_respond(request_id, {})
            self.assertEqual(neither.exception.code, "invalid_argument")
            with self.assertRaises(AxiomError) as both:
                await runtime.hook_respond(
                    request_id,
                    {
                        "result": {"fragments": []},
                        "error": {
                            "code": "invalid_argument",
                            "message": "both",
                        },
                    },
                )
            self.assertEqual(both.exception.code, "invalid_argument")
            with self.assertRaises(AxiomError) as unknown:
                await runtime.hook_respond(
                    999, {"result": {"fragments": []}}
                )
            self.assertEqual(unknown.exception.code, "not_found")
            await runtime.hook_respond(
                request_id,
                {
                    "result": {
                        "fragments": [
                            {
                                "role": "system",
                                "content": [
                                    {"type": "text", "text": "S"}
                                ],
                                "tool_calls": [],
                            }
                        ]
                    }
                },
            )
            with self.assertRaises(AxiomError) as duplicate:
                await runtime.hook_respond(
                    request_id, {"result": {"fragments": []}}
                )
            self.assertEqual(duplicate.exception.code, "not_found")

        await session.submit({"text": "go"})
        events = await _pump_async(rt, session, responder, on_event)
        self.assertTrue(seen_system)
        self.assertEqual(events[-1]["type"], "turn.completed")

    async def test_hook_error_response_fails_turn_without_history(self) -> None:
        rt = await self._runtime()
        await rt.register_host_tool(ECHO_SPEC)
        await rt.register_hook({"kind": "on_tool_call"})
        session = await rt.create_session(
            {"profile": _profile(["echo"])}
        )

        async def responder(
            runtime: AsyncRuntime, event: dict[str, Any]
        ) -> None:
            data = event["data"]
            await _emit_calls_async(
                runtime,
                int(data["request_id"]),
                [("echo", {"text": "x"})],
            )

        async def on_event(
            runtime: AsyncRuntime,
            _session: Any,
            event: dict[str, Any],
        ) -> None:
            if event["type"] == "hook.request":
                await runtime.hook_respond(
                    int(event["data"]["request_id"]),
                    {
                        "error": {
                            "code": "invalid_argument",
                            "message": "blocked",
                        }
                    },
                )

        await session.submit({"text": "go"})
        events = await _pump_async(rt, session, responder, on_event)
        self.assertEqual(events[-1]["type"], "turn.failed")
        error = events[-1]["data"]["error"]
        self.assertEqual(error["code"], "invalid_argument")
        self.assertEqual(error["message"], "blocked")
        self.assertFalse(
            any(
                event["type"] == "tool.invocation_requested"
                for event in events
            )
        )
        self.assertEqual(await session.export_messages(), [])


if __name__ == "__main__":
    unittest.main()
