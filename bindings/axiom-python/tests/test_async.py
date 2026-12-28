"""Step 3 tests: asyncio runtime, session, and event stream facades."""

from __future__ import annotations

import asyncio
import threading
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any

import helpers
from axiom_agent import (
    AsyncEventStream,
    AsyncRuntime,
    AsyncSession,
    AxiomError,
)

PROFILE: dict[str, Any] = {
    "provider_id": "script",
    "model": "fixture",
    "tools": [],
}


class _CountingExecutor(ThreadPoolExecutor):
    def __init__(self, max_workers: int) -> None:
        super().__init__(max_workers=max_workers)
        self.submissions = 0

    def submit(
        self, fn: Any, /, *args: Any, **kwargs: Any
    ) -> Future[Any]:
        self.submissions += 1
        return super().submit(fn, *args, **kwargs)


async def _emit_with_retry(
    runtime: AsyncRuntime, request_id: int, chunk: dict[str, Any]
) -> None:
    while True:
        try:
            await runtime.provider_emit(request_id, chunk)
            return
        except AxiomError as exc:
            if exc.code == "invalid_state" and exc.message == "provider_queue_full":
                await asyncio.sleep(0.001)
                continue
            raise


class AsyncRuntimeTestCase(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        helpers.ensure_native_library_env()

    async def _new_runtime(self) -> AsyncRuntime:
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

    async def _respond_text(
        self, rt: AsyncRuntime, request_id: int, text: str = "ok"
    ) -> None:
        await _emit_with_retry(
            rt, request_id, {"type": "text_delta", "delta": text}
        )
        await _emit_with_retry(
            rt, request_id, {"type": "finish", "reason": "stop"}
        )
        await rt.provider_complete(request_id)

    async def _pump_text_turn(
        self,
        rt: AsyncRuntime,
        stream: AsyncEventStream,
        *,
        requests: list[dict[str, Any]] | None = None,
        final_text: str = "ok",
    ) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        while True:
            event = await asyncio.wait_for(stream.__anext__(), 5.0)
            events.append(event)
            if event["type"] == "provider.request":
                request = event["data"]["request"]
                if requests is not None:
                    requests.append(request)
                await self._respond_text(
                    rt, int(event["data"]["request_id"]), final_text
                )
            if event["type"] in {
                "turn.completed",
                "turn.failed",
                "turn.cancelled",
            }:
                return events

    async def test_sync_api_over_async_runtime_and_ticker_during_poll(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        self.assertIsInstance(session, AsyncSession)
        self.assertEqual(session.id, 1)
        self.assertEqual(await rt.list_sessions(), [1])
        infos = await rt.list_session_infos()
        self.assertEqual([info["session_id"] for info in infos], [1])
        self.assertEqual(infos[0]["profile"]["provider_id"], "script")

        stream = session.events(0)
        turn_id = await session.submit({"text": "hello"})
        self.assertGreater(turn_id, 0)
        events = await self._pump_text_turn(rt, stream, final_text="world")
        self.assertEqual(events[-1]["type"], "turn.completed")
        self.assertEqual(
            events[-1]["data"]["final_message"]["content"][0]["text"], "world"
        )
        self.assertEqual(
            [m["role"] for m in await session.export_messages()],
            ["user", "assistant"],
        )

        await stream.aclose()
        # Empty stream: __anext__ blocks in 50ms poll workers while the loop
        # keeps running a ticker.
        idle = session.events(events[-1]["seq"])
        ticks = 0
        stop = False

        async def ticker() -> None:
            nonlocal ticks
            while not stop:
                ticks += 1
                await asyncio.sleep(0.005)

        ticker_task = asyncio.create_task(ticker())
        pending = asyncio.create_task(idle.__anext__())
        await asyncio.sleep(0.12)
        self.assertFalse(pending.done())
        self.assertGreaterEqual(ticks, 5)
        self.assertFalse(stop)
        await idle.aclose()
        with self.assertRaises(StopAsyncIteration):
            await pending
        stop = True
        await ticker_task

    async def test_blocked_poll_and_shutdown_keep_loop_alive(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        first = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(first["type"], "session.created")

        ticks = 0
        stop = False

        async def ticker() -> None:
            nonlocal ticks
            while not stop:
                ticks += 1
                await asyncio.sleep(0)

        ticker_task = asyncio.create_task(ticker())
        pending = asyncio.create_task(stream.__anext__())
        await asyncio.sleep(0.08)
        self.assertFalse(pending.done())
        self.assertGreater(ticks, 0)

        await asyncio.wait_for(rt.shutdown(), 5.0)
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(pending, 5.0)
        self.assertGreater(ticks, 0)
        stop = True
        await ticker_task
        await stream.aclose()
        await rt.shutdown()
        with self.assertRaises(AxiomError) as ctx:
            await rt.list_sessions()
        self.assertEqual(ctx.exception.code, "invalid_state")
        self.assertIn("closed", ctx.exception.message)

    async def test_concurrent_anext_rejected_and_cancelled_waiter_reads_pending(
        self,
    ) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        first = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(first["seq"], 1)

        # Start a poll worker; cancel only the waiter; the worker stays active.
        waiter = asyncio.create_task(stream.__anext__())
        for _ in range(200):
            if stream._worker_active:
                break
            await asyncio.sleep(0.001)
        self.assertTrue(stream._worker_active)
        with self.assertRaises(AxiomError) as ctx:
            await stream.__anext__()
        self.assertEqual(ctx.exception.code, "invalid_state")
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        self.assertTrue(stream._worker_active)

        # The cancelled waiter released its claim: the replacement caller
        # attaches to the in-flight worker and receives the next event.
        await session.submit({"text": "pending"})
        event = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(event["seq"], 2)
        self.assertEqual(event["type"], "turn.started")
        await asyncio.wait_for(rt.shutdown(), 5.0)
        await stream.aclose()

    async def test_wait_for_timeout_retry_does_not_raise_in_flight_poll(
        self,
    ) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        first = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(first["seq"], 1)
        for _ in range(4):
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(stream.__anext__(), 0.01)
        await session.submit({"text": "after"})
        event = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(event["type"], "turn.started")
        await stream.aclose()
        await asyncio.wait_for(rt.shutdown(), 5.0)

    async def test_aclose_waits_for_worker_after_waiter_cancelled(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        first = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(first["seq"], 1)

        waiter = asyncio.create_task(stream.__anext__())
        for _ in range(200):
            if stream._worker_active:
                break
            await asyncio.sleep(0.001)
        self.assertTrue(stream._worker_active)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter

        close_task = asyncio.create_task(stream.aclose())
        self.assertFalse(close_task.done())
        await asyncio.wait_for(close_task, 5.0)
        self.assertEqual(stream._state, "closed")
        self.assertIsNone(stream._core)
        with self.assertRaises(StopAsyncIteration):
            await stream.__anext__()
        await stream.aclose()
        await asyncio.wait_for(rt.shutdown(), 5.0)

    async def test_pending_error_survives_cancelled_waiter(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        first = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(first["seq"], 1)

        waiter = asyncio.create_task(stream.__anext__())
        for _ in range(200):
            if stream._worker_active:
                break
            await asyncio.sleep(0.001)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        await rt.delete_session(session.id)
        for _ in range(500):
            if not stream._worker_active:
                break
            await asyncio.sleep(0.001)
        self.assertFalse(stream._worker_active)
        with self.assertRaises(AxiomError) as ctx:
            await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(ctx.exception.code, "invalid_state")
        await stream.aclose()
        await asyncio.wait_for(rt.shutdown(), 5.0)

    async def test_aclose_then_resubscribe_by_cursor(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        event1 = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(event1["seq"], 1)
        await stream.aclose()
        with self.assertRaises(StopAsyncIteration):
            await stream.__anext__()

        replay = session.events(0)
        replayed = await asyncio.wait_for(replay.__anext__(), 5.0)
        self.assertEqual(replayed["seq"], 1)
        self.assertEqual(replayed["type"], "session.created")
        await replay.aclose()

        after = session.events(1)
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(after.__anext__(), 0.01)
        await after.aclose()
        await asyncio.wait_for(rt.shutdown(), 5.0)

    async def test_cross_loop_use_rejected(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        await asyncio.wait_for(stream.__anext__(), 5.0)

        async def other_loop_checks() -> list[str]:
            codes: list[str] = []
            for coro in (
                rt.list_sessions(),
                session.submit({"text": "x"}),
                stream.__anext__(),
                rt.shutdown(),
            ):
                try:
                    await coro
                except AxiomError as exc:
                    codes.append(exc.code)
            return codes

        result: dict[str, Any] = {}

        def run_other_loop() -> None:
            result["codes"] = asyncio.run(other_loop_checks())

        thread = threading.Thread(target=run_other_loop)
        thread.start()
        thread.join(5.0)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result["codes"], ["invalid_state"] * 4)

        # Original loop still works and can shut down.
        self.assertEqual(await rt.list_sessions(), [session.id])
        await stream.aclose()
        await asyncio.wait_for(rt.shutdown(), 5.0)

    async def test_cancelled_aclose_waiter_does_not_cancel_shared_cleanup(
        self,
    ) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        await asyncio.wait_for(stream.__anext__(), 5.0)
        waiter = asyncio.create_task(stream.__anext__())
        for _ in range(200):
            if stream._worker_active:
                break
            await asyncio.sleep(0.001)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter

        first = asyncio.create_task(stream.aclose())
        second = asyncio.create_task(stream.aclose())
        await asyncio.sleep(0)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        await asyncio.wait_for(second, 5.0)
        self.assertEqual(stream._state, "closed")
        await stream.aclose()
        await asyncio.wait_for(rt.shutdown(), 5.0)

    async def test_cancelled_shutdown_waiter_does_not_cancel_shared_cleanup(
        self,
    ) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        await asyncio.wait_for(stream.__anext__(), 5.0)
        pending = asyncio.create_task(stream.__anext__())

        first = asyncio.create_task(rt.shutdown())
        second = asyncio.create_task(rt.shutdown())
        await asyncio.sleep(0)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        await asyncio.wait_for(second, 5.0)
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(pending, 5.0)
        await rt.shutdown()
        self.assertEqual(session.id, 1)
        with self.assertRaises(AxiomError) as ctx:
            await rt.list_sessions()
        self.assertEqual(ctx.exception.code, "invalid_state")

    async def test_async_context_manager_idempotent_cleanup(self) -> None:
        async with AsyncRuntime({}) as rt:
            await rt.register_provider_bridge({"id": "script"})
            session = await rt.create_session({"profile": PROFILE})
            stream = session.events(0)
            event = await asyncio.wait_for(stream.__anext__(), 5.0)
            self.assertEqual(event["seq"], 1)
            idle = asyncio.create_task(stream.__anext__())
            await asyncio.sleep(0.01)
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(idle, 5.0)
        await stream.aclose()
        await rt.shutdown()
        with self.assertRaises(AxiomError) as ctx:
            await rt.create_session({"profile": PROFILE})
        self.assertEqual(ctx.exception.code, "invalid_state")
        self.assertIn("closed", ctx.exception.message)

    async def test_idle_stream_poll_uses_dedicated_executor(self) -> None:
        loop = asyncio.get_running_loop()
        counting = _CountingExecutor(max_workers=1)
        loop.set_default_executor(counting)
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        first = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(first["type"], "session.created")

        baseline = counting.submissions
        task = asyncio.create_task(stream.__anext__())
        await asyncio.sleep(0.05)
        self.assertEqual(counting.submissions, baseline)
        sessions = await asyncio.wait_for(rt.list_sessions(), 5.0)
        self.assertEqual(sessions, [session.id])
        self.assertEqual(counting.submissions, baseline + 1)

        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await stream.aclose()
        await rt.shutdown()

    async def test_control_plane_stays_responsive_with_many_idle_streams(
        self,
    ) -> None:
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        rt = await self._new_runtime()
        sessions = [
            await rt.create_session({"profile": PROFILE}) for _ in range(8)
        ]
        streams = [session.events(0) for session in sessions]
        for stream in streams:
            first = await asyncio.wait_for(stream.__anext__(), 5.0)
            self.assertEqual(first["type"], "session.created")

        tasks = [asyncio.create_task(stream.__anext__()) for stream in streams]
        await asyncio.sleep(0.05)
        session_ids = sorted(await asyncio.wait_for(rt.list_sessions(), 0.25))
        self.assertEqual(session_ids, sorted(session.id for session in sessions))

        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for stream in streams:
            await stream.aclose()
        await rt.shutdown()

    async def test_shutdown_joins_poll_executor_threads(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        stream = session.events(0)
        first = await asyncio.wait_for(stream.__anext__(), 5.0)
        self.assertEqual(first["type"], "session.created")
        pending = asyncio.create_task(stream.__anext__())
        await asyncio.sleep(0.05)

        await asyncio.wait_for(rt.shutdown(), 5.0)
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(pending, 5.0)
        await stream.aclose()
        self.assertEqual(
            [
                thread.name
                for thread in threading.enumerate()
                if thread.name.startswith("axiom-stream-poll")
            ],
            [],
        )

    async def test_restore_delete_and_context(self) -> None:
        rt = await self._new_runtime()
        session = await rt.create_session({"profile": PROFILE})
        await session.set_context("ctx")
        await session.set_context(None)
        with self.assertRaises(AxiomError) as ctx:
            await session.set_context("bad\x00")
        self.assertEqual(ctx.exception.code, "invalid_argument")
        await rt.delete_session(session.id)
        self.assertEqual(await rt.list_sessions(), [])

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
        restored = await rt.restore_session(
            {
                "session_id": 10,
                "profile": PROFILE,
                "messages": history,
            }
        )
        self.assertEqual(restored.id, 10)
        self.assertEqual(await restored.export_messages(), history)
        self.assertEqual(await rt.list_sessions(), [10])
        await asyncio.wait_for(rt.shutdown(), 5.0)


if __name__ == "__main__":
    unittest.main()
