"""Bounded handler executor, handler registry, and tool contexts.

Synchronous and asynchronous runtimes each own one lazily started executor
with four workers and a bounded queue of 64 items shared by tool handlers and
approvals. Work items are tagged with their owning controlled session so a
session close can discard only its unstarted work and signal its tokens.
"""

from __future__ import annotations

import asyncio
import threading
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any

_ISOLATED_ERRORS = (Exception,)


class CancelSignal:
    """Cooperative cancellation state shared by sync and async contexts."""

    __slots__ = ("async_event", "loop", "thread_event")

    def __init__(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        self.thread_event = threading.Event()
        self.loop = loop
        self.async_event: asyncio.Event | None = (
            asyncio.Event() if loop is not None else None
        )

    def signal(self) -> None:
        self.thread_event.set()
        loop = self.loop
        event = self.async_event
        if loop is not None and event is not None:
            try:
                loop.call_soon_threadsafe(event.set)
            except RuntimeError:
                # The loop has already shut down; the thread event still marks
                # the cancellation for any remaining synchronous check.
                pass


class ToolContext:
    """Invocation context passed to synchronous Python tool handlers."""

    __slots__ = (
        "_progress",
        "cancelled",
        "invocation_id",
        "session_id",
        "tool_call_id",
        "turn_id",
    )

    def __init__(
        self,
        *,
        session_id: int,
        turn_id: int,
        invocation_id: int,
        tool_call_id: str,
        cancelled: threading.Event,
        progress: Callable[[str], None],
    ) -> None:
        self.session_id = session_id
        self.turn_id = turn_id
        self.invocation_id = invocation_id
        self.tool_call_id = tool_call_id
        self.cancelled = cancelled
        self._progress = progress

    def progress(self, delta: str) -> None:
        """Emit one progress delta for this invocation.

        The call is not retried internally when the bounded queue is full;
        callers yield and resend the same delta after ``tool_progress_queue_full``.
        """
        self._progress(delta)


class AsyncToolContext:
    """Invocation context passed to asynchronous Python tool handlers."""

    __slots__ = (
        "_progress",
        "cancelled",
        "invocation_id",
        "session_id",
        "tool_call_id",
        "turn_id",
    )

    def __init__(
        self,
        *,
        session_id: int,
        turn_id: int,
        invocation_id: int,
        tool_call_id: str,
        cancelled: asyncio.Event,
        progress: Callable[[str], Awaitable[None]],
    ) -> None:
        self.session_id = session_id
        self.turn_id = turn_id
        self.invocation_id = invocation_id
        self.tool_call_id = tool_call_id
        self.cancelled = cancelled
        self._progress = progress

    async def progress(self, delta: str) -> None:
        """Emit one progress delta without internal retry on a full queue."""
        await self._progress(delta)


class HandlerRegistry:
    """Name-to-handler map; entries keep their handler once dispatched."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._handlers: dict[str, Callable[..., Any]] = {}

    def get(self, name: str) -> Callable[..., Any] | None:
        with self._lock:
            return self._handlers.get(name)

    def set(self, name: str, handler: Callable[..., Any]) -> None:
        with self._lock:
            self._handlers[name] = handler

    def delete(self, name: str) -> None:
        with self._lock:
            self._handlers.pop(name, None)

    def clear(self) -> None:
        with self._lock:
            self._handlers.clear()

    def swap(
        self, name: str, handler: Callable[..., Any] | None
    ) -> Callable[..., Any] | None:
        """Replace (or delete when None) a handler; return the previous one."""
        with self._lock:
            previous = self._handlers.get(name)
            if handler is None:
                self._handlers.pop(name, None)
            else:
                self._handlers[name] = handler
            return previous

    def restore(
        self, name: str, previous: Callable[..., Any] | None
    ) -> None:
        """Undo ``swap`` after a failed native registration."""
        with self._lock:
            if previous is None:
                self._handlers.pop(name, None)
            else:
                self._handlers[name] = previous


class SyncWorkItem:
    """Tagged unit queued on the synchronous executor."""

    __slots__ = ("discard", "obsolete", "owner", "run")

    def __init__(
        self,
        owner: object,
        obsolete: Callable[[], bool],
        run: Callable[[], None],
        discard: Callable[[], None] | None = None,
    ) -> None:
        self.owner = owner
        self.obsolete = obsolete
        self.run = run
        self.discard = discard


class AsyncWorkItem:
    """Tagged unit queued on the asyncio executor."""

    __slots__ = ("discard", "obsolete", "owner", "run")

    def __init__(
        self,
        owner: object,
        obsolete: Callable[[], bool],
        run: Callable[[], Awaitable[None]],
        discard: Callable[[], None] | None = None,
    ) -> None:
        self.owner = owner
        self.obsolete = obsolete
        self.run = run
        self.discard = discard


class SyncExecutor:
    """Four daemon workers with a bounded, owner-aware FIFO queue."""

    def __init__(self, capacity: int = 64, workers: int = 4) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._items: deque[SyncWorkItem] = deque()
        self._capacity = capacity
        self._closed = False
        for index in range(workers):
            thread = threading.Thread(
                target=self._worker,
                name=f"axiom-tool-worker-{index}",
                daemon=True,
            )
            thread.start()

    @property
    def closed(self) -> bool:
        with self._cond:
            return self._closed

    def put(self, item: SyncWorkItem) -> bool:
        """Wait for queue capacity, then enqueue unless obsolete or closed."""
        with self._cond:
            while len(self._items) >= self._capacity and not self._closed:
                if item.obsolete():
                    if item.discard is not None:
                        item.discard()
                    return False
                self._cond.wait()
            if self._closed or item.obsolete():
                if item.discard is not None:
                    item.discard()
                return False
            self._items.append(item)
            self._cond.notify_all()
            return True

    def drop_owner(self, owner: object) -> None:
        """Remove unstarted items belonging to ``owner`` and wake putters."""
        with self._cond:
            kept: deque[SyncWorkItem] = deque()
            removed: list[SyncWorkItem] = []
            for item in self._items:
                if item.owner is owner:
                    removed.append(item)
                else:
                    kept.append(item)
            self._items = kept
            self._cond.notify_all()
        for item in removed:
            if item.discard is not None:
                item.discard()

    def _worker(self) -> None:
        while True:
            with self._cond:
                while not self._items and not self._closed:
                    self._cond.wait()
                if self._closed:
                    return
                item = self._items.popleft()
                self._cond.notify_all()
            if item.obsolete():
                if item.discard is not None:
                    item.discard()
                continue
            try:
                item.run()
            except _ISOLATED_ERRORS:
                # Item callbacks convert handler failures themselves; this
                # keeps a worker alive if a completion path raises unexpectedly.
                _ = None
            finally:
                _ = None

    def shutdown(self) -> None:
        """Clear queued work and wake idle workers without joining user code."""
        with self._cond:
            if self._closed:
                return
            self._closed = True
            removed = list(self._items)
            self._items.clear()
            self._cond.notify_all()
        for item in removed:
            if item.discard is not None:
                item.discard()


class AsyncExecutor:
    """Four worker Tasks on one bound loop with a bounded queue of 64."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        capacity: int = 64,
        workers: int = 4,
    ) -> None:
        self._loop = loop
        self._items: deque[AsyncWorkItem] = deque()
        self._put_waiters: deque[asyncio.Future[None]] = deque()
        self._get_waiters: deque[asyncio.Future[None]] = deque()
        self._capacity = capacity
        self._closed = False
        self._tasks: list[asyncio.Task[None]] = []
        for index in range(workers):
            task = loop.create_task(self._worker())
            task.add_done_callback(_consume_task_exception)
            self._tasks.append(task)

    @property
    def closed(self) -> bool:
        return self._closed

    @staticmethod
    def _wake_one(waiters: deque[asyncio.Future[None]]) -> None:
        while waiters:
            waiter = waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)
                return

    @staticmethod
    def _wake_all(waiters: deque[asyncio.Future[None]]) -> None:
        while waiters:
            waiter = waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)

    async def put(self, item: AsyncWorkItem) -> bool:
        """Wait for capacity on the loop, then enqueue unless obsolete."""
        while len(self._items) >= self._capacity and not self._closed:
            if item.obsolete():
                if item.discard is not None:
                    item.discard()
                return False
            waiter: asyncio.Future[None] = self._loop.create_future()
            self._put_waiters.append(waiter)
            await waiter
        if self._closed or item.obsolete():
            if item.discard is not None:
                item.discard()
            return False
        self._items.append(item)
        self._wake_one(self._get_waiters)
        return True

    async def _next_item(self) -> AsyncWorkItem | None:
        while not self._items and not self._closed:
            waiter: asyncio.Future[None] = self._loop.create_future()
            self._get_waiters.append(waiter)
            await waiter
        if self._closed or not self._items:
            return None
        item = self._items.popleft()
        self._wake_one(self._put_waiters)
        return item

    async def _worker(self) -> None:
        while True:
            item = await self._next_item()
            if item is None:
                return
            if item.obsolete():
                if item.discard is not None:
                    item.discard()
                continue
            try:
                await item.run()
            except asyncio.CancelledError:
                raise
            except _ISOLATED_ERRORS:
                # Item callbacks handle and sanitize their own failures.
                _ = None

    def drop_owner(self, owner: object) -> None:
        """Drop unstarted items for ``owner`` and wake blocked putters."""
        kept: deque[AsyncWorkItem] = deque()
        removed: list[AsyncWorkItem] = []
        for item in self._items:
            if item.owner is owner:
                removed.append(item)
            else:
                kept.append(item)
        self._items = kept
        self._wake_all(self._put_waiters)
        for item in removed:
            if item.discard is not None:
                item.discard()

    def shutdown(self) -> None:
        """Clear queued work and cancel worker Tasks without awaiting them."""
        if self._closed:
            return
        self._closed = True
        removed = list(self._items)
        self._items.clear()
        self._wake_all(self._put_waiters)
        self._wake_all(self._get_waiters)
        for item in removed:
            if item.discard is not None:
                item.discard()
        for task in self._tasks:
            if not task.done():
                task.cancel()


def _consume_task_exception(task: asyncio.Task[None]) -> None:
    if not task.cancelled():
        task.exception()


__all__ = [
    "AsyncExecutor",
    "AsyncToolContext",
    "AsyncWorkItem",
    "CancelSignal",
    "HandlerRegistry",
    "SyncExecutor",
    "SyncWorkItem",
    "ToolContext",
]
