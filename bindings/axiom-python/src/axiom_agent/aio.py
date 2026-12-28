"""Loop-affine ``asyncio`` facades over the synchronous core.

Blocking event-stream polls and closes run on a dedicated
``ThreadPoolExecutor`` owned by ``AsyncRuntime``, while control-plane native
calls run on the event loop's default executor.
"""

from __future__ import annotations

import asyncio
import inspect
import threading
from collections import deque
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from types import TracebackType
from typing import Any, Self, TypeVar, cast

from . import _native as native
from ._core import _RuntimeCore, _SessionCore, _StreamCore, lookup_name
from ._handlers import AsyncToolContext
from .control import AsyncControlledSession, AsyncControlOptions
from .errors import AxiomError
from .types import (
    ActionConfig,
    AxiomEvent,
    BridgeConfig,
    HookConfig,
    HookResponse,
    JsonObject,
    JsonValue,
    LogRecord,
    ProviderError,
    RuntimeConfig,
    SessionConfig,
    SessionInfo,
    SessionRestore,
    StreamChunk,
    ToolOutput,
    ToolSpec,
    TurnInput,
)

T = TypeVar("T")

_NO_PENDING = object()

# Blocking native stream polls run on their own executor so idle async
# streams and controlled-session pumps cannot starve control-plane
# `to_thread` calls on the loop's default executor. Polls beyond this bound
# queue and delay only event delivery, never control-plane calls.
_POLL_WORKERS = 64


class AsyncEventStream:
    """Single-consumer async event stream with off-loop polling and close.

    A cancelled ``__anext__`` waiter (e.g. ``asyncio.wait_for`` or
    ``asyncio.timeout``) releases its claim on the in-flight poll, and the
    next ``__anext__`` attaches to that poll. Only two concurrent callers
    raise ``invalid_state``.
    """

    def __init__(
        self,
        runtime: AsyncRuntime,
        session_id: int,
        after_seq: int = 0,
    ) -> None:
        self._runtime = runtime
        self._runtime_core = runtime._core
        self._session_id = native.validate_id(session_id, name="session_id")
        self._after_seq = native.validate_id(
            after_seq, allow_zero=True, name="after_seq"
        )
        self._cond = threading.Condition(threading.Lock())
        self._state = "open"  # open | closing | closed
        self._subscribing = False
        self._core: _StreamCore | None = None
        self._buffer: deque[AxiomEvent] = deque()
        self._pending: object | tuple[str, Any] = _NO_PENDING
        self._worker_active = False
        self._worker_task: asyncio.Task[list[AxiomEvent] | None] | None = None
        self._worker_waiter: asyncio.Future[None] | None = None
        self._awaiting = False
        self._close_task: asyncio.Task[None] | None = None
        runtime._register_stream(self)

    def _bind_loop(self) -> asyncio.AbstractEventLoop:
        return self._runtime._bind_loop()

    def _ensure_core_thread(self) -> _StreamCore:
        while True:
            with self._cond:
                if self._state != "open":
                    raise AxiomError("invalid_state", "stream is closing")
                if self._core is not None:
                    return self._core
                if self._subscribing:
                    self._cond.wait()
                    continue
                self._subscribing = True
            try:
                core = self._runtime_core.subscribe(
                    self._session_id, self._after_seq
                )
            except BaseException:
                with self._cond:
                    self._subscribing = False
                    self._cond.notify_all()
                raise
            with self._cond:
                self._subscribing = False
                self._core = core
                open_state = self._state == "open"
                self._cond.notify_all()
            if open_state:
                return core
            raise AxiomError("invalid_state", "stream is closing")

    def _worker_body(self) -> list[AxiomEvent] | None:
        core = self._ensure_core_thread()
        return cast(list[AxiomEvent] | None, core.poll(50))

    def _worker_finished(
        self, task: asyncio.Task[list[AxiomEvent] | None]
    ) -> None:
        if task.cancelled():
            pending: tuple[str, Any] = ("error", asyncio.CancelledError())
        else:
            exc = task.exception()
            if exc is not None:
                pending = ("error", exc)
            else:
                pending = ("batch", task.result())
        with self._cond:
            if self._state == "open":
                self._pending = pending
            self._worker_active = False
            self._awaiting = False
            self._worker_task = None
            waiter = self._worker_waiter
            self._worker_waiter = None
            self._cond.notify_all()
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    def _start_worker_locked(
        self, loop: asyncio.AbstractEventLoop
    ) -> asyncio.Future[None]:
        waiter: asyncio.Future[None] = loop.create_future()
        task = loop.create_task(self._runtime._poll(self._worker_body))
        task.add_done_callback(self._worker_finished)
        self._worker_active = True
        self._awaiting = True
        self._worker_task = task
        self._worker_waiter = waiter
        return waiter

    def _attach_wait_locked(
        self, loop: asyncio.AbstractEventLoop
    ) -> asyncio.Future[None]:
        """Reuse an in-flight worker's waiter after its previous waiter left."""
        self._awaiting = True
        waiter = self._worker_waiter
        if waiter is None or waiter.done():
            waiter = loop.create_future()
            self._worker_waiter = waiter
        return waiter

    def __aiter__(self) -> AsyncEventStream:
        self._bind_loop()
        return self

    async def __anext__(self) -> AxiomEvent:
        loop = self._bind_loop()
        while True:
            waiter: asyncio.Future[None] | None = None
            with self._cond:
                if self._state != "open":
                    self._buffer.clear()
                    self._pending = _NO_PENDING
                    raise StopAsyncIteration
                if self._buffer:
                    return self._buffer.popleft()
                pending = self._pending
                if pending is not _NO_PENDING:
                    self._pending = _NO_PENDING
                elif self._worker_active:
                    if self._awaiting:
                        raise AxiomError(
                            "invalid_state",
                            "stream already has an in-flight poll",
                        )
                    waiter = self._attach_wait_locked(loop)
                else:
                    waiter = self._start_worker_locked(loop)
            if waiter is not None:
                try:
                    await asyncio.shield(waiter)
                except asyncio.CancelledError:
                    # Cancelled caller (e.g. asyncio.wait_for timeout):
                    # release the claim so the next __anext__ can attach.
                    with self._cond:
                        if self._worker_waiter is waiter:
                            self._awaiting = False
                    raise
                continue
            kind, value = cast(tuple[str, Any], pending)
            if kind == "error":
                with self._cond:
                    closed = self._state != "open"
                if (
                    closed
                    and isinstance(value, AxiomError)
                    and value.code == "invalid_state"
                ):
                    with self._cond:
                        self._buffer.clear()
                    raise StopAsyncIteration from None
                raise value
            if value is not None:
                with self._cond:
                    if self._state != "open":
                        self._buffer.clear()
                        raise StopAsyncIteration
                    self._buffer.extend(value)

    async def _cleanup(self) -> None:
        with self._cond:
            task = self._worker_task
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        try:
            await self._runtime._poll(self._close_core)
        finally:
            with self._cond:
                self._core = None
                self._buffer.clear()
                self._pending = _NO_PENDING
                self._awaiting = False
                self._worker_task = None
                waiter = self._worker_waiter
                self._worker_waiter = None
                self._state = "closed"
                self._cond.notify_all()
            self._runtime._unregister_stream(self)
            if waiter is not None and not waiter.done():
                waiter.set_result(None)

    def _close_core(self) -> None:
        with self._cond:
            while self._subscribing:
                self._cond.wait()
            core = self._core
        if core is not None:
            core.close()

    async def aclose(self) -> None:
        """Close the stream, waiting for an in-flight poll before freeing."""
        loop = self._bind_loop()
        with self._cond:
            if self._close_task is not None:
                task = self._close_task
            elif self._state == "closed":
                return
            else:
                if self._state == "open":
                    self._state = "closing"
                self._cond.notify_all()
                task = loop.create_task(self._cleanup())
                task.add_done_callback(_consume_task_exception)
                self._close_task = task
        await asyncio.shield(task)


def _consume_task_exception(task: asyncio.Task[None]) -> None:
    if not task.cancelled():
        task.exception()


class AsyncSession:
    """Async session handle delegating to the synchronous core off-loop."""

    def __init__(self, runtime: AsyncRuntime, session_id: int) -> None:
        self._runtime = runtime
        self._core = _SessionCore(runtime._core, session_id)

    @property
    def id(self) -> int:
        return self._core.id

    async def submit(self, input: TurnInput | JsonObject) -> int:
        encoded = native.encode_json(input)
        return await self._runtime._dispatch(self._core.submit, encoded)

    async def cancel(self, turn_id: int) -> None:
        await self._runtime._dispatch(self._core.cancel, turn_id)

    async def cancel_invocation(self, invocation_id: int) -> None:
        await self._runtime._dispatch(self._core.cancel_invocation, invocation_id)

    async def set_context(self, text: str | None) -> None:
        context: bytes | None = None
        if text is not None:
            context = native.encode_cstr(text, "context")
        await self._runtime._dispatch(self._core.set_context, context)

    def events(self, after_seq: int = 0) -> AsyncEventStream:
        return AsyncEventStream(self._runtime, self._core.id, after_seq)

    async def export_messages(self) -> list[Any]:
        return cast(
            list[Any],
            await self._runtime._dispatch(self._core.export_messages),
        )


class AsyncRuntime:
    """``asyncio`` runtime host handle bound to the first active event loop.

    Blocking event-stream polls and closes run on a dedicated
    ``ThreadPoolExecutor`` owned by this runtime, while control-plane native
    calls run on the event loop's default executor.
    """

    def __init__(self, config: RuntimeConfig | None = None) -> None:
        lib = native.load_library()
        self._lib = lib
        self._core = _RuntimeCore(lib, config)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()
        self._streams: set[AsyncEventStream] = set()
        self._shutdown_task: asyncio.Task[None] | None = None
        self._poll_executor = ThreadPoolExecutor(
            max_workers=_POLL_WORKERS,
            thread_name_prefix="axiom-stream-poll",
        )

    def _bind_loop(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise AxiomError(
                "invalid_state", "runtime is bound to another event loop"
            )
        return loop

    async def _dispatch(self, fn: Callable[..., T], *args: Any) -> T:
        self._bind_loop()
        return await asyncio.to_thread(fn, *args)

    async def _poll(self, fn: Callable[..., T], *args: Any) -> T:
        """Run one blocking stream poll/close on the dedicated poll executor."""
        loop = self._bind_loop()
        return await loop.run_in_executor(self._poll_executor, fn, *args)

    def _register_stream(self, stream: AsyncEventStream) -> None:
        with self._lock:
            self._streams.add(stream)

    def _unregister_stream(self, stream: AsyncEventStream) -> None:
        with self._lock:
            self._streams.discard(stream)

    async def __aenter__(self) -> Self:
        self._bind_loop()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.shutdown()

    async def create_session(self, config: SessionConfig) -> AsyncSession:
        self._bind_loop()
        encoded = native.encode_json(config)
        session_id = await asyncio.to_thread(self._core.create_session, encoded)
        return AsyncSession(self, session_id)

    async def create_controlled_session(
        self,
        config: SessionConfig,
        options: AsyncControlOptions | None = None,
    ) -> AsyncControlledSession:
        """Create a session owned by an asyncio event-pump wrapper."""
        loop = self._bind_loop()
        encoded = native.encode_json(config)
        await asyncio.to_thread(self._core.acquire_approval_hook)
        try:
            session_id = await asyncio.to_thread(
                self._core.create_session, encoded
            )
        except BaseException:
            await asyncio.to_thread(self._core.release_approval_hook)
            raise
        return AsyncControlledSession(
            self, session_id, loop, options, _hook_acquired=True
        )

    def session(self, session_id: int) -> AsyncSession:
        return AsyncSession(self, session_id)

    async def list_sessions(self) -> list[int]:
        return cast(list[int], await self._dispatch(self._core.list_sessions))

    async def restore_session(self, restore: SessionRestore) -> AsyncSession:
        self._bind_loop()
        encoded = native.encode_json(restore)
        session_id = await asyncio.to_thread(self._core.restore_session, encoded)
        return AsyncSession(self, session_id)

    async def list_session_infos(self) -> list[SessionInfo]:
        return cast(
            list[SessionInfo],
            await self._dispatch(self._core.list_session_infos),
        )

    async def delete_session(self, session_id: int) -> None:
        await self._dispatch(self._core.delete_session, session_id)

    async def register_host_tool(self, spec: ToolSpec) -> None:
        encoded = native.encode_json(spec)
        await self._dispatch(self._core.register_tool, encoded)

    async def register_tool(
        self,
        spec: ToolSpec,
        handler: Callable[[JsonObject, AsyncToolContext], Awaitable[JsonValue]],
    ) -> None:
        """Register a host tool with an async handler for controlled sessions."""
        if not inspect.iscoroutinefunction(handler):
            raise AxiomError(
                "invalid_argument",
                "AsyncRuntime requires an async tool handler",
            )
        encoded = native.encode_json(spec)
        name = lookup_name(spec, "name")
        if name is None:
            await self._dispatch(self._core.register_tool, encoded)
            return
        await self._dispatch(
            self._core.register_tool_with_handler, encoded, name, handler
        )

    async def unregister_tool(self, name: str) -> None:
        encoded = native.encode_cstr(name, "name")
        await self._dispatch(self._core.unregister_tool, encoded)
        self._core.delete_handler(name)

    async def register_action(
        self,
        action: ActionConfig,
        handler: Callable[[JsonObject, AsyncToolContext], Awaitable[JsonValue]]
        | None = None,
    ) -> None:
        """Register an action tool and optionally store its async handler."""
        if handler is not None and not inspect.iscoroutinefunction(handler):
            raise AxiomError(
                "invalid_argument",
                "AsyncRuntime requires an async tool handler",
            )
        encoded = native.encode_json(action)
        name = lookup_name(action, "tool", "name")
        if name is None:
            await self._dispatch(self._core.register_action, encoded)
            return
        await self._dispatch(
            self._core.register_action_with_handler, encoded, name, handler
        )

    async def unregister_action(self, name: str) -> None:
        encoded = native.encode_cstr(name, "name")
        await self._dispatch(self._core.unregister_action, encoded)
        self._core.delete_handler(name)

    async def complete_tool(self, invocation_id: int, output: ToolOutput) -> None:
        encoded = native.encode_json(output)
        await self._dispatch(
            self._core.complete_tool, invocation_id, encoded
        )

    async def tool_progress(self, invocation_id: int, delta: str) -> None:
        encoded = native.encode_cstr(delta, "delta")
        await self._dispatch(self._core.tool_progress, invocation_id, encoded)

    async def register_hook(self, config: HookConfig) -> int:
        encoded = native.encode_json(config)
        return await self._dispatch(self._core.register_hook, encoded)

    async def unregister_hook(self, hook_id: int) -> None:
        await self._dispatch(self._core.unregister_hook, hook_id)

    async def hook_respond(self, request_id: int, response: HookResponse) -> None:
        encoded = native.encode_json(response)
        await self._dispatch(self._core.hook_respond, request_id, encoded)

    async def register_provider_bridge(self, config: BridgeConfig) -> None:
        encoded = native.encode_json(config)
        await self._dispatch(self._core.register_provider_bridge, encoded)

    async def provider_emit(self, request_id: int, chunk: StreamChunk) -> None:
        encoded = native.encode_json(chunk)
        await self._dispatch(self._core.provider_emit, request_id, encoded)

    async def provider_complete(
        self, request_id: int, error: ProviderError | None = None
    ) -> None:
        error_json = None if error is None else native.encode_json(error)
        await self._dispatch(
            self._core.provider_complete, request_id, error_json
        )

    async def set_log_callback(
        self, callback: Callable[[LogRecord], None] | None
    ) -> None:
        """Install or remove a structured log callback."""
        await self._dispatch(self._core.set_log_callback, callback)

    async def _shutdown_cleanup(self) -> None:
        try:
            first_error: AxiomError | None = None
            controlled = [
                wrapper
                for wrapper in self._core.async_controlled_sessions()
                if isinstance(wrapper, AsyncControlledSession)
            ]
            for wrapper in controlled:
                try:
                    await wrapper.close()
                except AxiomError as exc:
                    if first_error is None:
                        first_error = exc
            self._core.shutdown_async_executor()
            with self._lock:
                streams = list(self._streams)
            if streams:
                results = await asyncio.gather(
                    *(stream.aclose() for stream in streams),
                    return_exceptions=True,
                )
                for result in results:
                    if first_error is None and isinstance(result, AxiomError):
                        first_error = result
            try:
                await asyncio.to_thread(self._core.finish_shutdown)
            except AxiomError as exc:
                if first_error is None:
                    raise
                raise first_error from exc
            if first_error is not None:
                raise first_error
        finally:
            self._poll_executor.shutdown(wait=True)

    async def shutdown(self) -> None:
        """Shut down once; callers share one cleanup task via ``shield``."""
        loop = self._bind_loop()
        with self._lock:
            if self._shutdown_task is None:
                self._core.begin_shutdown()
                task = loop.create_task(self._shutdown_cleanup())
                task.add_done_callback(_consume_task_exception)
                self._shutdown_task = task
            else:
                task = self._shutdown_task
        await asyncio.shield(task)
