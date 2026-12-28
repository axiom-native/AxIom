"""Synchronous public Runtime, Session, and EventStream facades."""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable
from types import TracebackType
from typing import Any, Self, cast

from . import _native as native
from ._core import _RuntimeCore, _SessionCore, _StreamCore, lookup_name
from ._handlers import ToolContext
from .control import ControlledSession, ControlOptions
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


class EventStream:
    """Single-consumer event stream over one session.

    The native subscription is created lazily on the first poll or iteration
    step. Closing before subscribing only marks the wrapper closed and does not
    claim the session's consumer slot.
    """

    def __init__(
        self,
        runtime_core: _RuntimeCore,
        session_id: int,
        after_seq: int = 0,
    ) -> None:
        self._runtime_core = runtime_core
        self._session_id = session_id
        self._after_seq = native.validate_id(
            after_seq, allow_zero=True, name="after_seq"
        )
        self._cond = threading.Condition(threading.Lock())
        self._state = "open"  # open | closing | closed
        self._subscribing = False
        self._core: _StreamCore | None = None
        self._buffer: deque[AxiomEvent] = deque()

    def _ensure_core(self) -> _StreamCore:
        while True:
            with self._cond:
                if self._state == "closing":
                    raise AxiomError("invalid_state", "stream is closing")
                if self._state == "closed":
                    raise AxiomError("invalid_state", "stream is closed")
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

    def poll(self, timeout_ms: int) -> list[AxiomEvent] | None:
        """Return the next batch, or ``None`` when the timeout expires."""
        timeout = native.validate_uint32(timeout_ms, "timeout_ms")
        core = self._ensure_core()
        result = core.poll(timeout)
        if result is None:
            return None
        return cast(list[AxiomEvent], result)

    def next_batch(self) -> list[AxiomEvent]:
        """Block in short polls until one non-empty batch arrives."""
        while True:
            batch = self.poll(50)
            if batch is not None:
                return batch

    def close(self) -> None:
        """Close the stream idempotently, waiting for an in-flight poll."""
        with self._cond:
            if self._state == "closed":
                return
            if self._state == "closing":
                while self._state != "closed":
                    self._cond.wait()
                return
            self._state = "closing"
            self._cond.notify_all()
            while self._subscribing:
                self._cond.wait()
            core = self._core
            if core is None:
                self._state = "closed"
                self._cond.notify_all()
                return
        try:
            core.close()
        finally:
            with self._cond:
                self._core = None
                self._state = "closed"
                self._cond.notify_all()

    def __iter__(self) -> EventStream:
        return self

    def __next__(self) -> AxiomEvent:
        while True:
            with self._cond:
                if self._state != "open":
                    self._buffer.clear()
                    raise StopIteration
                if self._buffer:
                    return self._buffer.popleft()
            try:
                batch = self.next_batch()
            except AxiomError as exc:
                with self._cond:
                    closed = self._state != "open"
                if closed and exc.code == "invalid_state":
                    self._buffer.clear()
                    raise StopIteration from None
                raise
            with self._cond:
                if self._state != "open":
                    self._buffer.clear()
                    raise StopIteration
                self._buffer.extend(batch)


class Session:
    """A session handle bound to a Runtime; operations delegate to the C ABI."""

    def __init__(self, runtime: Runtime, session_id: int) -> None:
        self._runtime = runtime
        self._core = _SessionCore(runtime._core, session_id)

    @property
    def id(self) -> int:
        return self._core.id

    def submit(self, input: TurnInput | JsonObject) -> int:
        """Submit one turn and return its allocated turn ID immediately."""
        encoded = native.encode_json(input)
        return self._core.submit(encoded)

    def cancel(self, turn_id: int) -> None:
        """Request cooperative cancellation of ``turn_id``."""
        self._core.cancel(turn_id)

    def cancel_invocation(self, invocation_id: int) -> None:
        """Request cancellation of a single active tool invocation."""
        self._core.cancel_invocation(invocation_id)

    def set_context(self, text: str | None) -> None:
        """Set or clear the temporary session-level system context."""
        context: bytes | None = None
        if text is not None:
            context = native.encode_cstr(text, "context")
        self._core.set_context(context)

    def events(self, after_seq: int = 0) -> EventStream:
        """Create a lazy single-consumer stream starting after ``after_seq``."""
        return EventStream(self._runtime._core, self._core.id, after_seq)

    def export_messages(self) -> list[Any]:
        """Export committed history as plain wire ``Message`` dictionaries."""
        return cast(list[Any], self._core.export_messages())


class Runtime:
    """Synchronous AxIom runtime host handle."""

    def __init__(self, config: RuntimeConfig | None = None) -> None:
        lib = native.load_library()
        self._lib = lib
        self._core = _RuntimeCore(lib, config)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.shutdown()

    def create_session(self, config: SessionConfig) -> Session:
        """Create a session from a ``SessionConfig`` and return its handle."""
        session_id = self._core.create_session(native.encode_json(config))
        return Session(self, session_id)

    def create_controlled_session(
        self,
        config: SessionConfig,
        options: ControlOptions | None = None,
    ) -> ControlledSession:
        """Create a session owned by a serialized event-pump wrapper."""
        encoded = native.encode_json(config)
        self._core.acquire_approval_hook()
        try:
            session_id = self._core.create_session(encoded)
        except BaseException:
            self._core.release_approval_hook()
            raise
        return ControlledSession(
            self, session_id, options, _hook_acquired=True
        )

    def session(self, session_id: int) -> Session:
        """Open a handle for an existing session ID without a native call."""
        return Session(self, session_id)

    def list_sessions(self) -> list[int]:
        """List session IDs in ascending order."""
        return cast(list[int], self._core.list_sessions())

    def restore_session(self, restore: SessionRestore) -> Session:
        """Restore a session with preserved ID and inline history."""
        session_id = self._core.restore_session(
            native.encode_json(restore)
        )
        return Session(self, session_id)

    def list_session_infos(self) -> list[SessionInfo]:
        """List session IDs and profiles sorted by session ID."""
        return cast(list[SessionInfo], self._core.list_session_infos())

    def delete_session(self, session_id: int) -> None:
        """Delete an idle session."""
        self._core.delete_session(session_id)

    def register_host_tool(self, spec: ToolSpec) -> None:
        """Register a host tool whose invocations are completed manually."""
        self._core.register_tool(native.encode_json(spec))

    def register_tool(
        self,
        spec: ToolSpec,
        handler: Callable[[JsonObject, ToolContext], JsonValue],
    ) -> None:
        """Register a host tool with a handler auto-dispatched by controlled sessions."""
        if not callable(handler):
            raise AxiomError(
                "invalid_argument", "handler must be callable"
            )
        encoded = native.encode_json(spec)
        name = lookup_name(spec, "name")
        if name is None:
            # Let the native runtime report the canonical invalid_argument error.
            self._core.register_tool(encoded)
            return
        self._core.register_tool_with_handler(encoded, name, handler)

    def unregister_tool(self, name: str) -> None:
        """Unregister a tool by name and remove any stored handler."""
        self._core.unregister_tool(native.encode_cstr(name, "name"))
        self._core.delete_handler(name)

    def register_action(
        self,
        action: ActionConfig,
        handler: Callable[[JsonObject, ToolContext], JsonValue] | None = None,
    ) -> None:
        """Register an action tool and optionally store its auto-dispatch handler."""
        if handler is not None and not callable(handler):
            raise AxiomError(
                "invalid_argument", "handler must be callable"
            )
        encoded = native.encode_json(action)
        name = lookup_name(action, "tool", "name")
        if name is None:
            self._core.register_action(encoded)
            return
        self._core.register_action_with_handler(encoded, name, handler)

    def unregister_action(self, name: str) -> None:
        """Unregister an action tool by name and remove any stored handler."""
        self._core.unregister_action(native.encode_cstr(name, "name"))
        self._core.delete_handler(name)

    def complete_tool(self, invocation_id: int, output: ToolOutput) -> None:
        """Backfill the result of a host tool invocation."""
        self._core.complete_tool(
            invocation_id, native.encode_json(output)
        )

    def tool_progress(self, invocation_id: int, delta: str) -> None:
        """Emit one bounded progress delta for an active invocation."""
        self._core.tool_progress(
            invocation_id, native.encode_cstr(delta, "delta")
        )

    def register_hook(self, config: HookConfig) -> int:
        """Register a host hook and return its allocated hook ID."""
        return self._core.register_hook(native.encode_json(config))

    def unregister_hook(self, hook_id: int) -> None:
        """Unregister a host hook."""
        self._core.unregister_hook(hook_id)

    def hook_respond(self, request_id: int, response: HookResponse) -> None:
        """Answer a pending host hook request."""
        self._core.hook_respond(request_id, native.encode_json(response))

    def register_provider_bridge(self, config: BridgeConfig) -> None:
        """Register a scripted provider bridge ID."""
        self._core.register_provider_bridge(native.encode_json(config))

    def provider_emit(self, request_id: int, chunk: StreamChunk) -> None:
        """Emit one stream chunk for a provider bridge request."""
        self._core.provider_emit(request_id, native.encode_json(chunk))

    def provider_complete(
        self, request_id: int, error: ProviderError | None = None
    ) -> None:
        """Complete a provider bridge request, optionally with an error."""
        error_json = None if error is None else native.encode_json(error)
        self._core.provider_complete(request_id, error_json)

    def set_log_callback(
        self, callback: Callable[[LogRecord], None] | None
    ) -> None:
        """Install or remove a structured log callback.

        The callback runs synchronously on native threads and must return
        quickly without calling back into the runtime.
        """
        self._core.set_log_callback(callback)

    def shutdown(self) -> None:
        """Shut down the runtime, cancel sessions, close streams, and free it."""
        self._core.shutdown()
