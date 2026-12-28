"""Synchronous handle, lifecycle, and locking core over the C ABI.

Locks only guard state transitions and snapshots. Blocking native calls,
condition waits, user callbacks, and event waits always run outside the state
lock. Public entries require an open runtime; teardown-only calls use the
private ``_TEARDOWN_PERMIT`` while the runtime is shutting down.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, cast

from . import _native as native
from .errors import AxiomError


class _TeardownPermit:
    """Private capability allowing teardown calls while the runtime is closing."""

    __slots__ = ()


_TEARDOWN_PERMIT = _TeardownPermit()


def _invalid_state(message: str) -> AxiomError:
    return AxiomError("invalid_state", message)


class _RuntimeCore:
    """Owns the native runtime handle, active-call accounting, and teardown."""

    def __init__(self, lib: Any, config: Any) -> None:
        self._lib = lib
        self._cond = threading.Condition(threading.Lock())
        self._state = "open"  # open | shutting_down | closed
        self._active = 0
        self._streams: set[_StreamCore] = set()
        encoded = native.encode_json({} if config is None else config)
        self._ptr: int | None = native.create_runtime(lib, encoded)
        self._finishing = False
        self._finished = False
        self._finish_error: AxiomError | None = None

    def _require_entry_locked(self, permit: _TeardownPermit | None) -> int:
        if permit is None:
            if self._state == "open":
                pass
            elif self._state == "shutting_down":
                raise _invalid_state("runtime is shutting down")
            else:
                raise _invalid_state("runtime is closed")
        elif self._state == "closed":
            raise _invalid_state("runtime is closed")
        if self._ptr is None:
            raise _invalid_state("runtime is closed")
        return self._ptr

    def _acquire(self, permit: _TeardownPermit | None = None) -> int:
        with self._cond:
            ptr = self._require_entry_locked(permit)
            self._active += 1
            return ptr

    def _release(self) -> None:
        with self._cond:
            self._active -= 1
            if self._active == 0:
                self._cond.notify_all()

    @contextmanager
    def _active_call(
        self, permit: _TeardownPermit | None = None
    ) -> Iterator[int]:
        ptr = self._acquire(permit)
        try:
            yield ptr
        finally:
            self._release()

    # -- sessions -----------------------------------------------------------

    def create_session(self, config_json: bytes) -> int:
        with self._active_call() as ptr:
            return int(native.create_session(self._lib, ptr, config_json))

    def restore_session(self, restore_json: bytes) -> int:
        with self._active_call() as ptr:
            return int(native.restore_session(self._lib, ptr, restore_json))

    def delete_session(self, session_id: int) -> None:
        sid = native.validate_id(session_id, name="session_id")
        with self._active_call() as ptr:
            native.delete_session(self._lib, ptr, sid)

    def list_sessions(self) -> Any:
        with self._active_call() as ptr:
            return native.list_sessions(self._lib, ptr)

    def list_session_infos(self) -> Any:
        with self._active_call() as ptr:
            return native.list_session_infos(self._lib, ptr)

    def subscribe(self, session_id: int, after_seq: int) -> _StreamCore:
        sid = native.validate_id(session_id, name="session_id")
        seq = native.validate_id(after_seq, allow_zero=True, name="after_seq")
        with self._active_call() as ptr:
            handle = int(native.subscribe_session(self._lib, ptr, sid, seq))
            stream = _StreamCore(self._lib, self, handle, sid)
            with self._cond:
                self._streams.add(stream)
                open_state = self._state == "open"
            if not open_state:
                stream.begin_close()
            return stream

    def submit_turn(self, session_id: int, input_json: bytes) -> int:
        sid = native.validate_id(session_id, name="session_id")
        with self._active_call() as ptr:
            return int(native.submit_turn(self._lib, ptr, sid, input_json))

    def cancel_turn(
        self,
        session_id: int,
        turn_id: int,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        sid = native.validate_id(session_id, name="session_id")
        tid = native.validate_id(turn_id, name="turn_id")
        with self._active_call(permit) as ptr:
            native.cancel_turn(self._lib, ptr, sid, tid)

    def cancel_invocation(
        self,
        session_id: int,
        invocation_id: int,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        sid = native.validate_id(session_id, name="session_id")
        iid = native.validate_id(invocation_id, name="invocation_id")
        with self._active_call(permit) as ptr:
            native.cancel_invocation(self._lib, ptr, sid, iid)

    def set_context(self, session_id: int, context: bytes | None) -> None:
        sid = native.validate_id(session_id, name="session_id")
        with self._active_call() as ptr:
            native.set_context(self._lib, ptr, sid, context)

    def export_messages(self, session_id: int) -> Any:
        sid = native.validate_id(session_id, name="session_id")
        with self._active_call() as ptr:
            return native.export_messages(self._lib, ptr, sid)

    # -- tools, hooks, actions, bridges ------------------------------------

    def register_tool(
        self,
        spec_json: bytes,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        with self._active_call(permit) as ptr:
            native.register_tool(self._lib, ptr, spec_json)

    def unregister_tool(
        self,
        name: bytes,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        with self._active_call(permit) as ptr:
            native.unregister_tool(self._lib, ptr, name)

    def complete_tool(
        self,
        invocation_id: int,
        output_json: bytes,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        iid = native.validate_id(invocation_id, name="invocation_id")
        with self._active_call(permit) as ptr:
            native.complete_tool(self._lib, ptr, iid, output_json)

    def tool_progress(
        self,
        invocation_id: int,
        delta: bytes,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        iid = native.validate_id(invocation_id, name="invocation_id")
        with self._active_call(permit) as ptr:
            native.tool_progress(self._lib, ptr, iid, delta)

    def register_hook(self, config_json: bytes) -> int:
        with self._active_call() as ptr:
            return int(native.register_hook(self._lib, ptr, config_json))

    def unregister_hook(
        self,
        hook_id: int,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        hid = native.validate_id(hook_id, name="hook_id")
        with self._active_call(permit) as ptr:
            native.unregister_hook(self._lib, ptr, hid)

    def hook_respond(
        self,
        request_id: int,
        response_json: bytes,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        rid = native.validate_id(request_id, name="request_id")
        with self._active_call(permit) as ptr:
            native.hook_respond(self._lib, ptr, rid, response_json)

    def register_action(
        self,
        action_json: bytes,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        with self._active_call(permit) as ptr:
            native.register_action(self._lib, ptr, action_json)

    def unregister_action(
        self,
        name: bytes,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        with self._active_call(permit) as ptr:
            native.unregister_action(self._lib, ptr, name)

    def register_provider_bridge(self, bridge_json: bytes) -> None:
        with self._active_call() as ptr:
            native.register_provider_bridge(self._lib, ptr, bridge_json)

    def provider_emit(self, request_id: int, chunk_json: bytes) -> None:
        rid = native.validate_id(request_id, name="request_id")
        with self._active_call() as ptr:
            native.provider_emit(self._lib, ptr, rid, chunk_json)

    def provider_complete(
        self, request_id: int, error_json: bytes | None
    ) -> None:
        rid = native.validate_id(request_id, name="request_id")
        with self._active_call() as ptr:
            native.provider_complete(self._lib, ptr, rid, error_json)

    # -- streams ------------------------------------------------------------

    def _stream_closed(self, stream: _StreamCore) -> None:
        with self._cond:
            self._streams.discard(stream)

    # -- teardown -----------------------------------------------------------

    def begin_shutdown(self) -> None:
        """Block new public calls and mark all known streams as closing."""
        with self._cond:
            if self._state == "open":
                self._state = "shutting_down"
            streams = list(self._streams)
            self._cond.notify_all()
        for stream in streams:
            stream.begin_close()

    def _finish_sequence(self) -> AxiomError | None:
        first_error: AxiomError | None = None
        try:
            with self._active_call(_TEARDOWN_PERMIT) as ptr:
                native.shutdown_runtime(self._lib, ptr)
        except AxiomError as exc:
            first_error = exc
        with self._cond:
            while self._active > 0:
                self._cond.wait()
        with self._cond:
            streams = list(self._streams)
        for stream in streams:
            try:
                stream.close()
            except AxiomError as exc:
                if first_error is None:
                    first_error = exc
        with self._cond:
            while self._active > 0:
                self._cond.wait()
        runtime_ptr = self._ptr
        if runtime_ptr is not None:
            native.free_runtime(self._lib, runtime_ptr)
        return first_error

    def finish_shutdown(self) -> None:
        """Run the blocking teardown sequence once and publish its result."""
        with self._cond:
            if self._finished:
                error = self._finish_error
                owner = False
            elif self._finishing:
                while not self._finished:
                    self._cond.wait()
                error = self._finish_error
                owner = False
            else:
                self._finishing = True
                error = None
                owner = True
        if not owner:
            if error is not None:
                raise error
            return
        result_error: AxiomError | None = None
        try:
            result_error = self._finish_sequence()
        except AxiomError as exc:
            result_error = exc
        finally:
            with self._cond:
                self._finish_error = result_error
                self._finished = True
                self._finishing = False
                self._state = "closed"
                self._ptr = None
                self._cond.notify_all()
        if result_error is not None:
            raise result_error

    def shutdown(self) -> None:
        """Synchronous teardown: begin closing, finish natively, and free."""
        self.begin_shutdown()
        self.finish_shutdown()


class _SessionCore:
    """Validated session identifier bound to a runtime core."""

    __slots__ = ("_id", "_runtime")

    def __init__(self, runtime: _RuntimeCore, session_id: int) -> None:
        self._runtime = runtime
        self._id = native.validate_id(session_id, name="session_id")

    @property
    def id(self) -> int:
        return self._id

    @property
    def runtime(self) -> _RuntimeCore:
        return self._runtime

    def submit(self, input_json: bytes) -> int:
        return self._runtime.submit_turn(self._id, input_json)

    def cancel(
        self, turn_id: int, *, permit: _TeardownPermit | None = None
    ) -> None:
        self._runtime.cancel_turn(self._id, turn_id, permit=permit)

    def cancel_invocation(
        self, invocation_id: int, *, permit: _TeardownPermit | None = None
    ) -> None:
        self._runtime.cancel_invocation(self._id, invocation_id, permit=permit)

    def set_context(self, context: bytes | None) -> None:
        self._runtime.set_context(self._id, context)

    def export_messages(self) -> Any:
        return self._runtime.export_messages(self._id)

    def subscribe(self, after_seq: int = 0) -> _StreamCore:
        return self._runtime.subscribe(self._id, after_seq)


class _StreamCore:
    """Single-consumer native event stream with poll/close synchronization."""

    __slots__ = (
        "_close_claimed",
        "_cond",
        "_handle",
        "_lib",
        "_poll_inflight",
        "_runtime",
        "_session_id",
        "_state",
    )

    def __init__(
        self,
        lib: Any,
        runtime: _RuntimeCore,
        handle: int,
        session_id: int,
    ) -> None:
        self._lib = lib
        self._runtime = runtime
        self._handle = handle
        self._session_id = session_id
        self._cond = threading.Condition(threading.Lock())
        self._state = "open"  # open | closing | closed
        self._poll_inflight = False
        self._close_claimed = False

    @property
    def session_id(self) -> int:
        return self._session_id

    def poll(self, timeout_ms: int) -> list[dict[str, Any]] | None:
        """Poll at most one batch (or wait up to ``timeout_ms`` for events)."""
        timeout = native.validate_uint32(timeout_ms, "timeout_ms")
        rt_ptr = self._runtime._acquire()
        try:
            with self._cond:
                if self._state == "closing":
                    raise _invalid_state("stream is closing")
                if self._state == "closed":
                    raise _invalid_state("stream is closed")
                if self._poll_inflight:
                    raise _invalid_state("stream already has an in-flight poll")
                self._poll_inflight = True
                handle = self._handle
            try:
                result = native.poll_stream(
                    self._lib, handle, timeout, rt_ptr
                )
            finally:
                with self._cond:
                    self._poll_inflight = False
                    self._cond.notify_all()
            return cast(list[dict[str, Any]] | None, result)
        finally:
            self._runtime._release()

    def begin_close(self) -> None:
        with self._cond:
            if self._state == "open":
                self._state = "closing"
            self._cond.notify_all()

    def close(self) -> None:
        """Wait for an in-flight poll, close the C handle once, and mark closed."""
        with self._cond:
            while True:
                if self._state == "closed":
                    return
                if self._close_claimed:
                    while self._state != "closed":
                        self._cond.wait()
                    return
                if self._poll_inflight:
                    self._cond.wait()
                    continue
                self._close_claimed = True
                if self._state == "open":
                    self._state = "closing"
                handle = self._handle
                break
        try:
            native.close_stream(self._lib, handle)
        finally:
            with self._cond:
                self._handle = 0
                self._state = "closed"
                self._cond.notify_all()
            self._runtime._stream_closed(self)
