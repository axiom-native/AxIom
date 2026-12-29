"""Synchronous handle, lifecycle, and locking core over the C ABI.

Locks only guard state transitions and snapshots. Blocking native calls,
condition waits, user callbacks, and event waits always run outside the state
lock. Public entries require an open runtime; teardown-only calls use the
private ``_TEARDOWN_PERMIT`` while the runtime is shutting down.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from typing import Any, TypeAlias, cast

from . import _native as native

_ISOLATED_ERRORS = (Exception,)
_CALLBACK_ERRORS = (BaseException,)
from ._handlers import (
    AsyncExecutor,
    HandlerRegistry,
    SyncExecutor,
)
from .errors import AxiomError
from .types import LogLevel, LogRecord

CancelListener: TypeAlias = Callable[[int, set[int], int, int, bool], None]

_LOG_LEVELS: dict[int, LogLevel] = {
    0: "trace",
    1: "debug",
    2: "info",
    3: "warn",
    4: "error",
}


def _invoke_log_callback(
    user_callback: Callable[[LogRecord], None],
    level: int,
    target: bytes | None,
    message: bytes | None,
    fields_json: bytes | None,
) -> None:
    """Copy native strings into a value object and isolate user exceptions."""
    try:
        target_text = (target or b"").decode("utf-8", "replace")
        message_text = (message or b"").decode("utf-8", "replace")
        try:
            parsed = json.loads(fields_json or b"{}")
        except _ISOLATED_ERRORS:
            parsed = {}
        fields = parsed if isinstance(parsed, dict) else {}
        user_callback(
            LogRecord(
                level=_LOG_LEVELS.get(int(level), "error"),
                target=target_text,
                message=message_text,
                fields=cast(dict[str, Any], fields),
            )
        )
    except _CALLBACK_ERRORS:
        _ = None


class _TeardownPermit:
    """Private capability allowing teardown calls while the runtime is closing."""

    __slots__ = ()


_TEARDOWN_PERMIT = _TeardownPermit()


def _invalid_state(message: str) -> AxiomError:
    return AxiomError("invalid_state", message)


def lookup_name(container: Any, *path: str) -> str | None:
    """Return a non-empty string at a nested dict path, else None."""
    current: Any = container
    for key in path:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current if isinstance(current, str) and current else None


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
        self._handlers = HandlerRegistry()
        self._executor_cond = threading.Condition(threading.Lock())
        self._sync_executor: SyncExecutor | None = None
        self._async_executor: AsyncExecutor | None = None
        self._async_executor_loop: Any = None
        self._sync_executor_closed = False
        self._async_executor_closed = False
        self._sync_controlled: set[Any] = set()
        self._async_controlled: set[Any] = set()
        self._cancel_cond = threading.Condition(threading.Lock())
        self._cancel_listeners: set[CancelListener] = set()
        self._cancelled_turns: set[tuple[int, int]] = set()
        self._cancelled_invocations: dict[int, int] = {}
        self._parents: dict[int, int] = {}
        self._children: dict[int, set[int]] = {}
        self._shutdown_cancelled = False
        self._approval_cond = threading.Condition(threading.Lock())
        self._approval_state = "idle"  # idle | registering | ready | closing
        self._approval_hook_id: int | None = None
        self._approval_refs = 0
        self._log_callback_state = "idle"  # idle | updating
        self._log_callback_ref: Any = None
        self._log_callback_c: Any = None
        self._log_callback_cond = threading.Condition(threading.Lock())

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
        with self._cancel_cond:
            tracked = sid in self._parents
            if tracked:
                self._cancelled_turns.add((sid, tid))
            scope = self._descendants_locked(sid)
            listeners = list(self._cancel_listeners)
        try:
            with self._active_call(permit) as ptr:
                native.cancel_turn(self._lib, ptr, sid, tid)
        except AxiomError:
            with self._cancel_cond:
                self._cancelled_turns.discard((sid, tid))
            raise
        # Cancel natively before waking handlers: otherwise a handler can return
        # and submit a success result before the runtime records the cancellation.
        self._notify_cancel_listeners(
            listeners, sid, scope, tid, 0, False
        )

    def cancel_invocation(
        self,
        session_id: int,
        invocation_id: int,
        *,
        permit: _TeardownPermit | None = None,
    ) -> None:
        sid = native.validate_id(session_id, name="session_id")
        iid = native.validate_id(invocation_id, name="invocation_id")
        with self._cancel_cond:
            tracked = sid in self._parents
            if tracked:
                self._cancelled_invocations[iid] = sid
            listeners = list(self._cancel_listeners)
        try:
            with self._active_call(permit) as ptr:
                native.cancel_invocation(self._lib, ptr, sid, iid)
        except AxiomError:
            with self._cancel_cond:
                self._cancelled_invocations.pop(iid, None)
            raise
        # Cancel natively before waking handlers: otherwise a handler can return
        # and submit a success result before the runtime records the cancellation.
        self._notify_cancel_listeners(
            listeners, sid, {sid}, 0, iid, False
        )

    def _descendants_locked(self, session_id: int) -> set[int]:
        scope = {session_id}
        stack = [session_id]
        while stack:
            current = stack.pop()
            for child in self._children.get(current, ()):
                if child not in scope:
                    scope.add(child)
                    stack.append(child)
        return scope

    @staticmethod
    def _notify_cancel_listeners(
        listeners: list[CancelListener],
        root_session_id: int,
        scope: set[int],
        turn_id: int,
        invocation_id: int,
        all_flag: bool,
    ) -> None:
        for listener in listeners:
            try:
                listener(
                    root_session_id,
                    scope,
                    turn_id,
                    invocation_id,
                    all_flag,
                )
            except _ISOLATED_ERRORS:
                _ = None

    def add_cancel_listener(self, listener: CancelListener) -> None:
        with self._cancel_cond:
            self._cancel_listeners.add(listener)

    def remove_cancel_listener(self, listener: CancelListener) -> None:
        with self._cancel_cond:
            self._cancel_listeners.discard(listener)

    def register_child_session(self, parent_id: int, child_id: int) -> None:
        with self._cancel_cond:
            self._parents[child_id] = parent_id
            self._children.setdefault(parent_id, set()).add(child_id)

    def is_scope_cancelling(
        self,
        session_id: int,
        turn_id: int,
        invocation_id: int,
    ) -> bool:
        with self._cancel_cond:
            if self._shutdown_cancelled:
                return True
            if invocation_id in self._cancelled_invocations:
                return True
            if (session_id, turn_id) in self._cancelled_turns:
                return True
            cancelled_sessions = {sid for sid, _tid in self._cancelled_turns}
            current = session_id
            visited: set[int] = set()
            while current in self._parents and current not in visited:
                visited.add(current)
                parent = self._parents[current]
                if parent in cancelled_sessions:
                    return True
                current = parent
            return False

    def is_shutdown_cancelled(self) -> bool:
        with self._cancel_cond:
            return self._shutdown_cancelled

    def clear_turn_cancel(self, session_id: int, turn_id: int) -> None:
        with self._cancel_cond:
            self._cancelled_turns.discard((session_id, turn_id))

    def clear_invocation_cancel(self, invocation_id: int) -> None:
        with self._cancel_cond:
            self._cancelled_invocations.pop(invocation_id, None)

    def clear_session_cancellations(self, session_ids: Iterable[int]) -> None:
        """Forget cancellation bookkeeping for sessions owned by a closed wrapper."""
        ids = set(session_ids)
        if not ids:
            return
        with self._cancel_cond:
            self._cancelled_turns = {
                entry for entry in self._cancelled_turns if entry[0] not in ids
            }
            self._cancelled_invocations = {
                iid: sid
                for iid, sid in self._cancelled_invocations.items()
                if sid not in ids
            }

    # -- handlers and executors --------------------------------------------

    def get_handler(self, name: str) -> Callable[..., Any] | None:
        return self._handlers.get(name)

    def set_handler(self, name: str, handler: Callable[..., Any]) -> None:
        self._handlers.set(name, handler)

    def delete_handler(self, name: str) -> None:
        self._handlers.delete(name)

    def ensure_sync_executor(self) -> SyncExecutor:
        with self._executor_cond:
            if self._sync_executor_closed:
                raise _invalid_state("runtime is shutting down")
            executor = self._sync_executor
            if executor is None:
                with self._cond:
                    if self._state != "open":
                        raise _invalid_state("runtime is shutting down")
                executor = SyncExecutor()
                self._sync_executor = executor
            return executor

    def ensure_async_executor(self, loop: Any) -> AsyncExecutor:
        with self._executor_cond:
            if self._async_executor_closed:
                raise _invalid_state("runtime is shutting down")
            executor = self._async_executor
            if executor is None:
                with self._cond:
                    if self._state != "open":
                        raise _invalid_state("runtime is shutting down")
                executor = AsyncExecutor(loop)
                self._async_executor = executor
                self._async_executor_loop = loop
            elif self._async_executor_loop is not loop:
                raise _invalid_state("runtime is bound to another event loop")
            return executor

    def shutdown_sync_executor(self) -> None:
        with self._executor_cond:
            self._sync_executor_closed = True
            executor = self._sync_executor
        if executor is not None:
            executor.shutdown()

    def shutdown_async_executor(self) -> None:
        with self._executor_cond:
            self._async_executor_closed = True
            executor = self._async_executor
        if executor is not None:
            executor.shutdown()

    # -- controlled session registry and approval hook ---------------------

    def register_sync_controlled(self, wrapper: Any) -> None:
        with self._cond:
            self._sync_controlled.add(wrapper)

    def unregister_sync_controlled(self, wrapper: Any) -> None:
        with self._cond:
            self._sync_controlled.discard(wrapper)

    def register_async_controlled(self, wrapper: Any) -> None:
        with self._cond:
            self._async_controlled.add(wrapper)

    def unregister_async_controlled(self, wrapper: Any) -> None:
        with self._cond:
            self._async_controlled.discard(wrapper)

    def sync_controlled_sessions(self) -> list[Any]:
        with self._cond:
            return list(self._sync_controlled)

    def async_controlled_sessions(self) -> list[Any]:
        with self._cond:
            return list(self._async_controlled)

    def acquire_approval_hook(self) -> None:
        with self._approval_cond:
            while self._approval_state in ("registering", "closing"):
                self._approval_cond.wait()
            if self._approval_state == "ready":
                self._approval_refs += 1
                return
            self._approval_state = "registering"
        config = native.encode_json(
            {"kind": "on_tool_call", "approval_policy": {"auto_allow": []}}
        )
        try:
            hook_id = self.register_hook(config)
        except BaseException:
            with self._approval_cond:
                self._approval_state = "idle"
                self._approval_cond.notify_all()
            raise
        with self._approval_cond:
            self._approval_hook_id = hook_id
            self._approval_refs = 1
            self._approval_state = "ready"
            self._approval_cond.notify_all()

    def release_approval_hook(self) -> AxiomError | None:
        with self._approval_cond:
            while self._approval_state == "registering":
                self._approval_cond.wait()
            if self._approval_state != "ready" or self._approval_refs <= 0:
                return None
            self._approval_refs -= 1
            if self._approval_refs > 0:
                return None
            self._approval_state = "closing"
            hook_id = self._approval_hook_id
            self._approval_hook_id = None
        error: AxiomError | None = None
        if hook_id is not None:
            try:
                self.unregister_hook(hook_id, permit=_TEARDOWN_PERMIT)
            except AxiomError as exc:
                if exc.code != "not_found" and not self._runtime_gone(exc):
                    error = exc
        with self._approval_cond:
            self._approval_refs = 0
            self._approval_state = "idle"
            self._approval_cond.notify_all()
        return error

    def _runtime_gone(self, error: AxiomError) -> bool:
        if error.code != "invalid_state":
            return False
        with self._cond:
            return self._state != "open"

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

    def register_tool_with_handler(
        self,
        spec_json: bytes,
        name: str,
        handler: Callable[..., Any] | None,
    ) -> None:
        previous = self._handlers.swap(name, handler)
        try:
            with self._active_call() as ptr:
                native.register_tool(self._lib, ptr, spec_json)
        except BaseException:
            self._handlers.restore(name, previous)
            raise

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

    def register_action_with_handler(
        self,
        action_json: bytes,
        name: str,
        handler: Callable[..., Any] | None,
    ) -> None:
        previous = self._handlers.swap(name, handler)
        try:
            with self._active_call() as ptr:
                native.register_action(self._lib, ptr, action_json)
        except BaseException:
            self._handlers.restore(name, previous)
            raise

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

    def set_log_callback(
        self, callback: Callable[[LogRecord], None] | None
    ) -> None:
        if callback is not None and not callable(callback):
            raise AxiomError(
                "invalid_argument", "log callback must be callable or None"
            )
        self._update_log_callback(callback, permit=None)

    def _update_log_callback(
        self,
        callback: Callable[[LogRecord], None] | None,
        *,
        permit: _TeardownPermit | None,
    ) -> None:
        with self._log_callback_cond:
            while self._log_callback_state == "updating":
                self._log_callback_cond.wait()
            self._log_callback_state = "updating"
        new_ref: Callable[[LogRecord], None] | None = None
        new_c: Any = None
        try:
            with self._active_call(permit) as ptr:
                if callback is None:
                    native.set_log_callback(self._lib, ptr, None)
                else:
                    new_ref = callback

                    def dispatch(
                        level: int,
                        target: bytes | None,
                        message: bytes | None,
                        fields_json: bytes | None,
                    ) -> None:
                        _invoke_log_callback(
                            callback, level, target, message, fields_json
                        )

                    new_c = native.LOG_CALLBACK(dispatch)
                    native.set_log_callback(self._lib, ptr, new_c)
            with self._log_callback_cond:
                self._log_callback_ref = new_ref
                self._log_callback_c = new_c
        finally:
            with self._log_callback_cond:
                self._log_callback_state = "idle"
                self._log_callback_cond.notify_all()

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
        with self._cancel_cond:
            self._shutdown_cancelled = True
            listeners = list(self._cancel_listeners)
        self._notify_cancel_listeners(
            listeners, 0, set(), 0, 0, True
        )
        for stream in streams:
            stream.begin_close()

    def close_sync_controlled_sessions(self) -> AxiomError | None:
        """Close every synchronous controlled session, returning the first error."""
        first_error: AxiomError | None = None
        for wrapper in self.sync_controlled_sessions():
            try:
                wrapper.close()
            except AxiomError as exc:
                if first_error is None:
                    first_error = exc
        return first_error

    def _finish_sequence(self) -> AxiomError | None:
        first_error: AxiomError | None = None
        self.shutdown_sync_executor()
        try:
            self._update_log_callback(None, permit=_TEARDOWN_PERMIT)
        except AxiomError as exc:
            first_error = exc
        try:
            with self._active_call(_TEARDOWN_PERMIT) as ptr:
                native.shutdown_runtime(self._lib, ptr)
        except AxiomError as exc:
            if first_error is None:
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
        self._handlers.clear()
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
        first_error = self.close_sync_controlled_sessions()
        finish_error: AxiomError | None = None
        try:
            self.finish_shutdown()
        except AxiomError as exc:
            finish_error = exc
        if first_error is not None:
            raise first_error
        if finish_error is not None:
            raise finish_error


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
