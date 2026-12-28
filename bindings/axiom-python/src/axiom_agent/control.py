"""Controlled sessions: serialized event pumps, handler tools, and approvals."""

from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self, TypeAlias, TypedDict, cast

from . import _native as native
from ._core import _TEARDOWN_PERMIT, _SessionCore, _StreamCore
from ._handlers import (
    AsyncExecutor,
    AsyncToolContext,
    AsyncWorkItem,
    CancelSignal,
    SyncExecutor,
    SyncWorkItem,
    ToolContext,
)
from .errors import AxiomError
from .types import ActionRisk, JsonObject, Message, Usage

_ISOLATED_ERRORS = (Exception,)

if TYPE_CHECKING:
    from .aio import AsyncRuntime
    from .runtime import Runtime


ApprovalHandler: TypeAlias = Callable[["ApprovalRequest"], bool]
AsyncApprovalResult: TypeAlias = bool | Awaitable[bool]
AsyncApprovalHandler: TypeAlias = Callable[["ApprovalRequest"], AsyncApprovalResult]


@dataclass(frozen=True, slots=True)
class ApprovalRequest:
    """Sanitized approval prompt delivered for an ``on_tool_call`` hook."""

    session_id: int
    turn_id: int
    invocation_id: int
    tool_call_id: str
    tool_name: str
    title: str
    risk: ActionRisk
    arguments: JsonObject


@dataclass(frozen=True, slots=True)
class ControlOptions:
    """Synchronous controlled-session options."""

    approval: ApprovalHandler | None = None
    auto_allow: Sequence[ActionRisk] = ("read",)


@dataclass(frozen=True, slots=True)
class AsyncControlOptions:
    """Asynchronous controlled-session options."""

    approval: AsyncApprovalHandler | None = None
    auto_allow: Sequence[ActionRisk] = ("read",)


class TurnOutcome(TypedDict, total=False):
    """Outcome of a controlled-session turn wait."""

    status: Literal["completed", "failed", "cancelled"]
    reason: str
    final_message: Message
    usage: Usage
    error: dict[str, Any]


_TERMINAL_TYPES = frozenset(("turn.completed", "turn.failed", "turn.cancelled"))
_NEW = "NEW"
_OPEN = "OPEN"
_CLOSING = "CLOSING"
_CLOSED = "CLOSED"


def _is_terminal(event_type: object) -> bool:
    return isinstance(event_type, str) and event_type in _TERMINAL_TYPES


def _consume_task_exception(task: asyncio.Task[None]) -> None:
    if not task.cancelled():
        task.exception()


def _approval_request(
    session_id: int, event: dict[str, Any]
) -> tuple[ApprovalRequest, int, int] | None:
    data = event.get("data")
    if not isinstance(data, dict) or data.get("kind") != "on_tool_call":
        return None
    payload = data.get("payload")
    if not isinstance(payload, dict):
        return None
    call = payload.get("call")
    approval = payload.get("approval")
    if not isinstance(call, dict) or not isinstance(approval, dict):
        return None
    invocation_id = payload.get("invocation_id")
    tool_call_id = payload.get("tool_call_id")
    if (
        not isinstance(invocation_id, int)
        or isinstance(invocation_id, bool)
        or not isinstance(tool_call_id, str)
    ):
        return None
    name = call.get("name")
    if not isinstance(name, str):
        return None
    arguments = call.get("arguments")
    if not isinstance(arguments, dict):
        arguments = {}
    risk_raw = approval.get("risk")
    risk: ActionRisk = (
        cast(ActionRisk, risk_raw)
        if risk_raw in ("read", "write", "destructive")
        else "destructive"
    )
    title = approval.get("title")
    if not isinstance(title, str):
        title = name
    turn_id = event.get("turn_id")
    if not isinstance(turn_id, int) or isinstance(turn_id, bool):
        turn_id = 0
    request = ApprovalRequest(
        session_id=session_id,
        turn_id=turn_id,
        invocation_id=invocation_id,
        tool_call_id=tool_call_id,
        tool_name=name,
        title=title,
        risk=risk,
        arguments=cast(JsonObject, arguments),
    )
    return request, turn_id, invocation_id


def _allow_response() -> dict[str, Any]:
    return {"result": {}}


def _deny_response(message: str) -> dict[str, Any]:
    return {
        "result": {
            "output": {
                "is_error": True,
                "error": {
                    "code": "permission_denied",
                    "message": message,
                },
            }
        }
    }


def _tool_invocation(
    event: dict[str, Any],
) -> tuple[int, str, JsonObject, str] | None:
    data = event.get("data")
    if not isinstance(data, dict):
        return None
    invocation_id = data.get("invocation_id")
    tool_call_id = data.get("tool_call_id")
    tool_name = data.get("tool_name")
    arguments = data.get("arguments")
    if (
        not isinstance(invocation_id, int)
        or isinstance(invocation_id, bool)
        or not isinstance(tool_call_id, str)
        or not isinstance(tool_name, str)
    ):
        return None
    if not isinstance(arguments, dict):
        arguments = {}
    return invocation_id, tool_call_id, cast(JsonObject, arguments), tool_name


class _BaseControlled:
    """Shared token registry and listener ancestry logic for both wrappers."""

    __slots__ = (
        "_known_sessions",
        "_listeners",
        "_lock",
        "_options",
        "_pending_turns",
        "_runtime",
        "_session",
        "_session_id",
        "_state",
        "_token_cond",
        "_token_turn",
        "_tokens",
    )

    def __init__(
        self,
        runtime: Runtime | AsyncRuntime,
        session_id: int,
        options: ControlOptions | AsyncControlOptions | None,
    ) -> None:
        self._runtime = runtime
        self._session_id = session_id
        self._session = _SessionCore(runtime._core, session_id)
        self._options = options or ControlOptions()
        self._state = _NEW
        self._lock = threading.Condition(threading.Lock())
        self._listeners: list[Callable[[dict[str, Any]], None]] = []
        self._token_cond = threading.Condition(threading.Lock())
        self._tokens: dict[int, CancelSignal] = {}
        self._token_turn: dict[int, int] = {}
        self._pending_turns: set[int] = set()
        self._known_sessions: set[int] = {session_id}

    @property
    def id(self) -> int:
        return self._session_id

    def _signal_token(self, invocation_id: int) -> None:
        with self._token_cond:
            signal = self._tokens.get(invocation_id)
        if signal is not None:
            signal.signal()

    def _signal_matching(
        self,
        root_session_id: int,
        scope: set[int],
        turn_id: int,
        invocation_id: int,
        all_flag: bool,
    ) -> None:
        with self._lock:
            known = set(self._known_sessions)
        if all_flag:
            with self._token_cond:
                signals = list(self._tokens.values())
            for signal in signals:
                signal.signal()
            return
        if root_session_id not in known and not (scope & known):
            return
        if invocation_id:
            self._signal_token(invocation_id)
            return
        with self._token_cond:
            entries = list(self._tokens.items())
        for iid, signal in entries:
            if turn_id and self._token_turn.get(iid) != turn_id:
                continue
            signal.signal()

    def _register_token(
        self, invocation_id: int, turn_id: int, signal: CancelSignal
    ) -> None:
        with self._token_cond:
            self._tokens[invocation_id] = signal
            self._token_turn[invocation_id] = turn_id

    def _unregister_token(self, invocation_id: int) -> None:
        with self._token_cond:
            self._tokens.pop(invocation_id, None)
            self._token_turn.pop(invocation_id, None)

    def _clear_tokens(self) -> None:
        with self._token_cond:
            self._tokens.clear()
            self._token_turn.clear()

    def _signal_all_tokens(self) -> None:
        with self._token_cond:
            signals = list(self._tokens.values())
        for signal in signals:
            signal.signal()

    def _add_listener(self, listener: Callable[[dict[str, Any]], None]) -> Callable[[], None]:
        with self._lock:
            self._listeners.append(listener)

        def unsubscribe() -> None:
            with self._lock:
                try:
                    self._listeners.remove(listener)
                except ValueError:
                    pass

        return unsubscribe

    def _listener_snapshot(self) -> tuple[Callable[[dict[str, Any]], None], ...]:
        with self._lock:
            return tuple(self._listeners)

    def _record_terminal_sync(
        self,
        event: dict[str, Any],
        waiters: dict[int, Callable[[TurnOutcome], None]],
    ) -> None:
        turn_id = event.get("turn_id")
        if not isinstance(turn_id, int) or isinstance(turn_id, bool):
            return
        waiter = waiters.pop(turn_id, None)
        self._pending_turns.discard(turn_id)
        event_session_id = event.get("session_id")
        if isinstance(event_session_id, int) and not isinstance(
            event_session_id, bool
        ):
            self._runtime._core.clear_turn_cancel(event_session_id, turn_id)
        if waiter is None:
            return
        event_type = event.get("type")
        if event_type == "turn.completed":
            data = event.get("data")
            if not isinstance(data, dict):
                data = {}
            outcome: TurnOutcome = {
                "status": "completed",
                "reason": data.get("reason", "complete"),
                "final_message": cast(Message, data.get("final_message")),
                "usage": cast(Usage, data.get("usage")),
            }
        elif event_type == "turn.failed":
            data = event.get("data")
            error = data.get("error") if isinstance(data, dict) else None
            if not isinstance(error, dict):
                error = {"code": "internal", "message": "turn failed"}
            outcome = {"status": "failed", "error": error}
        else:
            outcome = {"status": "cancelled"}
        waiter(outcome)


# __SYNC_SECTION__
class ControlledSession(_BaseControlled):
    """Synchronous controlled session with a serialized daemon event pump."""

    __slots__ = (
        "_close_error",
        "_deferred_cleanup",
        "_finalize_by_pump",
        "_last_dispatch",
        "_pump",
        "_streams",
        "_waiters",
    )

    def __init__(
        self,
        runtime: Runtime,
        session_id: int,
        options: ControlOptions | None = None,
        *,
        _hook_acquired: bool = False,
    ) -> None:
        super().__init__(runtime, session_id, options or ControlOptions())
        self._pump: threading.Thread | None = None
        self._streams: dict[int, _StreamCore] = {}
        self._last_dispatch: dict[int, int] = {}
        self._waiters: dict[int, Callable[[TurnOutcome], None]] = {}
        self._close_error: AxiomError | None = None
        self._finalize_by_pump = False
        self._deferred_cleanup: (
            tuple[str, list[int], dict[int, Callable[[TurnOutcome], None]]] | None
        ) = None
        if not _hook_acquired:
            runtime._core.acquire_approval_hook()
        try:
            runtime._core.add_cancel_listener(self._on_cancel)
            runtime._core.register_sync_controlled(self)
            runtime._core.register_child_session(session_id, session_id)
        except BaseException:
            runtime._core.remove_cancel_listener(self._on_cancel)
            runtime._core.unregister_sync_controlled(self)
            runtime._core.release_approval_hook()
            raise

    def _on_cancel(
        self,
        root_session_id: int,
        scope: set[int],
        turn_id: int,
        invocation_id: int,
        all_flag: bool,
    ) -> None:
        self._signal_matching(
            root_session_id, scope, turn_id, invocation_id, all_flag
        )

    def _ensure_open_locked(self) -> None:
        if self._state == _OPEN:
            return
        if self._state != _NEW:
            raise AxiomError(
                "invalid_state", "controlled session is closed"
            )
        stream = self._session.subscribe(0)
        self._streams[self._session_id] = stream
        self._known_sessions.add(self._session_id)
        self._state = _OPEN

    def _ensure_pump_locked(self) -> None:
        if self._pump is not None or self._state != _OPEN:
            return
        thread = threading.Thread(
            target=self._pump_loop,
            name=f"axiom-controlled-{self._session_id}",
            daemon=True,
        )
        self._pump = thread
        thread.start()

    def on_event(
        self, listener: Callable[[dict[str, Any]], None]
    ) -> Callable[[], None]:
        if not callable(listener):
            raise AxiomError("invalid_argument", "listener must be callable")
        with self._lock:
            if self._state == _NEW:
                self._ensure_open_locked()
            elif self._state != _OPEN:
                raise AxiomError(
                    "invalid_state", "controlled session is closed"
                )
            self._listeners.append(listener)
            self._ensure_pump_locked()
        return self._make_unsubscribe(listener)

    def _make_unsubscribe(
        self, listener: Callable[[dict[str, Any]], None]
    ) -> Callable[[], None]:
        def unsubscribe() -> None:
            with self._lock:
                try:
                    self._listeners.remove(listener)
                except ValueError:
                    pass

        return unsubscribe

    def _submit(self, input: Any, wait_for_outcome: bool) -> Any:
        encoded = native.encode_json(input)
        holder: list[TurnOutcome] = []
        done = threading.Event()
        with self._lock:
            if self._state == _NEW:
                self._ensure_open_locked()
            elif self._state != _OPEN:
                raise AxiomError(
                    "invalid_state", "controlled session is closed"
                )
            turn_id = self._session.submit(encoded)
            self._pending_turns.add(turn_id)
            if wait_for_outcome:
                def deliver(outcome: TurnOutcome) -> None:
                    holder.append(outcome)
                    done.set()

                self._waiters[turn_id] = deliver
            self._ensure_pump_locked()
        if not wait_for_outcome:
            return turn_id
        done.wait()
        return holder[0]

    def submit(self, input: Any) -> int:
        return cast(int, self._submit(input, False))

    def run(self, input: Any) -> TurnOutcome:
        return cast(TurnOutcome, self._submit(input, True))

    def cancel(self, turn_id: int) -> None:
        self._runtime._core.cancel_turn(self._session_id, turn_id)

    def cancel_invocation(self, invocation_id: int) -> None:
        self._runtime._core.cancel_invocation(
            self._session_id, invocation_id
        )

    def set_context(self, context: Any) -> None:
        encoded = None if context is None else native.encode_json(context)
        self._runtime._core.set_context(self._session_id, encoded)

    def export_messages(self) -> list[Message]:
        return cast(
            list[Message],
            self._runtime._core.export_messages(self._session_id),
        )

    # -- pump ---------------------------------------------------------------

    def _item_obsolete(
        self,
        session_id: int,
        turn_id: int,
        invocation_id: int,
    ) -> bool:
        with self._lock:
            if self._state != _OPEN:
                return True
        core = self._runtime._core
        return core.is_scope_cancelling(session_id, turn_id, invocation_id)

    def _pump_loop(self) -> None:
        try:
            while True:
                with self._lock:
                    if self._state != _OPEN:
                        break
                    children = [
                        (sid, stream)
                        for sid, stream in self._streams.items()
                        if sid != self._session_id
                    ]
                    root = self._streams.get(self._session_id)
                if root is None:
                    break
                terminal_child: int | None = None
                for child_id, stream in children:
                    try:
                        batch = stream.poll(0)
                    except AxiomError as exc:
                        if self._handle_poll_error(exc, child_id):
                            continue
                        return
                    if batch:
                        for event in batch:
                            self._dispatch(event)
                            if self._state != _OPEN:
                                break
                            if _is_terminal(event.get("type")):
                                terminal_child = child_id
                                break
                    if self._state != _OPEN or terminal_child is not None:
                        break
                if self._state != _OPEN:
                    break
                if terminal_child is not None:
                    self._close_child(terminal_child)
                    continue
                with self._lock:
                    if self._state != _OPEN:
                        break
                    root = self._streams.get(self._session_id)
                if root is None:
                    break
                try:
                    batch = root.poll(50)
                except AxiomError as exc:
                    if self._handle_poll_error(exc, self._session_id):
                        continue
                    return
                if batch:
                    for event in batch:
                        self._dispatch(event)
                        if self._state != _OPEN:
                            break
        except _ISOLATED_ERRORS as exc:
            self._fail_pump(
                AxiomError("internal", f"event pump failed: {type(exc).__name__}")
            )
        finally:
            self._pump_finished()

    def _handle_poll_error(self, exc: AxiomError, session_id: int) -> bool:
        with self._lock:
            if self._state != _OPEN:
                return False
        if session_id != self._session_id and exc.code == "not_found":
            self._close_child(session_id)
            return True
        if self._runtime._core.is_shutdown_cancelled():
            return False
        if self._runtime._core._runtime_gone(exc):
            return False
        self._fail_pump(exc)
        return False

    def _close_child(self, child_id: int) -> None:
        with self._lock:
            stream = self._streams.pop(child_id, None)
        if stream is not None:
            try:
                stream.close()
            except AxiomError:
                _ = None

    def _pump_finished(self) -> None:
        with self._lock:
            if self._state == _CLOSING and self._finalize_by_pump:
                deferred = self._deferred_cleanup
                self._finalize_by_pump = False
                self._deferred_cleanup = None
            else:
                deferred = None
        if deferred is not None:
            prev, pending, waiters = deferred
            try:
                self._run_cleanup(prev, pending, waiters, join_pump=False)
            except AxiomError:
                _ = None

    def _dispatch(self, event: dict[str, Any]) -> None:
        session_id = event.get("session_id")
        seq = event.get("seq")
        if not isinstance(session_id, int) or not isinstance(seq, int):
            return
        with self._lock:
            if self._state != _OPEN:
                return
            last = self._last_dispatch.get(session_id, 0)
            internal = seq > last
            if internal:
                self._last_dispatch[session_id] = seq
            listeners = tuple(self._listeners)
        for listener in listeners:
            try:
                listener(event)
            except _ISOLATED_ERRORS:
                _ = None
        if not internal:
            return
        with self._lock:
            if self._state != _OPEN:
                return
        event_type = event.get("type")
        if _is_terminal(event_type):
            with self._lock:
                self._record_terminal_sync(event, self._waiters)
            return
        if event_type == "subagent.started":
            self._subscribe_child(event)
            return
        if event_type == "hook.request":
            self._dispatch_hook(event)
            return
        if event_type == "tool.invocation_requested":
            self._dispatch_tool(event)
            return
        if event_type == "tool.completed":
            data = event.get("data")
            invocation_id = (
                data.get("invocation_id") if isinstance(data, dict) else None
            )
            if isinstance(invocation_id, int) and not isinstance(
                invocation_id, bool
            ):
                self._runtime._core.clear_invocation_cancel(invocation_id)
            return

    def _subscribe_child(self, event: dict[str, Any]) -> None:
        data = event.get("data")
        if not isinstance(data, dict):
            return
        child_id = data.get("child_session_id")
        if not isinstance(child_id, int) or isinstance(child_id, bool):
            return
        with self._lock:
            if self._state != _OPEN or child_id in self._streams:
                return
        core = self._runtime._core
        core.register_child_session(self._session_id, child_id)
        with self._lock:
            self._known_sessions.add(child_id)
        try:
            stream = core.subscribe(child_id, 0)
        except AxiomError:
            return
        close_stream = False
        with self._lock:
            if self._state != _OPEN or child_id in self._streams:
                close_stream = True
            else:
                self._streams[child_id] = stream
        if close_stream:
            try:
                stream.close()
            except AxiomError:
                _ = None

    def _dispatch_hook(self, event: dict[str, Any]) -> None:
        parsed = _approval_request(self._session_id, event)
        if parsed is None:
            return
        request, turn_id, invocation_id = parsed
        data = event.get("data")
        request_id = data.get("request_id") if isinstance(data, dict) else None
        if not isinstance(request_id, int) or isinstance(request_id, bool):
            return
        core = self._runtime._core
        options = cast(ControlOptions, self._options)
        if request.risk in options.auto_allow:
            self._respond_hook(request_id, _allow_response())
            return
        try:
            executor: SyncExecutor = core.ensure_sync_executor()
        except AxiomError as exc:
            self._fail_pump(exc)
            return
        approval = options.approval
        owner = self

        def obsolete() -> bool:
            return owner._item_obsolete(
                owner._session_id, turn_id, invocation_id
            )

        def run() -> None:
            if approval is None:
                response = _deny_response("approval required")
            else:
                try:
                    allowed = bool(approval(request))
                except _ISOLATED_ERRORS:
                    allowed = False
                if not allowed:
                    response = _deny_response("denied by user")
                else:
                    with owner._lock:
                        still_open = owner._state == _OPEN
                    response = (
                        _allow_response()
                        if still_open
                        else _deny_response("denied by user")
                    )
            owner._respond_hook(request_id, response)

        item = SyncWorkItem(self, obsolete, run)
        if not executor.put(item):
            return

    def _respond_hook(self, request_id: int, response: dict[str, Any]) -> None:
        core = self._runtime._core
        try:
            core.hook_respond(request_id, native.encode_json(response))
        except AxiomError as exc:
            if exc.code == "not_found" or core._runtime_gone(exc):
                return
            self._fail_pump(exc)

    def _dispatch_tool(self, event: dict[str, Any]) -> None:
        parsed = _tool_invocation(event)
        if parsed is None:
            return
        invocation_id, tool_call_id, arguments, tool_name = parsed
        core = self._runtime._core
        handler = core.get_handler(tool_name)
        if handler is None:
            return
        turn_id = event.get("turn_id")
        if not isinstance(turn_id, int) or isinstance(turn_id, bool):
            turn_id = 0
        if self._item_obsolete(self._session_id, turn_id, invocation_id):
            return
        if core.is_scope_cancelling(self._session_id, turn_id, invocation_id):
            return
        try:
            executor = core.ensure_sync_executor()
        except AxiomError as exc:
            self._fail_pump(exc)
            return
        signal = CancelSignal()
        self._register_token(invocation_id, turn_id, signal)
        owner = self

        def obsolete() -> bool:
            return owner._item_obsolete(
                owner._session_id, turn_id, invocation_id
            )

        def discard() -> None:
            owner._unregister_token(invocation_id)

        def progress(delta: str) -> None:
            encoded = native.encode_cstr(delta, "delta")
            owner._runtime._core.tool_progress(invocation_id, encoded)

        context = ToolContext(
            session_id=self._session_id,
            turn_id=turn_id,
            invocation_id=invocation_id,
            tool_call_id=tool_call_id,
            cancelled=signal.thread_event,
            progress=progress,
        )

        def run() -> None:
            try:
                result = handler(arguments, context)
                encoded = native.encode_json(
                    {"is_error": False, "result": result}
                )
            except _ISOLATED_ERRORS:
                encoded = native.encode_json(
                    {
                        "is_error": True,
                        "error": {
                            "code": "internal",
                            "message": "tool handler failed",
                        },
                    }
                )
            finally:
                owner._unregister_token(invocation_id)
            owner._complete_tool(invocation_id, encoded)

        item = SyncWorkItem(self, obsolete, run, discard)
        if not executor.put(item):
            return

    def _complete_tool(self, invocation_id: int, encoded: bytes) -> None:
        core = self._runtime._core
        try:
            core.complete_tool(invocation_id, encoded)
        except AxiomError as exc:
            if exc.code == "not_found" or core._runtime_gone(exc):
                return
            self._fail_pump(exc)

    # -- close --------------------------------------------------------------

    def close(self) -> None:
        with self._lock:
            if self._state == _CLOSED:
                error = self._close_error
                run_cleanup = False
            elif self._state == _CLOSING:
                while self._state != _CLOSED:
                    self._lock.wait()
                error = self._close_error
                run_cleanup = False
            else:
                prev = self._state
                self._state = _CLOSING
                pending = list(self._pending_turns)
                waiters = dict(self._waiters)
                self._waiters.clear()
                self._listeners.clear()
                if (
                    prev == _OPEN
                    and self._pump is not None
                    and self._pump is threading.current_thread()
                ):
                    self._finalize_by_pump = True
                    self._deferred_cleanup = (prev, pending, waiters)
                    return
                run_cleanup = True
                error = None
        if run_cleanup:
            self._run_cleanup(prev, pending, waiters, join_pump=True)
            return
        if error is not None:
            raise error

    def _fail_pump(self, error: AxiomError) -> None:
        with self._lock:
            if self._state != _OPEN:
                return
            prev = self._state
            self._state = _CLOSING
            pending = list(self._pending_turns)
            waiters = dict(self._waiters)
            self._waiters.clear()
            self._listeners.clear()
            on_pump = (
                self._pump is not None
                and self._pump is threading.current_thread()
            )
        primary = error
        self._run_cleanup(
            prev,
            pending,
            waiters,
            join_pump=not on_pump,
            failure_error=primary,
        )

    def _settle_waiters(
        self,
        waiters: dict[int, Callable[[TurnOutcome], None]],
        outcome: TurnOutcome,
    ) -> None:
        for waiter in waiters.values():
            try:
                waiter(outcome)
            except _ISOLATED_ERRORS:
                _ = None

    def _run_cleanup(
        self,
        prev: str,
        pending: list[int],
        waiters: dict[int, Callable[[TurnOutcome], None]],
        *,
        join_pump: bool,
        failure_error: AxiomError | None = None,
    ) -> None:
        first_error: AxiomError | None = None
        try:
            if prev != _NEW:
                for turn_id in pending:
                    try:
                        self._session.cancel(turn_id, permit=_TEARDOWN_PERMIT)
                    except AxiomError as exc:
                        if (
                            exc.code not in ("not_found", "invalid_state")
                            and first_error is None
                        ):
                            first_error = exc
            self._signal_all_tokens()
            core = self._runtime._core
            executor = core._sync_executor
            if executor is not None:
                executor.drop_owner(self)
            if join_pump:
                pump = self._pump
                if pump is not None and pump is not threading.current_thread():
                    pump.join()
            with self._lock:
                streams = list(self._streams.values())
                self._streams.clear()
            for stream in streams:
                try:
                    stream.close()
                except AxiomError as exc:
                    if first_error is None:
                        first_error = exc
            hook_error = core.release_approval_hook()
            if hook_error is not None and first_error is None:
                first_error = hook_error
            core.remove_cancel_listener(self._on_cancel)
            core.unregister_sync_controlled(self)
            self._clear_tokens()
            with self._lock:
                known_sessions = set(self._known_sessions)
            core.clear_session_cancellations(known_sessions)
            if failure_error is not None:
                outcome: TurnOutcome = {
                    "status": "failed",
                    "error": failure_error.to_dict(),
                }
            elif first_error is not None:
                outcome = {"status": "failed", "error": first_error.to_dict()}
            else:
                outcome = {"status": "cancelled"}
            self._settle_waiters(waiters, outcome)
        except _ISOLATED_ERRORS as exc:
            if first_error is None:
                first_error = AxiomError(
                    "internal", f"controlled cleanup failed: {type(exc).__name__}"
                )
        finally:
            with self._lock:
                self._pending_turns.clear()
                self._close_error = first_error
                self._state = _CLOSED
                self._lock.notify_all()
        if first_error is not None:
            raise first_error

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


class AsyncControlledSession(_BaseControlled):
    """Asyncio controlled session with root/child pump tasks on one loop."""

    __slots__ = (
        "_close_error",
        "_close_task",
        "_last_dispatch",
        "_loop",
        "_pump_tasks",
        "_streams",
        "_waiters",
    )

    def __init__(
        self,
        runtime: AsyncRuntime,
        session_id: int,
        loop: asyncio.AbstractEventLoop,
        options: AsyncControlOptions | None = None,
        *,
        _hook_acquired: bool = False,
    ) -> None:
        super().__init__(runtime, session_id, options or AsyncControlOptions())
        self._loop = loop
        self._streams: dict[int, _StreamCore] = {}
        self._last_dispatch: dict[int, int] = {}
        self._waiters: dict[int, asyncio.Future[TurnOutcome]] = {}
        self._pump_tasks: dict[int, asyncio.Task[None]] = {}
        self._close_task: asyncio.Task[None] | None = None
        self._close_error: AxiomError | None = None
        if not _hook_acquired:
            runtime._core.acquire_approval_hook()
        try:
            runtime._core.add_cancel_listener(self._on_cancel)
            runtime._core.register_async_controlled(self)
            runtime._core.register_child_session(session_id, session_id)
        except BaseException:
            runtime._core.remove_cancel_listener(self._on_cancel)
            runtime._core.unregister_async_controlled(self)
            runtime._core.release_approval_hook()
            raise

    def _on_cancel(
        self,
        root_session_id: int,
        scope: set[int],
        turn_id: int,
        invocation_id: int,
        all_flag: bool,
    ) -> None:
        self._signal_matching(
            root_session_id, scope, turn_id, invocation_id, all_flag
        )

    def _bind_loop(self) -> asyncio.AbstractEventLoop:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            raise AxiomError(
                "invalid_state", "event loop is not running"
            ) from None
        if loop is not self._loop:
            raise AxiomError(
                "invalid_state",
                "controlled session is bound to another event loop",
            )
        return loop

    def _ensure_open_locked(self) -> None:
        if self._state == _OPEN:
            return
        if self._state != _NEW:
            raise AxiomError(
                "invalid_state", "controlled session is closed"
            )
        stream = self._session.subscribe(0)
        self._streams[self._session_id] = stream
        self._known_sessions.add(self._session_id)
        self._state = _OPEN

    def _start_pump_locked(
        self, session_id: int, loop: asyncio.AbstractEventLoop
    ) -> None:
        if session_id in self._pump_tasks:
            return
        task = loop.create_task(self._pump_session(session_id))
        self._pump_tasks[session_id] = task
        task.add_done_callback(_consume_task_exception)

    def _start_root_pump_locked(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._state == _OPEN:
            self._start_pump_locked(self._session_id, loop)

    def on_event(
        self, listener: Callable[[dict[str, Any]], None]
    ) -> Callable[[], None]:
        loop = self._bind_loop()
        if not callable(listener):
            raise AxiomError("invalid_argument", "listener must be callable")
        with self._lock:
            if self._state == _NEW:
                self._ensure_open_locked()
            elif self._state != _OPEN:
                raise AxiomError(
                    "invalid_state", "controlled session is closed"
                )
            self._listeners.append(listener)
            self._start_root_pump_locked(loop)
        return self._make_unsubscribe(listener)

    def _make_unsubscribe(
        self, listener: Callable[[dict[str, Any]], None]
    ) -> Callable[[], None]:
        def unsubscribe() -> None:
            with self._lock:
                try:
                    self._listeners.remove(listener)
                except ValueError:
                    pass

        return unsubscribe

    def _admit(
        self,
        loop: asyncio.AbstractEventLoop,
        encoded: bytes,
        wait_for_outcome: bool,
    ) -> tuple[int, asyncio.Future[TurnOutcome] | None]:
        with self._lock:
            if self._state == _NEW:
                self._ensure_open_locked()
            elif self._state != _OPEN:
                raise AxiomError(
                    "invalid_state", "controlled session is closed"
                )
            turn_id = self._session.submit(encoded)
            self._pending_turns.add(turn_id)
            future: asyncio.Future[TurnOutcome] | None = None
            if wait_for_outcome:
                future = loop.create_future()
                self._waiters[turn_id] = future
            self._start_root_pump_locked(loop)
        return turn_id, future

    async def submit(self, input: Any) -> int:
        loop = self._bind_loop()
        encoded = native.encode_json(input)
        turn_id, _future = self._admit(loop, encoded, False)
        return turn_id

    async def run(self, input: Any) -> TurnOutcome:
        loop = self._bind_loop()
        encoded = native.encode_json(input)
        turn_id, future = self._admit(loop, encoded, True)
        assert future is not None
        try:
            return await future
        except asyncio.CancelledError:
            with self._lock:
                self._waiters.pop(turn_id, None)
            await asyncio.shield(self._cancel_turn_on_task_cancel(turn_id))
            raise

    async def _cancel_turn_on_task_cancel(self, turn_id: int) -> None:
        try:
            await asyncio.to_thread(self._session.cancel, turn_id)
        except AxiomError as exc:
            if exc.code not in ("not_found", "invalid_state"):
                raise

    async def cancel(self, turn_id: int) -> None:
        self._bind_loop()
        await asyncio.to_thread(self._session.cancel, turn_id)

    async def cancel_invocation(self, invocation_id: int) -> None:
        self._bind_loop()
        await asyncio.to_thread(self._session.cancel_invocation, invocation_id)

    async def set_context(self, context: Any) -> None:
        self._bind_loop()
        encoded = None if context is None else native.encode_json(context)
        await asyncio.to_thread(
            self._runtime._core.set_context, self._session_id, encoded
        )

    async def export_messages(self) -> list[Message]:
        self._bind_loop()
        result = await asyncio.to_thread(
            self._runtime._core.export_messages, self._session_id
        )
        return cast(list[Message], result)

    # -- pump ---------------------------------------------------------------

    def _item_obsolete(
        self, session_id: int, turn_id: int, invocation_id: int
    ) -> bool:
        with self._lock:
            if self._state != _OPEN:
                return True
        return self._runtime._core.is_scope_cancelling(
            session_id, turn_id, invocation_id
        )

    async def _pump_session(self, session_id: int) -> None:
        runtime = cast("AsyncRuntime", self._runtime)
        try:
            while True:
                with self._lock:
                    if self._state != _OPEN:
                        break
                    stream = self._streams.get(session_id)
                if stream is None:
                    break
                try:
                    batch = await runtime._poll(stream.poll, 50)
                except AxiomError as exc:
                    with self._lock:
                        is_open = self._state == _OPEN
                    if not is_open:
                        break
                    if session_id != self._session_id and exc.code == "not_found":
                        await self._close_child_async(session_id)
                        break
                    core = self._runtime._core
                    if core.is_shutdown_cancelled() or core._runtime_gone(exc):
                        break
                    await self._fail_async(exc)
                    return
                with self._lock:
                    is_open = self._state == _OPEN
                if not is_open:
                    break
                stop = False
                if batch:
                    for event in batch:
                        await self._dispatch_async(event)
                        with self._lock:
                            is_open = self._state == _OPEN
                        if not is_open:
                            stop = True
                            break
                        if (
                            session_id != self._session_id
                            and _is_terminal(event.get("type"))
                        ):
                            stop = True
                            break
                if stop:
                    if session_id != self._session_id:
                        await self._close_child_async(session_id)
                    break
        except asyncio.CancelledError:
            raise
        except _ISOLATED_ERRORS as exc:
            with self._lock:
                is_open = self._state == _OPEN
            if is_open:
                error = (
                    exc
                    if isinstance(exc, AxiomError)
                    else AxiomError(
                        "internal",
                        f"event pump failed: {type(exc).__name__}",
                    )
                )
                await self._fail_async(error)
        finally:
            with self._lock:
                current = asyncio.current_task()
                if self._pump_tasks.get(session_id) is current:
                    self._pump_tasks.pop(session_id, None)

    async def _close_child_async(self, child_id: int) -> None:
        runtime = cast("AsyncRuntime", self._runtime)
        with self._lock:
            stream = self._streams.pop(child_id, None)
        if stream is not None:
            try:
                await runtime._poll(stream.close)
            except AxiomError:
                pass

    async def _dispatch_async(self, event: dict[str, Any]) -> None:
        session_id = event.get("session_id")
        seq = event.get("seq")
        if not isinstance(session_id, int) or not isinstance(seq, int):
            return
        with self._lock:
            if self._state != _OPEN:
                return
            last = self._last_dispatch.get(session_id, 0)
            internal = seq > last
            if internal:
                self._last_dispatch[session_id] = seq
            listeners = tuple(self._listeners)
        for listener in listeners:
            try:
                listener(event)
            except _ISOLATED_ERRORS:
                _ = None
        if not internal:
            return
        with self._lock:
            if self._state != _OPEN:
                return
        event_type = event.get("type")
        if _is_terminal(event_type):
            with self._lock:
                self._record_terminal_async(event)
            return
        if event_type == "subagent.started":
            await self._subscribe_child_async(event)
            return
        if event_type == "hook.request":
            await self._dispatch_hook_async(event)
            return
        if event_type == "tool.invocation_requested":
            await self._dispatch_tool_async(event)
            return
        if event_type == "tool.completed":
            data = event.get("data")
            invocation_id = (
                data.get("invocation_id") if isinstance(data, dict) else None
            )
            if isinstance(invocation_id, int) and not isinstance(
                invocation_id, bool
            ):
                self._runtime._core.clear_invocation_cancel(invocation_id)
            return

    def _record_terminal_async(self, event: dict[str, Any]) -> None:
        turn_id = event.get("turn_id")
        if not isinstance(turn_id, int) or isinstance(turn_id, bool):
            return
        future = self._waiters.pop(turn_id, None)
        self._pending_turns.discard(turn_id)
        event_session_id = event.get("session_id")
        if isinstance(event_session_id, int) and not isinstance(
            event_session_id, bool
        ):
            self._runtime._core.clear_turn_cancel(event_session_id, turn_id)
        if future is None or future.done():
            return
        event_type = event.get("type")
        if event_type == "turn.completed":
            data = event.get("data")
            if not isinstance(data, dict):
                data = {}
            outcome: TurnOutcome = {
                "status": "completed",
                "reason": data.get("reason", "complete"),
                "final_message": cast(Message, data.get("final_message")),
                "usage": cast(Usage, data.get("usage")),
            }
        elif event_type == "turn.failed":
            data = event.get("data")
            error = data.get("error") if isinstance(data, dict) else None
            if not isinstance(error, dict):
                error = {"code": "internal", "message": "turn failed"}
            outcome = {"status": "failed", "error": error}
        else:
            outcome = {"status": "cancelled"}
        future.set_result(outcome)

    async def _subscribe_child_async(self, event: dict[str, Any]) -> None:
        runtime = cast("AsyncRuntime", self._runtime)
        data = event.get("data")
        if not isinstance(data, dict):
            return
        child_id = data.get("child_session_id")
        if not isinstance(child_id, int) or isinstance(child_id, bool):
            return
        with self._lock:
            if self._state != _OPEN or child_id in self._streams:
                return
        core = self._runtime._core
        core.register_child_session(self._session_id, child_id)
        with self._lock:
            self._known_sessions.add(child_id)
        try:
            stream = await asyncio.to_thread(core.subscribe, child_id, 0)
        except AxiomError:
            return
        close_stream = False
        with self._lock:
            if self._state != _OPEN or child_id in self._streams:
                close_stream = True
            else:
                self._streams[child_id] = stream
                self._start_pump_locked(child_id, self._loop)
        if close_stream:
            try:
                await runtime._poll(stream.close)
            except AxiomError:
                pass

    async def _dispatch_hook_async(self, event: dict[str, Any]) -> None:
        parsed = _approval_request(self._session_id, event)
        if parsed is None:
            return
        request, turn_id, invocation_id = parsed
        data = event.get("data")
        request_id = data.get("request_id") if isinstance(data, dict) else None
        if not isinstance(request_id, int) or isinstance(request_id, bool):
            return
        options = cast(AsyncControlOptions, self._options)
        if request.risk in options.auto_allow:
            await self._respond_hook_async(request_id, _allow_response())
            return
        core = self._runtime._core
        try:
            executor: AsyncExecutor = core.ensure_async_executor(self._loop)
        except AxiomError as exc:
            await self._fail_async(exc)
            return
        approval = options.approval
        owner = self

        def obsolete() -> bool:
            return owner._item_obsolete(
                owner._session_id, turn_id, invocation_id
            )

        async def respond(response: dict[str, Any]) -> None:
            await owner._respond_hook_async(request_id, response)

        async def run() -> None:
            if approval is None:
                await respond(_deny_response("approval required"))
                return
            try:
                raw = approval(request)
                if inspect.isawaitable(raw):
                    allowed = bool(await raw)
                else:
                    allowed = bool(raw)
            except _ISOLATED_ERRORS:
                allowed = False
            if not allowed:
                await respond(_deny_response("denied by user"))
                return
            with owner._lock:
                still_open = owner._state == _OPEN
            await respond(
                _allow_response()
                if still_open
                else _deny_response("denied by user")
            )

        item = AsyncWorkItem(self, obsolete, run)
        await executor.put(item)

    async def _respond_hook_async(
        self, request_id: int, response: dict[str, Any]
    ) -> None:
        core = self._runtime._core
        encoded = native.encode_json(response)
        try:
            await asyncio.to_thread(core.hook_respond, request_id, encoded)
        except AxiomError as exc:
            if exc.code == "not_found" or core._runtime_gone(exc):
                return
            await self._fail_async(exc)

    async def _dispatch_tool_async(self, event: dict[str, Any]) -> None:
        parsed = _tool_invocation(event)
        if parsed is None:
            return
        invocation_id, tool_call_id, arguments, tool_name = parsed
        core = self._runtime._core
        handler = core.get_handler(tool_name)
        if handler is None:
            return
        turn_id = event.get("turn_id")
        if not isinstance(turn_id, int) or isinstance(turn_id, bool):
            turn_id = 0
        if self._item_obsolete(self._session_id, turn_id, invocation_id):
            return
        if core.is_scope_cancelling(self._session_id, turn_id, invocation_id):
            return
        try:
            executor = core.ensure_async_executor(self._loop)
        except AxiomError as exc:
            await self._fail_async(exc)
            return
        signal = CancelSignal(loop=self._loop)
        self._register_token(invocation_id, turn_id, signal)
        owner = self
        cancelled = signal.async_event
        assert cancelled is not None

        def obsolete() -> bool:
            return owner._item_obsolete(
                owner._session_id, turn_id, invocation_id
            )

        def discard() -> None:
            owner._unregister_token(invocation_id)

        async def progress(delta: str) -> None:
            encoded = native.encode_cstr(delta, "delta")
            await asyncio.to_thread(core.tool_progress, invocation_id, encoded)

        context = AsyncToolContext(
            session_id=self._session_id,
            turn_id=turn_id,
            invocation_id=invocation_id,
            tool_call_id=tool_call_id,
            cancelled=cancelled,
            progress=progress,
        )

        async def run() -> None:
            try:
                raw = handler(arguments, context)
                if inspect.isawaitable(raw):
                    result = await raw
                else:
                    result = raw
                encoded = native.encode_json(
                    {"is_error": False, "result": result}
                )
            except _ISOLATED_ERRORS:
                encoded = native.encode_json(
                    {
                        "is_error": True,
                        "error": {
                            "code": "internal",
                            "message": "tool handler failed",
                        },
                    }
                )
            finally:
                owner._unregister_token(invocation_id)
            await owner._complete_tool_async(invocation_id, encoded)

        item = AsyncWorkItem(self, obsolete, run, discard)
        await executor.put(item)

    async def _complete_tool_async(
        self, invocation_id: int, encoded: bytes
    ) -> None:
        core = self._runtime._core
        try:
            await asyncio.to_thread(core.complete_tool, invocation_id, encoded)
        except AxiomError as exc:
            if exc.code == "not_found" or core._runtime_gone(exc):
                return
            await self._fail_async(exc)

    def _create_cleanup_task_locked(
        self,
        loop: asyncio.AbstractEventLoop,
        prev: str,
        pending: set[int],
        waiters: dict[int, asyncio.Future[TurnOutcome]],
        pumps: list[asyncio.Task[None]],
        failure_error: AxiomError | None,
    ) -> asyncio.Task[None]:
        task = loop.create_task(
            self._cleanup_async(
                prev, pending, waiters, pumps, failure_error
            )
        )
        self._close_task = task
        task.add_done_callback(_consume_task_exception)
        return task

    async def _fail_async(self, error: AxiomError) -> None:
        current = asyncio.current_task()
        with self._lock:
            if self._state != _OPEN:
                return
            prev = self._state
            self._state = _CLOSING
            pending = set(self._pending_turns)
            waiters = dict(self._waiters)
            self._waiters.clear()
            self._listeners.clear()
            pumps = [
                task
                for task in self._pump_tasks.values()
                if task is not current
            ]
            task = self._create_cleanup_task_locked(
                self._loop, prev, pending, waiters, pumps, error
            )
        try:
            await asyncio.shield(task)
        except AxiomError:
            pass

    @staticmethod
    def _settle_futures(
        waiters: dict[int, asyncio.Future[TurnOutcome]],
        outcome: TurnOutcome,
    ) -> None:
        for future in waiters.values():
            if not future.done():
                future.set_result(outcome)

    async def _cleanup_async(
        self,
        prev: str,
        pending: set[int],
        waiters: dict[int, asyncio.Future[TurnOutcome]],
        pumps: list[asyncio.Task[None]],
        failure_error: AxiomError | None,
    ) -> None:
        first_error: AxiomError | None = None
        core = self._runtime._core
        try:
            if prev != _NEW:
                for turn_id in pending:
                    try:
                        await asyncio.to_thread(
                            self._session.cancel,
                            turn_id,
                            permit=_TEARDOWN_PERMIT,
                        )
                    except AxiomError as exc:
                        if (
                            exc.code not in ("not_found", "invalid_state")
                            and first_error is None
                        ):
                            first_error = exc
            self._signal_all_tokens()
            executor = core._async_executor
            if executor is not None:
                executor.drop_owner(self)
            if pumps:
                await asyncio.gather(*pumps, return_exceptions=True)
            with self._lock:
                streams = list(self._streams.values())
                self._streams.clear()
            runtime = cast("AsyncRuntime", self._runtime)
            for stream in streams:
                try:
                    await runtime._poll(stream.close)
                except AxiomError as exc:
                    if first_error is None:
                        first_error = exc
            hook_error = await asyncio.to_thread(
                core.release_approval_hook
            )
            if hook_error is not None and first_error is None:
                first_error = hook_error
            core.remove_cancel_listener(self._on_cancel)
            core.unregister_async_controlled(self)
            self._clear_tokens()
            with self._lock:
                known_sessions = set(self._known_sessions)
            core.clear_session_cancellations(known_sessions)
        except asyncio.CancelledError:
            raise
        except _ISOLATED_ERRORS as exc:
            if first_error is None:
                first_error = (
                    exc
                    if isinstance(exc, AxiomError)
                    else AxiomError(
                        "internal",
                        f"controlled session cleanup failed: {type(exc).__name__}",
                    )
                )
        finally:
            primary = failure_error if failure_error is not None else first_error
            if primary is not None:
                outcome: TurnOutcome = {
                    "status": "failed",
                    "error": primary.to_dict(),
                }
            else:
                outcome = {"status": "cancelled"}
            self._settle_futures(waiters, outcome)
            with self._lock:
                self._pending_turns.clear()
                self._close_error = first_error
                self._state = _CLOSED
                self._lock.notify_all()
        if first_error is not None:
            raise first_error

    async def close(self) -> None:
        loop = self._bind_loop()
        with self._lock:
            prev = self._state
            task = self._close_task
            if task is None:
                error = self._close_error
                if prev == _CLOSED:
                    task = None
                else:
                    self._state = _CLOSING
                    pending = set(self._pending_turns)
                    waiters = dict(self._waiters)
                    self._waiters.clear()
                    self._listeners.clear()
                    pumps = list(self._pump_tasks.values())
                    task = self._create_cleanup_task_locked(
                        loop, prev, pending, waiters, pumps, None
                    )
            else:
                error = None
        if task is not None:
            await asyncio.shield(task)
        elif error is not None:
            raise error

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()
