"""asyncio AxIom Python CLI host example.

Same scripted provider, approval, and cancellation flow as ``sync_cli.py``,
written against ``AsyncRuntime`` and an async event stream.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import queue
import signal
import sys
import threading
from typing import Any

from axiom_agent import AsyncRuntime, AxiomError

_READER_ERRORS = (Exception,)
_ECHO_SPEC: dict[str, Any] = {
    "name": "echo",
    "description": "Echo the provided text",
    "parameters": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
        "additionalProperties": False,
    },
}


class _LineReader:
    """Daemon stdin reader feeding a bounded capacity-one line queue."""

    def __init__(self) -> None:
        self._lines: queue.Queue[str] = queue.Queue(maxsize=1)
        self._done = threading.Event()
        self._stop = threading.Event()
        threading.Thread(
            target=self._read, name="axiom-cli-stdin", daemon=True
        ).start()

    def _read(self) -> None:
        try:
            while not self._stop.is_set():
                line = sys.stdin.readline()
                if line == "":
                    break
                self._put(line.rstrip("\r\n"))
        except _READER_ERRORS:
            pass
        finally:
            self._done.set()

    def _put(self, line: str) -> None:
        while not self._stop.is_set():
            try:
                self._lines.put(line, timeout=0.05)
                return
            except queue.Full:
                continue

    @property
    def done(self) -> bool:
        return self._done.is_set()

    def try_read(self) -> str | None:
        try:
            return self._lines.get_nowait()
        except queue.Empty:
            return None

    def close(self) -> None:
        self._stop.set()


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--yes", action="store_true", help="approve without prompting")
    parser.add_argument(
        "--approval-delay-ms",
        type=int,
        default=0,
        help="wait before answering a tool approval",
    )
    parser.add_argument(
        "--cancel-after-ms",
        type=int,
        default=None,
        help="cancel the turn mid-approval after this delay",
    )
    return parser.parse_args(argv)


async def _emit_with_retry(
    rt: AsyncRuntime, request_id: int, chunk: Any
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


async def _script_provider(rt: AsyncRuntime, data: dict[str, Any]) -> None:
    messages = data["request"].get("messages") or []
    has_tool_result = any(
        isinstance(message, dict) and message.get("role") == "tool"
        for message in messages
    )
    request_id = int(data["request_id"])
    if has_tool_result:
        await _emit_with_retry(
            rt, request_id, {"type": "text_delta", "delta": "AxIom"}
        )
        await _emit_with_retry(
            rt,
            request_id,
            {"type": "usage", "usage": {"input_tokens": 5, "output_tokens": 1}},
        )
        await _emit_with_retry(
            rt, request_id, {"type": "finish", "reason": "stop"}
        )
    else:
        await _emit_with_retry(
            rt,
            request_id,
            {
                "type": "tool_call_delta",
                "index": 0,
                "id": "call_1",
                "name": "echo",
                "arguments_delta": '{"text":',
            },
        )
        await _emit_with_retry(
            rt,
            request_id,
            {
                "type": "tool_call_delta",
                "index": 0,
                "arguments_delta": '"AxIom"}',
            },
        )
        await _emit_with_retry(
            rt,
            request_id,
            {"type": "usage", "usage": {"input_tokens": 3, "output_tokens": 2}},
        )
        await _emit_with_retry(
            rt, request_id, {"type": "finish", "reason": "tool_calls"}
        )
    await rt.provider_complete(request_id)


async def _wait_delay(
    cancel_event: asyncio.Event, delay_ms: int
) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0, delay_ms) / 1000.0
    while not cancel_event.is_set():
        remaining = deadline - loop.time()
        if remaining <= 0:
            return True
        try:
            await asyncio.wait_for(
                cancel_event.wait(), timeout=min(remaining, 0.05)
            )
        except TimeoutError:
            continue
    return False


async def _read_line(
    reader: _LineReader, cancel_event: asyncio.Event
) -> str:
    while not cancel_event.is_set():
        line = reader.try_read()
        if line is not None:
            return line
        if reader.done:
            return ""
        await asyncio.sleep(0.05)
    return ""


async def _approve_and_complete(
    rt: AsyncRuntime,
    data: dict[str, Any],
    reader: _LineReader,
    cancel_event: asyncio.Event,
    auto_approve: bool,
    approval_delay_ms: int,
) -> None:
    arguments = data.get("arguments") or {}
    rendered = json.dumps(
        arguments, ensure_ascii=False, separators=(",", ":")
    )
    print(f"\ntool request: {data.get('tool_name')} {rendered}")
    if not await _wait_delay(cancel_event, approval_delay_ms):
        return
    if cancel_event.is_set():
        return
    if auto_approve:
        answer = "y"
    else:
        sys.stdout.write("approve? [y/N] ")
        sys.stdout.flush()
        answer = await _read_line(reader, cancel_event)
        if cancel_event.is_set():
            return
    allowed = answer.strip() in ("y", "Y", "yes")
    if allowed:
        output: dict[str, Any] = {
            "is_error": False,
            "result": arguments.get("text"),
        }
    else:
        output = {
            "is_error": True,
            "error": {
                "code": "permission_denied",
                "message": "denied by user",
            },
        }
        print("denied")
    try:
        await rt.complete_tool(int(data["invocation_id"]), output)
    except AxiomError as exc:
        if cancel_event.is_set() and exc.code == "not_found":
            return
        raise


def _assistant_text(message: Any) -> str:
    if not isinstance(message, dict):
        return ""
    content = message.get("content") or []
    parts: list[str] = []
    for part in content:
        if isinstance(part, dict) and part.get("type") == "text":
            parts.append(str(part.get("text", "")))
    return "".join(parts)


async def _run(args: argparse.Namespace) -> int:
    loop = asyncio.get_running_loop()
    auto_approve = bool(args.yes)
    cancel_after_ms = args.cancel_after_ms
    rt = AsyncRuntime({})
    reader = _LineReader()
    cancel_event = asyncio.Event()
    cancel_seen = False
    exit_code = 0
    cancel_task: asyncio.Task[None] | None = None
    timer_handle: asyncio.TimerHandle | None = None
    stream = None
    installed_loop_handler = False
    installed_signal_handler = False
    previous_sigint: Any = None
    try:
        await rt.register_provider_bridge({"id": "script"})
        await rt.register_host_tool(_ECHO_SPEC)
        session = await rt.create_session(
            {
                "profile": {
                    "provider_id": "script",
                    "model": "fixture",
                    "tools": ["echo"],
                }
            }
        )
        turn_id = await session.submit({"text": "回显 AxIom"})
        print(f"turn {turn_id} submitted: 回显 AxIom")

        async def cancel_turn() -> None:
            try:
                await session.cancel(turn_id)
            except AxiomError as exc:
                if exc.code not in ("not_found", "invalid_state"):
                    print(f"cancel failed: {exc}", file=sys.stderr)

        def schedule_cancel() -> None:
            nonlocal cancel_task
            if cancel_event.is_set() or cancel_seen:
                return
            cancel_event.set()
            if cancel_task is None or cancel_task.done():
                cancel_task = asyncio.create_task(cancel_turn())

        interrupted = False

        def handle_interrupt() -> None:
            nonlocal interrupted
            if interrupted:
                raise KeyboardInterrupt
            interrupted = True
            schedule_cancel()

        previous_sigint = signal.getsignal(signal.SIGINT)
        try:
            loop.add_signal_handler(signal.SIGINT, handle_interrupt)
            installed_loop_handler = True
        except (NotImplementedError, RuntimeError):
            signal.signal(
                signal.SIGINT,
                lambda _signum, _frame: loop.call_soon_threadsafe(
                    handle_interrupt
                ),
            )
            installed_signal_handler = True

        if cancel_after_ms is not None:
            timer_handle = loop.call_later(
                max(0, cancel_after_ms) / 1000.0, schedule_cancel
            )

        stream = session.events()
        requests = 0
        text_chunks: list[str] = []
        printed_text = False
        async for event in stream:
            event_type = event.get("type")
            data = event.get("data") or {}
            if event_type == "text.delta":
                delta = str(data.get("delta", ""))
                sys.stdout.write(delta)
                sys.stdout.flush()
                text_chunks.append(delta)
                printed_text = True
            elif event_type == "provider.request":
                requests += 1
                await _script_provider(rt, data)
            elif event_type == "tool.invocation_requested":
                if cancel_after_ms is None:
                    await _approve_and_complete(
                        rt,
                        data,
                        reader,
                        cancel_event,
                        auto_approve,
                        args.approval_delay_ms,
                    )
            elif event_type == "turn.completed":
                final_text = "".join(text_chunks) or _assistant_text(
                    data.get("final_message")
                )
                if printed_text:
                    sys.stdout.write("\n")
                    sys.stdout.flush()
                print("terminal=turn.completed")
                print(f"provider_requests={requests}")
                print(f"final={final_text}")
                break
            elif event_type == "turn.failed":
                if printed_text:
                    sys.stdout.write("\n")
                    sys.stdout.flush()
                print("terminal=turn.failed")
                error = data.get("error") or {}
                print(
                    f"turn failed: {error.get('message', '')}",
                    file=sys.stderr,
                )
                exit_code = 1
                break
            elif event_type == "turn.cancelled":
                if printed_text:
                    sys.stdout.write("\n")
                    sys.stdout.flush()
                print("terminal=turn.cancelled")
                cancel_seen = True
                break
    except AxiomError as exc:
        print(f"error: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        cancel_event.set()
        reader.close()
        if timer_handle is not None:
            timer_handle.cancel()
        if installed_loop_handler:
            with contextlib.suppress(NotImplementedError, ValueError):
                loop.remove_signal_handler(signal.SIGINT)
        if installed_signal_handler or installed_loop_handler:
            with contextlib.suppress(ValueError, OSError):
                signal.signal(signal.SIGINT, previous_sigint)
        if cancel_task is not None:
            with contextlib.suppress(AxiomError, asyncio.CancelledError):
                await cancel_task
        if stream is not None:
            with contextlib.suppress(AxiomError):
                await stream.aclose()
        try:
            await rt.shutdown()
        except AxiomError as exc:
            print(f"shutdown failed: {exc}", file=sys.stderr)
            exit_code = 1
    if cancel_after_ms is not None and not cancel_seen:
        print(
            "expected turn.cancelled for --cancel-after-ms",
            file=sys.stderr,
        )
        exit_code = 1
    return exit_code


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except KeyboardInterrupt:
        return 130
    except AxiomError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
