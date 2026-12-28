"""Synchronous AxIom Python CLI host example.

Demonstrates a scripted provider bridge, a host tool completed after a
human-in-the-loop approval, and cooperative cancellation through either
Ctrl+C or ``--cancel-after-ms``. No network or credentials are used.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import queue
import sys
import threading
import time
from typing import Any

from axiom_agent import AxiomError, Runtime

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

    def read_line(self, cancel_event: threading.Event) -> str:
        """Return the next line, or ``""`` on EOF/cancellation."""
        while not cancel_event.is_set():
            try:
                return self._lines.get_nowait()
            except queue.Empty:
                pass
            if self._done.is_set():
                return ""
            try:
                return self._lines.get(timeout=0.05)
            except queue.Empty:
                continue
        return ""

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


def _emit_with_retry(rt: Runtime, request_id: int, chunk: Any) -> None:
    while True:
        try:
            rt.provider_emit(request_id, chunk)
            return
        except AxiomError as exc:
            if (
                exc.code == "invalid_state"
                and exc.message == "provider_queue_full"
            ):
                time.sleep(0.001)
                continue
            raise


def _script_provider(rt: Runtime, data: dict[str, Any]) -> None:
    messages = data["request"].get("messages") or []
    has_tool_result = any(
        isinstance(message, dict) and message.get("role") == "tool"
        for message in messages
    )
    request_id = int(data["request_id"])
    if has_tool_result:
        _emit_with_retry(
            rt, request_id, {"type": "text_delta", "delta": "AxIom"}
        )
        _emit_with_retry(
            rt,
            request_id,
            {"type": "usage", "usage": {"input_tokens": 5, "output_tokens": 1}},
        )
        _emit_with_retry(
            rt, request_id, {"type": "finish", "reason": "stop"}
        )
    else:
        _emit_with_retry(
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
        _emit_with_retry(
            rt,
            request_id,
            {
                "type": "tool_call_delta",
                "index": 0,
                "arguments_delta": '"AxIom"}',
            },
        )
        _emit_with_retry(
            rt,
            request_id,
            {"type": "usage", "usage": {"input_tokens": 3, "output_tokens": 2}},
        )
        _emit_with_retry(
            rt, request_id, {"type": "finish", "reason": "tool_calls"}
        )
    rt.provider_complete(request_id)


def _wait_delay(
    cancel_event: threading.Event, delay_ms: int
) -> bool:
    deadline = time.monotonic() + max(0, delay_ms) / 1000.0
    while not cancel_event.is_set():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return True
        cancel_event.wait(min(remaining, 0.05))
    return False


def _approve_and_complete(
    rt: Runtime,
    data: dict[str, Any],
    reader: _LineReader,
    cancel_event: threading.Event,
    auto_approve: bool,
    approval_delay_ms: int,
) -> None:
    arguments = data.get("arguments") or {}
    rendered = json.dumps(
        arguments, ensure_ascii=False, separators=(",", ":")
    )
    print(f"\ntool request: {data.get('tool_name')} {rendered}")
    if not _wait_delay(cancel_event, approval_delay_ms):
        return
    if cancel_event.is_set():
        return
    if auto_approve:
        answer = "y"
    else:
        sys.stdout.write("approve? [y/N] ")
        sys.stdout.flush()
        answer = reader.read_line(cancel_event)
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
        rt.complete_tool(int(data["invocation_id"]), output)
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


def _run(args: argparse.Namespace) -> int:
    auto_approve = bool(args.yes)
    cancel_after_ms = args.cancel_after_ms
    rt = Runtime({})
    reader = _LineReader()
    cancel_event = threading.Event()
    cancel_seen = False
    exit_code = 0
    timer: threading.Timer | None = None
    stream = None
    interrupted = False
    try:
        rt.register_provider_bridge({"id": "script"})
        rt.register_host_tool(_ECHO_SPEC)
        session = rt.create_session(
            {
                "profile": {
                    "provider_id": "script",
                    "model": "fixture",
                    "tools": ["echo"],
                }
            }
        )
        turn_id = session.submit({"text": "回显 AxIom"})
        print(f"turn {turn_id} submitted: 回显 AxIom")

        def request_cancel() -> None:
            if cancel_event.is_set():
                return
            cancel_event.set()
            try:
                session.cancel(turn_id)
            except AxiomError as exc:
                if exc.code not in ("not_found", "invalid_state"):
                    print(f"cancel failed: {exc}", file=sys.stderr)

        def interrupt() -> None:
            nonlocal interrupted
            if interrupted:
                raise SystemExit(130)
            interrupted = True
            if not cancel_event.is_set():
                cancel_event.set()
                try:
                    session.cancel(turn_id)
                except AxiomError as exc:
                    if exc.code not in ("not_found", "invalid_state"):
                        print(f"cancel failed: {exc}", file=sys.stderr)

        if cancel_after_ms is not None:
            timer = threading.Timer(
                max(0, cancel_after_ms) / 1000.0, request_cancel
            )
            timer.daemon = True
            timer.start()

        stream = session.events()
        requests = 0
        text_chunks: list[str] = []
        printed_text = False
        done = False
        while not done:
            try:
                batch = stream.next_batch()
                for event in batch:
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
                        _script_provider(rt, data)
                    elif event_type == "tool.invocation_requested":
                        if cancel_after_ms is None:
                            _approve_and_complete(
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
                        done = True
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
                        done = True
                        break
                    elif event_type == "turn.cancelled":
                        if printed_text:
                            sys.stdout.write("\n")
                            sys.stdout.flush()
                        print("terminal=turn.cancelled")
                        cancel_seen = True
                        done = True
                        break
            except KeyboardInterrupt:
                try:
                    interrupt()
                except SystemExit as exc:
                    exit_code = int(exc.code or 1)
                    break
                continue
    except AxiomError as exc:
        print(f"error: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        cancel_event.set()
        reader.close()
        if timer is not None:
            timer.cancel()
            timer.join(timeout=1.0)
        if stream is not None:
            with contextlib.suppress(AxiomError):
                stream.close()
        try:
            rt.shutdown()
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
    return _run(_parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
