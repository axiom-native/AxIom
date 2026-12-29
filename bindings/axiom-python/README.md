# axiom-native

Python host binding for the AxIom embedded agent runtime over the stable C ABI v1 (ctypes; JSON wire
schema v2). Distribution `axiom-native`, import `axiom_agent`, Python >= 3.11. Supported wheels:
`win_amd64`, `macosx_11_0_arm64`, and `manylinux_2_35_x86_64`.

- The native library is bundled at `axiom_agent/_lib`, and the wheel matches the package version:
  `axiom_agent.__version__` must equal `axiom_version()`. Loading raises `AxiomError` with
  `abi_mismatch` on an ABI version mismatch and `invalid_state` on a package version mismatch.
- `AXIOM_LIBRARY_PATH` overrides the packaged native library path (for source checkouts and local
  builds).
- `Runtime` is the synchronous host handle; `AsyncRuntime` wraps the same runtime with loop-affine
  `asyncio` facades. Failures raise `AxiomError` with a stable string `code`.

## Install

Install from PyPI (the wheel bundles the native library, so there is no separate runtime
dependency):

```sh
pip install axiom-native
```

Each GitHub Release also attaches the platform wheels named
`axiom_native-<version>-py3-none-<platform>.whl`; install one directly with `pip install <wheel>`.

## Sync quickstart

The scripted provider bridge needs no credentials or network; real hosts configure built-in providers
in `RuntimeConfig.providers` instead.

```python
import time

from axiom_agent import AxiomError, Runtime


def emit_with_retry(rt: Runtime, request_id: int, chunk: dict) -> None:
    while True:
        try:
            rt.provider_emit(request_id, chunk)
            return
        except AxiomError as exc:
            if exc.code == "invalid_state" and exc.message == "provider_queue_full":
                time.sleep(0.001)  # yield, then resend the same chunk
                continue
            raise


with Runtime({}) as rt:
    rt.register_provider_bridge({"id": "script"})
    session = rt.create_session(
        {"profile": {"provider_id": "script", "model": "fixture", "tools": []}}
    )
    stream = session.events(0)
    session.submit({"text": "hi"})
    done = False
    try:
        while not done:
            batch = stream.poll(50)  # returns None on timeout; next_batch() blocks
            if batch is None:
                continue
            for event in batch:
                event_type = event["type"]
                if event_type == "text.delta":
                    print(event["data"]["delta"], end="", flush=True)
                elif event_type == "provider.request":
                    request_id = int(event["data"]["request_id"])
                    emit_with_retry(
                        rt, request_id, {"type": "text_delta", "delta": "hi"}
                    )
                    emit_with_retry(
                        rt, request_id, {"type": "finish", "reason": "stop"}
                    )
                    rt.provider_complete(request_id)
                elif event_type in (
                    "turn.completed",
                    "turn.failed",
                    "turn.cancelled",
                ):
                    print()
                    done = True
                    break
    finally:
        stream.close()
```

`with Runtime({}) as rt:` calls `rt.shutdown()` on exit; call `rt.shutdown()` directly when not
using the context manager. Events are plain `dict` envelopes (`{"type", "data", ...}`); see
`types.py` for the TypedDict mirrors. `EventStream` is single-consumer: a session has one consumer at
a time, a second consumer raises `invalid_state`, and `after_seq` replays from a cursor.

## Tools and controlled sessions

`register_tool(spec, handler)` registers a host tool plus a synchronous handler for controlled
sessions. The handler receives `(arguments, ctx)` and returns a JSON value; `ctx` is a `ToolContext`
with `session_id`, `turn_id`, `invocation_id`, `tool_call_id`, `cancelled`, and `progress(delta)`.
`register_host_tool(spec)` registers the manual path: each call arrives as
`tool.invocation_requested` and the host replies with
`rt.complete_tool(invocation_id, {"is_error": False, "result": ...})` (or
`{"is_error": True, "error": {"code": ..., "message": ...}}`).

`register_action(action, handler=None)` registers an action tool (`{"tool": ToolSpec, "title",
"risk"}` with `risk` in `read`/`write`/`destructive`) plus approval metadata and an optional handler.

A controlled session owns the session's single event subscription, dispatches handler tools, answers
approvals, pumps subagent child streams, and resolves `run(input)` with a `TurnOutcome`
(`{"status": "completed" | "failed" | "cancelled", ...}`):

```python
from axiom_agent import ControlOptions, Runtime

ECHO_SPEC = {
    "name": "echo",
    "description": "Echo the provided text",
    "parameters": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
        "additionalProperties": False,
    },
}

with Runtime({}) as rt:
    rt.register_provider_bridge({"id": "script"})
    rt.register_tool(ECHO_SPEC, lambda arguments, ctx: arguments["text"])
    rt.register_action(
        {
            "tool": {**ECHO_SPEC, "name": "write_note"},
            "title": "Write note",
            "risk": "write",
        },
        lambda arguments, ctx: arguments["text"],
    )
    with rt.create_controlled_session(
        {
            "profile": {
                "provider_id": "script",
                "model": "fixture",
                "tools": ["echo", "write_note"],
            }
        },
        ControlOptions(approval=lambda request: True, auto_allow=("read",)),
    ) as session:
        unsubscribe = session.on_event(lambda event: None)
        outcome = session.run({"text": "echo me"})
        print(outcome["status"])
        unsubscribe()
```

- Risks in `auto_allow` (default `("read",)`) run without asking. Every other action is passed to the
  `approval` handler as an `ApprovalRequest` (`session_id`, `turn_id`, `invocation_id`,
  `tool_call_id`, `tool_name`, `title`, `risk`, `arguments`); returning `False`, raising, or
  omitting the handler denies the call with `permission_denied` and the turn continues.
- Tool handlers and approvals share one bounded executor per runtime: 4 worker threads (or 4 worker
  tasks in `AsyncRuntime`) with a queue of 64 work items. Handler exceptions become failed
  `ToolOutput`s (`internal`) without leaking host details.
- `ctx.progress(delta)` emits a `tool.progress` event. A full queue raises `AxiomError` with
  `code == "invalid_state"` and `message == "tool_progress_queue_full"`; yield and resend the same
  delta. `ctx.cancelled` is a `threading.Event` (sync) or an `asyncio.Event` (async).
- `session.on_event(listener)` receives every event pumped for the session and its child sessions and
  returns an unsubscribe callable. `close()` settles pending runs as `cancelled` and stops the pumps;
  the controlled session is also a context manager.

## Async API

`AsyncRuntime` binds to the first active event loop that uses it; calling it from another loop raises
`AxiomError` `invalid_state`. Control-plane calls run off-loop on the default executor, while
blocking stream polls and closes run on a dedicated poll executor owned by the runtime.

```python
import asyncio

from axiom_agent import AxiomError, AsyncRuntime


async def emit_with_retry(rt: AsyncRuntime, request_id: int, chunk: dict) -> None:
    while True:
        try:
            await rt.provider_emit(request_id, chunk)
            return
        except AxiomError as exc:
            if exc.code == "invalid_state" and exc.message == "provider_queue_full":
                await asyncio.sleep(0.001)  # yield, then resend the same chunk
                continue
            raise


async def main() -> None:
    async with AsyncRuntime({}) as rt:
        await rt.register_provider_bridge({"id": "script"})
        session = await rt.create_session(
            {"profile": {"provider_id": "script", "model": "fixture", "tools": []}}
        )
        stream = session.events(0)
        await session.submit({"text": "hi"})
        try:
            async for event in stream:
                event_type = event["type"]
                if event_type == "text.delta":
                    print(event["data"]["delta"], end="", flush=True)
                elif event_type == "provider.request":
                    request_id = int(event["data"]["request_id"])
                    await emit_with_retry(
                        rt, request_id, {"type": "text_delta", "delta": "hi"}
                    )
                    await emit_with_retry(
                        rt, request_id, {"type": "finish", "reason": "stop"}
                    )
                    await rt.provider_complete(request_id)
                elif event_type in (
                    "turn.completed",
                    "turn.failed",
                    "turn.cancelled",
                ):
                    print()
                    break
        finally:
            await stream.aclose()


asyncio.run(main())
```

- `await rt.create_session(...)`, `await session.submit(...)`, `await session.cancel(...)`,
  `await session.export_messages()`, `await rt.shutdown()`; `async with AsyncRuntime({}) as rt:`
  calls `await rt.shutdown()` on exit.
- Handlers passed to `AsyncRuntime.register_tool` and `AsyncRuntime.register_action` must be
  `async def` (for example `async def echo_handler(arguments, ctx): await ctx.progress("...");
  return arguments["text"]`); a synchronous handler raises `invalid_argument`. Controlled sessions
  use `AsyncControlOptions` and `AsyncControlledSession` with `await session.run(...)`,
  `await session.close()`, and `async with`.
- `AsyncEventStream` is single-consumer and only one `__anext__` may be in flight at a time; a second
  concurrent await raises `invalid_state`. A cancelled `__anext__` (for example from
  `asyncio.wait_for` or `asyncio.timeout`) releases its claim so the next `__anext__` can resume
  polling.
- Close streams with `await stream.aclose()`; a closed stream ends iteration with
  `StopAsyncIteration`.

## Errors and types

`AxiomError` carries `code`, `message`, and optional provider diagnostics `status`, `network`, and
`retry_after_ms` (`to_dict()` / `from_dict()` convert to and from the wire error object). Stable
codes: `invalid_argument`, `invalid_state`, `not_found`, `session_busy`, `provider_error`,
`cancelled`, `internal`, `abi_mismatch`, and `permission_denied`.

`types.py` provides `TypedDict` mirrors of the wire schema v2 (`RuntimeConfig`, `SessionConfig`,
`AgentProfile`, `ToolSpec`, `ActionConfig`, `TurnInput`, `EventEnvelope`, per-event types, and more)
plus `LogRecord`. They are type hints only: no validation, defaulting, or conversion happens at
runtime, so fields added within schema v2 remain readable.

## Logging callback

`rt.set_log_callback(callback)` installs a `LogRecord(level, target, message, fields)` callback;
`None` unregisters it. `level` is one of `"trace"`, `"debug"`, `"info"`, `"warn"`, or `"error"`, and
`fields` is a metadata-only dict. The callback runs synchronously on native threads: it must return
quickly and must not call back into the runtime. Exceptions raised by the callback are isolated. On
`AsyncRuntime`, use `await rt.set_log_callback(callback)`.

## Examples

`examples/python-cli/` contains two runnable CLI hosts over the wheel with no credentials or network:
both use a scripted provider bridge and a host `echo` tool with stdin approval.

- `sync_cli.py` — synchronous `Runtime` and `EventStream.next_batch()` loop.
- `async_cli.py` — `AsyncRuntime`, `async for event in stream`, and `asyncio` signal handling.

Both accept `--yes` (approve without prompting), `--approval-delay-ms`, and `--cancel-after-ms`. With
the wheel installed and the two scripts in the current directory:

```sh
python sync_cli.py --yes
python async_cli.py --yes
```

Each prints `provider_requests=2` and `final=AxIom` on success.

## Development and testing

Run from the repository root. Source-tree tests locate `build/sdk/stage` automatically; set
`AXIOM_LIBRARY_PATH` when the staged library lives elsewhere:

```sh
ruff check bindings/axiom-python examples/python-cli
mypy --strict bindings/axiom-python/src
python bindings/axiom-python/scripts/build_wheel.py
python -m unittest discover -s bindings/axiom-python/tests -p 'test_*.py'
```

`build_wheel.py` validates that root `Cargo.toml`, `pyproject.toml`, and `axiom_agent.__version__`
agree, builds the C ABI release library, and writes the platform wheel to
`bindings/axiom-python/dist/`. `node scripts/parity.mjs` also runs the Python contract-parity lane.
