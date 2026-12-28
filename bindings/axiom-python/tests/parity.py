"""Cross-language contract runner for the Python binding.

Mirrors bindings/axiom-napi/tests/parity.cjs: each scenario registers its
provider bridge, hooks, actions, tools, and root session, then drives steps
from observed events while collecting every alias stream for comparison.
"""

from __future__ import annotations

import json
import queue
import sys
import threading
import time
from pathlib import Path
from typing import Any

import helpers
from axiom_agent import AxiomError, Runtime

helpers.ensure_native_library_env()

_ERRORS = (Exception,)
_ISOLATION_ERRORS = (BaseException,)
TERMINALS = frozenset(
    {"turn.completed", "turn.failed", "turn.cancelled"}
)
_EVENT_TIMEOUT_S = 5.0
_SCENARIO_TIMEOUT_S = 20.0


def _emit_with_retry(
    runtime: Runtime, request_id: int, chunk: Any
) -> None:
    while True:
        try:
            runtime.provider_emit(request_id, chunk)
            return
        except AxiomError as exc:
            if (
                exc.code == "invalid_state"
                and exc.message == "provider_queue_full"
            ):
                time.sleep(0.001)
                continue
            raise


def _start_stream(
    alias: str,
    session: Any,
    after_seq: int,
    items: queue.Queue[dict[str, Any]],
    stops: list[threading.Event],
) -> None:
    stream = session.events(after_seq)
    stop = threading.Event()
    stops.append(stop)

    def pump() -> None:
        try:
            while not stop.is_set():
                batch = stream.poll(50)
                if stop.is_set():
                    return
                if batch is None:
                    continue
                for event in batch:
                    items.put({"alias": alias, "event": event})
                    if event.get("type") in TERMINALS:
                        return
        except _ISOLATION_ERRORS as exc:
            if not stop.is_set():
                items.put({"alias": alias, "error": exc})

    threading.Thread(
        target=pump,
        name=f"axiom-parity-{alias}",
        daemon=True,
    ).start()


def _execute_action(
    runtime: Runtime,
    action: dict[str, Any],
    alias: str,
    event: dict[str, Any],
    aliases: dict[str, dict[str, Any]],
    alias_order: list[str],
    items: queue.Queue[dict[str, Any]],
    stops: list[threading.Event],
) -> None:
    op = action.get("op")
    value = action.get("value")
    data = event.get("data") or {}
    if op == "emit":
        _emit_with_retry(runtime, int(data["request_id"]), value)
    elif op == "complete":
        request_id = int(data["request_id"])
        if value is None:
            runtime.provider_complete(request_id)
        else:
            runtime.provider_complete(request_id, value)
    elif op == "resolve":
        runtime.complete_tool(int(data["invocation_id"]), value)
    elif op == "hook_respond":
        runtime.hook_respond(int(data["request_id"]), value)
    elif op == "cancel":
        event_turn_id = event.get("turn_id")
        turn_id = (
            event_turn_id
            if event_turn_id is not None
            else data["turn_id"]
        )
        aliases[alias]["session"].cancel(turn_id)
    elif op == "subscribe":
        child_alias = str(value)
        child_session = runtime.session(int(data["child_session_id"]))
        aliases[child_alias] = {
            "session": child_session,
            "events": [],
        }
        if child_alias not in alias_order:
            alias_order.append(child_alias)
        _start_stream(
            child_alias, child_session, 0, items, stops
        )
    else:
        raise ValueError(f"unknown action {op!r}")


def _snapshot(
    aliases: dict[str, dict[str, Any]], alias_order: list[str]
) -> dict[str, Any]:
    events: dict[str, Any] = {}
    messages: dict[str, Any] = {}
    for alias in alias_order:
        entry = aliases.get(alias)
        if entry is None:
            continue
        events[alias] = list(entry["events"])
        try:
            messages[alias] = entry["session"].export_messages()
        except _ISOLATION_ERRORS:
            messages[alias] = []
    return {"events": events, "messages": messages}


def _run_scenario(
    name: str, scenario: dict[str, Any], out_path: Path
) -> None:
    runtime = Runtime(scenario.get("runtime") or {})
    aliases: dict[str, dict[str, Any]] = {}
    alias_order: list[str] = []
    items: queue.Queue[dict[str, Any]] = queue.Queue()
    stops: list[threading.Event] = []
    caught: Exception | None = None
    result: dict[str, Any] | None = None
    try:
        runtime.register_provider_bridge({"id": "script"})
        for hook in scenario.get("hooks") or []:
            runtime.register_hook(hook)
        for action in scenario.get("actions") or []:
            tool = action["tool"]
            runtime.register_action(
                {
                    "tool": tool,
                    "title": action.get("title", ""),
                    "risk": action.get("risk", "write"),
                }
            )
        for tool in scenario.get("tools") or []:
            runtime.register_host_tool(tool)
        root = runtime.create_session(scenario["session"])
        aliases["root"] = {"session": root, "events": []}
        alias_order.append("root")
        _start_stream("root", root, 0, items, stops)
        root.submit(scenario["input"])
        terminals: set[str] = set()
        occurrences: dict[tuple[str, str], int] = {}
        deadline = time.monotonic() + _SCENARIO_TIMEOUT_S
        while not all(alias in terminals for alias in alias_order):
            if time.monotonic() > deadline:
                raise TimeoutError(f"scenario {name}: timed out")
            try:
                item = items.get(timeout=_EVENT_TIMEOUT_S)
            except queue.Empty:
                raise TimeoutError(
                    f"scenario {name}: event timeout"
                ) from None
            error = item.get("error")
            if error is not None:
                raise error
            alias = item["alias"]
            event = item["event"]
            aliases[alias]["events"].append(event)
            event_type = event.get("type")
            key = (alias, str(event_type))
            occurrence = occurrences.get(key, 0) + 1
            occurrences[key] = occurrence
            for step in scenario.get("steps") or []:
                on = step.get("on") or {}
                if (
                    on.get("session") == alias
                    and on.get("type") == event_type
                    and int(on.get("occurrence", 1)) == occurrence
                ):
                    for action in step.get("actions") or []:
                        _execute_action(
                            runtime,
                            action,
                            alias,
                            event,
                            aliases,
                            alias_order,
                            items,
                            stops,
                        )
            if event_type in TERMINALS:
                terminals.add(alias)
        result = _snapshot(aliases, alias_order)
    except _ERRORS as exc:
        caught = exc
        result = _snapshot(aliases, alias_order)
    finally:
        for stop in stops:
            stop.set()
        try:
            runtime.shutdown()
        except _ERRORS as exc:
            if caught is None:
                caught = exc
    if result is not None:
        out_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    if caught is not None:
        raise caught


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    contracts_dir = Path(
        args[0] if len(args) > 0 else "../../../tests/contracts"
    ).resolve()
    out_dir = Path(
        args[1] if len(args) > 1 else "../../../build/sdk/parity/python"
    ).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    for file_path in sorted(contracts_dir.glob("*.json")):
        name = file_path.stem
        scenario = json.loads(file_path.read_text(encoding="utf-8"))
        try:
            _run_scenario(name, scenario, out_dir / file_path.name)
        except _ERRORS as exc:
            print(
                f"python parity failed: {name}: {exc}",
                file=sys.stderr,
            )
            return 1
        print(f"{name}: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
