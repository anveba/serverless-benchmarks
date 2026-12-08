"""Pluggable trace adapters converting external benchmark logs into Canonical Trace IR.

Built-in adapters:
  - `canonical`:     Canonical IR JSONL (one Session per line)
  - `livemcpbench`:  LiveMCPBench baseline output JSON (`[{"task_id", "messages": [...]}]`)
  - `mcpmark`:       MCPMark trajectory logs (OpenAI Responses API items + `meta.json`)
  - `openai_chat`:   General OpenAI/Anthropic-style tool-calling chat trajectories (JSON / JSONL)
  - `mcp_universe`:  MCP-Universe step trajectories or tracer span dumps
  - `events_jsonl`:  Generic flat timestamped invocation JSONL (`timestamp_ms`, `class`, `payload`)
"""

import json
import os
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from sebs.mcp.replay.ir import Call, Session, Turn, filter_sessions, load_jsonl

SERVER_CLASSES_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "server-classes.json"
)

# LiveMCPBench internal routing meta-tool and local shell sandbox
DEFAULT_LOCAL_EXCLUDE_SERVERS = ("tool-router", "desktop-commander")
LIVEMCPBENCH_ROUTER = {"server": "tool-router", "tool": "route", "class": "memory_rag"}

# MCPMark service -> canonical census workload class
MCPMARK_SERVER_CLASSES = {
    "github": "api_wrapper",
    "notion": "api_wrapper",
    "postgres": "local_data",
    "filesystem": "filesystem_git",
    "playwright": "browser",
    "playwright_webarena": "browser",
}

ADAPTERS: Dict[str, Callable] = {}


def register_adapter(name: str):
    """Decorator to register a trace adapter by format name."""

    def decorator(fn: Callable):
        """Register `fn` under `name` in `ADAPTERS`."""
        ADAPTERS[name] = fn
        return fn

    return decorator


def _normalize(name: str) -> str:
    """Lowercase and strip non-alphanumeric characters from a server name."""
    return "".join(ch for ch in (name or "").lower() if ch.isalnum())


def load_census_classes(benchmark: Optional[str] = None) -> Dict[str, str]:
    """Map normalized server name -> census workload class from bundled server-classes.json."""
    classes: Dict[str, str] = {}
    if not os.path.isfile(SERVER_CLASSES_PATH):
        return classes
    with open(SERVER_CLASSES_PATH) as f:
        by_bench = json.load(f)
    for bench_name, mapping in sorted(by_bench.items()):
        if benchmark is None or bench_name == benchmark:
            for server_key, category in mapping.items():
                classes[_normalize(server_key)] = category
    return classes


def _content_chars(message: dict) -> int:
    """Return the serialized character length of a message's `content` field."""
    content = message.get("content") or ""
    return len(content if isinstance(content, str) else json.dumps(content))


def _load_json_or_jsonl(path: str):
    """Load either a JSON document/array or a JSON-lines file into a list of records."""
    with open(path) as f:
        text = f.read().strip()
    if not text:
        return []
    if text[0] in "[{":
        try:
            obj = json.loads(text)
            return obj if isinstance(obj, list) else [obj]
        except ValueError:
            pass
    return [json.loads(line) for line in text.splitlines() if line.strip()]


@register_adapter("canonical")
def parse_canonical(path: str, **kwargs) -> List[Session]:
    """Load sessions already stored in Canonical Trace IR JSONL format."""
    return load_jsonl(path)


def from_livemcpbench_records(run: list, source: str = "LiveMCPBench") -> List[Session]:
    """Parse an in-memory LiveMCPBench baseline run list into canonical Sessions."""
    classes = load_census_classes("LiveMCPBench")
    sessions: List[Session] = []
    for task in run:
        messages = task.get("messages") or []
        responses = {
            m["tool_call_id"]: _content_chars(m)
            for m in messages
            if m.get("role") == "tool" and "tool_call_id" in m
        }
        turns: List[Turn] = []
        context = 0
        for message in messages:
            if message.get("role") == "assistant":
                calls: List[Call] = []
                output = _content_chars(message)
                for call in message.get("tool_calls") or []:
                    function = call.get("function") or {}
                    arguments = function.get("arguments") or "{}"
                    if not isinstance(arguments, str):
                        arguments = json.dumps(arguments)
                    output += len(arguments)
                    fn_name = function.get("name", "unknown")
                    if fn_name == "execute-tool":
                        try:
                            parsed = json.loads(arguments)
                        except ValueError:
                            parsed = {}
                        server = parsed.get("server_name", "unknown")
                        tool = parsed.get("tool_name", "unknown")
                        wclass = classes.get(_normalize(server), "unknown")
                    elif fn_name == "route":
                        server = LIVEMCPBENCH_ROUTER["server"]
                        tool = LIVEMCPBENCH_ROUTER["tool"]
                        wclass = LIVEMCPBENCH_ROUTER["class"]
                    else:
                        server = "unknown"
                        tool = fn_name
                        wclass = "unknown"
                    calls.append(
                        Call(
                            workload_class=wclass,
                            server=server,
                            tool=tool,
                            arguments_chars=len(arguments),
                            response_chars=responses.get(call.get("id"), 0),
                        )
                    )
                turns.append(
                    Turn(
                        calls=calls,
                        output_chars=output,
                        context_chars=context,
                        think_ms=message.get("think_ms") or message.get("latency_ms"),
                    )
                )
            context += _content_chars(message) + sum(
                len(
                    c["function"].get("arguments")
                    if isinstance(c.get("function", {}).get("arguments"), str)
                    else json.dumps(c.get("function", {}).get("arguments") or "")
                )
                for c in message.get("tool_calls") or []
            )
        sessions.append(
            Session(
                session_id=str(task.get("task_id") or task.get("id") or len(sessions)),
                source=source,
                category=task.get("category"),
                turns=turns,
            )
        )
    return sessions


@register_adapter("livemcpbench")
def parse_livemcpbench(path: str, source: Optional[str] = None, **kwargs) -> List[Session]:
    """Load LiveMCPBench baseline JSON/JSONL records into canonical Sessions."""
    run = _load_json_or_jsonl(path)
    label = source or f"LiveMCPBench/{os.path.splitext(os.path.basename(path))[0]}"
    return from_livemcpbench_records(run, label)


def _responses_item_chars(item: dict) -> int:
    """Approximate character count of an OpenAI Responses API item."""
    itype = item.get("type")
    if itype == "function_call":
        args = item.get("arguments") or ""
        return len(args if isinstance(args, str) else json.dumps(args))
    if itype == "function_call_output":
        out = item.get("output") or ""
        return len(out if isinstance(out, str) else json.dumps(out))
    if itype == "reasoning":
        summary = item.get("summary") or item.get("content") or ""
        return len(summary if isinstance(summary, str) else json.dumps(summary))
    content = item.get("content")
    if isinstance(content, list):
        total = 0
        for part in content:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                total += len(part["text"])
            else:
                total += len(part if isinstance(part, str) else json.dumps(part))
        return total
    return _content_chars(item)


def from_mcpmark_records(
    records: list,
    source: str = "MCPMark",
    server_class_map: Optional[Dict[str, str]] = None,
) -> List[Session]:
    """Parse MCPMark trajectory records (`meta` + `messages`) into canonical Sessions.

    MCPMark logs trajectories in OpenAI Responses API item format:
    `user` prompts, `message` (`role: assistant`), optional `reasoning`, `function_call`,
    and `function_call_output` items. Consecutive assistant/function_call items before the
    next `function_call_output` form a single agent turn (preserving parallel tool calls).
    """
    classes = load_census_classes(None)
    classes.update({_normalize(k): v for k, v in MCPMARK_SERVER_CLASSES.items()})
    if server_class_map:
        classes.update({_normalize(k): v for k, v in server_class_map.items()})

    sessions: List[Session] = []
    for idx, rec in enumerate(records):
        meta = rec.get("meta") if isinstance(rec.get("meta"), dict) else {}
        items = rec.get("messages") or []
        server = str(meta.get("mcp") or rec.get("mcp") or rec.get("server") or "unknown")
        wclass = classes.get(_normalize(server), "unknown")
        model = meta.get("model_name") or meta.get("actual_model_name")
        rec_source = rec.get("source") or (f"MCPMark/{model}" if model else source)
        task_name = str(meta.get("task_name") or rec.get("task_name") or rec.get("task_id") or idx)
        has_prefix = server != "unknown" and not task_name.startswith(f"{server}/")
        session_id = f"{server}/{task_name}" if has_prefix else task_name

        # Map call_id -> response char length from function_call_output items
        outputs: Dict[str, int] = {}
        for item in items:
            if isinstance(item, dict) and item.get("type") == "function_call_output":
                cid = item.get("call_id")
                if cid is not None:
                    outputs[str(cid)] = _responses_item_chars(item)

        turns: List[Turn] = []
        context = 0
        cur_calls: List[Call] = []
        cur_output = 0
        cur_context: Optional[int] = None

        def flush_turn():
            """Append the accumulated assistant turn and reset turn state."""
            nonlocal cur_calls, cur_output, cur_context, context
            if cur_context is None and not cur_calls and cur_output == 0:
                return
            turns.append(
                Turn(
                    calls=cur_calls,
                    output_chars=cur_output,
                    context_chars=cur_context if cur_context is not None else context,
                )
            )
            context += cur_output
            cur_calls = []
            cur_output = 0
            cur_context = None

        for item in items:
            if not isinstance(item, dict):
                continue
            itype = item.get("type")
            role = item.get("role")
            if role == "user" or (itype == "message" and role == "user"):
                flush_turn()
                context += _responses_item_chars(item)
            elif itype == "function_call_output":
                flush_turn()
                context += _responses_item_chars(item)
            elif (itype == "message" and role == "assistant") or itype == "reasoning":
                if cur_calls:
                    # Previous assistant turn emitted calls without an intervening output.
                    flush_turn()
                if cur_context is None:
                    cur_context = context
                cur_output += _responses_item_chars(item)
            elif itype == "function_call":
                if cur_context is None:
                    cur_context = context
                raw_args = item.get("arguments") or "{}"
                args_str = raw_args if isinstance(raw_args, str) else json.dumps(raw_args)
                cur_output += len(args_str)
                tool = str(item.get("name") or "unknown")
                cid = item.get("call_id")
                cur_calls.append(
                    Call(
                        workload_class=wclass,
                        server=server,
                        tool=tool,
                        arguments_chars=len(args_str),
                        response_chars=outputs.get(str(cid), 0) if cid is not None else 0,
                    )
                )
        flush_turn()

        sessions.append(
            Session(
                session_id=session_id,
                source=rec_source,
                category=server,
                turns=turns,
            )
        )
    return sessions


@register_adapter("mcpmark")
def parse_mcpmark(path: str, source: Optional[str] = None, **kwargs) -> List[Session]:
    """Load MCPMark trajectories from a JSON/JSONL bundle or meta.json+messages.json directory."""
    if os.path.isdir(path):
        records = []
        for root, _dirs, files in sorted(os.walk(path)):
            if "messages.json" in files:
                with open(os.path.join(root, "messages.json")) as f:
                    msgs = json.load(f)
                meta = {}
                meta_path = os.path.join(root, "meta.json")
                if os.path.exists(meta_path):
                    with open(meta_path) as f:
                        meta = json.load(f)
                records.append({"meta": meta, "messages": msgs})
        label = source or f"MCPMark/{os.path.basename(os.path.abspath(path))}"
    else:
        records = _load_json_or_jsonl(path)
        label = source or f"MCPMark/{os.path.splitext(os.path.basename(path))[0]}"
    return from_mcpmark_records(records, label, kwargs.get("server_class_map"))


def _split_server_tool(name: str, default_server: str = "unknown") -> Tuple[str, str]:
    """Split namespaced tool names (`server__tool`, `server.tool`, `server/tool`)."""
    for sep in ("__", "/", "."):
        if sep in name:
            srv, tool = name.split(sep, 1)
            return srv, tool
    return default_server, name


def from_openai_chat_records(
    records: list,
    source: str = "openai_chat",
    server_class_map: Optional[Dict[str, str]] = None,
) -> List[Session]:
    """Parse general OpenAI/MCP-Bench-style multi-turn chat trajectories into Sessions."""
    classes = load_census_classes(None)
    if server_class_map:
        classes.update({_normalize(k): v for k, v in server_class_map.items()})

    sessions: List[Session] = []
    for idx, rec in enumerate(records):
        messages = rec.get("messages") or rec.get("conversation") or []
        responses = {
            m.get("tool_call_id"): _content_chars(m)
            for m in messages
            if m.get("role") == "tool" and m.get("tool_call_id") is not None
        }
        turns: List[Turn] = []
        context = 0
        prev_ts = None
        for msg in messages:
            ts = msg.get("timestamp_ms")
            if msg.get("role") == "assistant":
                calls: List[Call] = []
                output = _content_chars(msg)
                for tc in msg.get("tool_calls") or []:
                    fn = tc.get("function") or tc
                    raw_args = fn.get("arguments") or "{}"
                    args_str = raw_args if isinstance(raw_args, str) else json.dumps(raw_args)
                    output += len(args_str)
                    raw_name = fn.get("name", "unknown")
                    srv = tc.get("server") or fn.get("server")
                    if srv:
                        server, tool = srv, raw_name
                    else:
                        server, tool = _split_server_tool(raw_name, rec.get("server", "unknown"))
                    wclass = tc.get("class") or classes.get(_normalize(server), "unknown")
                    calls.append(
                        Call(
                            workload_class=wclass,
                            server=server,
                            tool=tool,
                            arguments_chars=len(args_str),
                            response_chars=responses.get(tc.get("id"), 0),
                            timestamp_ms=tc.get("timestamp_ms"),
                        )
                    )
                think = msg.get("think_ms") or msg.get("latency_ms")
                if think is None and ts is not None and prev_ts is not None:
                    think = max(0.0, float(ts) - float(prev_ts))
                turns.append(
                    Turn(
                        calls=calls,
                        output_chars=output,
                        context_chars=context,
                        think_ms=think,
                        timestamp_ms=ts,
                    )
                )
            if ts is not None:
                prev_ts = ts
            context += _content_chars(msg)
        sessions.append(
            Session(
                session_id=str(rec.get("session_id") or rec.get("task_id") or rec.get("id") or idx),
                source=rec.get("source") or source,
                category=rec.get("category"),
                start_offset_ms=rec.get("start_offset_ms"),
                turns=turns,
            )
        )
    return sessions


@register_adapter("openai_chat")
def parse_openai_chat(path: str, source: Optional[str] = None, **kwargs) -> List[Session]:
    """Load OpenAI/Anthropic chat tool-calling trajectories into canonical Sessions."""
    records = _load_json_or_jsonl(path)
    label = source or os.path.splitext(os.path.basename(path))[0]
    return from_openai_chat_records(records, label, kwargs.get("server_class_map"))


def from_mcp_universe_records(
    records: list,
    source: str = "MCP-Universe",
    server_class_map: Optional[Dict[str, str]] = None,
) -> List[Session]:
    """Parse MCP-Universe / MCP-Bench step-list trajectories (`trajectory` or `records` spans)."""
    classes = load_census_classes(None)
    if server_class_map:
        classes.update({_normalize(k): v for k, v in server_class_map.items()})

    sessions: List[Session] = []
    for idx, rec in enumerate(records):
        steps = rec.get("trajectory") or rec.get("steps") or rec.get("records") or []
        turns: List[Turn] = []
        pending_think: Optional[float] = None
        pending_output = 0
        context = len(str(rec.get("prompt") or rec.get("question") or ""))
        for step in steps:
            data = step.get("data") if isinstance(step.get("data"), dict) else step
            stype = (data.get("type") or step.get("type") or "").lower()
            if stype in ("thought", "llm", "assistant", "plan"):
                dur = data.get("duration_ms") or step.get("duration_ms")
                if dur is None and step.get("duration") is not None:
                    dur = float(step["duration"]) * 1000.0
                if dur is not None:
                    pending_think = (pending_think or 0.0) + float(dur)
                txt = data.get("content") or data.get("response") or ""
                pending_output += len(txt if isinstance(txt, str) else json.dumps(txt))
            elif stype in ("tool_call", "tool", "action") or "tool" in data or "tool_name" in data:
                server = data.get("server") or data.get("server_name") or "unknown"
                tool = data.get("tool") or data.get("tool_name") or "unknown"
                if server == "unknown":
                    server, tool = _split_server_tool(tool)
                args = data.get("arguments") or data.get("params") or {}
                args_str = args if isinstance(args, str) else json.dumps(args)
                out = data.get("output") or data.get("result") or ""
                out_str = out if isinstance(out, str) else json.dumps(out)
                wclass = data.get("class") or classes.get(_normalize(server), "unknown")
                call = Call(
                    workload_class=wclass,
                    server=server,
                    tool=tool,
                    arguments_chars=len(args_str),
                    response_chars=len(out_str),
                    timestamp_ms=step.get("timestamp_ms"),
                )
                turns.append(
                    Turn(
                        calls=[call],
                        output_chars=pending_output + len(args_str),
                        context_chars=context,
                        think_ms=pending_think,
                    )
                )
                context += pending_output + len(args_str) + len(out_str)
                pending_think = None
                pending_output = 0
        if pending_output > 0 or pending_think is not None:
            turns.append(
                Turn(
                    calls=[],
                    output_chars=pending_output,
                    context_chars=context,
                    think_ms=pending_think,
                )
            )
        sessions.append(
            Session(
                session_id=str(rec.get("task_id") or rec.get("trace_id") or rec.get("id") or idx),
                source=rec.get("source") or source,
                category=rec.get("category") or rec.get("domain"),
                turns=turns,
            )
        )
    return sessions


@register_adapter("mcp_universe")
def parse_mcp_universe(path: str, source: Optional[str] = None, **kwargs) -> List[Session]:
    """Load MCP-Universe step-list trajectories into canonical Sessions."""
    records = _load_json_or_jsonl(path)
    label = source or f"MCP-Universe/{os.path.splitext(os.path.basename(path))[0]}"
    return from_mcp_universe_records(records, label, kwargs.get("server_class_map"))


@register_adapter("events_jsonl")
def parse_events_jsonl(path: str, source: Optional[str] = None, **kwargs) -> List[Session]:
    """Parse generic flat invocation JSONL (`timestamp_ms`, `class`/`target`, `payload`).

    Events sharing a `session` id are grouped into sequential turns whose `think_ms` is
    the inter-event timestamp gap; events without `session` become 1-call sessions with
    `start_offset_ms = timestamp_ms`.
    """
    rows = _load_json_or_jsonl(path)
    label = source or os.path.splitext(os.path.basename(path))[0]
    grouped: Dict[str, List[dict]] = {}
    order: List[str] = []
    for i, row in enumerate(rows):
        sid = str(row.get("session") or f"event-{i}")
        if sid not in grouped:
            grouped[sid] = []
            order.append(sid)
        grouped[sid].append(row)

    sessions: List[Session] = []
    for sid in order:
        evts = sorted(grouped[sid], key=lambda r: float(r.get("timestamp_ms", 0.0)))
        start_ms = float(evts[0].get("timestamp_ms", 0.0))
        turns: List[Turn] = []
        prev_ms = start_ms
        for e in evts:
            t_ms = float(e.get("timestamp_ms", prev_ms))
            gap = max(0.0, t_ms - prev_ms)
            prev_ms = t_ms
            wclass = e.get("class") or e.get("workload_class") or e.get("target") or "default"
            payload_obj = e.get("payload")
            arg_chars = len(json.dumps(payload_obj)) if payload_obj is not None else 0
            call = Call(
                workload_class=wclass,
                server=e.get("server", wclass),
                tool=e.get("tool", wclass),
                arguments_chars=arg_chars,
                response_chars=int(e.get("response_chars", 0)),
                timestamp_ms=t_ms,
                payload=payload_obj,
                upstream_spec=e.get("upstream_spec"),
            )
            turns.append(Turn(calls=[call], think_ms=gap, timestamp_ms=t_ms))
        sessions.append(
            Session(session_id=sid, source=label, start_offset_ms=start_ms, turns=turns)
        )
    return sessions


def detect_format(path: str) -> str:
    """Heuristically detect trace format from the first record or directory layout."""
    if os.path.isdir(path):
        for _root, _dirs, files in os.walk(path):
            if "messages.json" in files:
                return "mcpmark"
        return "canonical"
    records = _load_json_or_jsonl(path)
    if not records:
        return "canonical"
    sample = records[0]
    if "turns" in sample:
        return "canonical"
    if "messages" in sample:
        if isinstance(sample.get("meta"), dict) and "mcp" in sample["meta"]:
            return "mcpmark"
        for msg in sample.get("messages") or []:
            if isinstance(msg, dict) and msg.get("type") in (
                "function_call",
                "function_call_output",
            ):
                return "mcpmark"
            for tc in (msg.get("tool_calls") or []) if isinstance(msg, dict) else []:
                name = (tc.get("function") or {}).get("name")
                if name in ("execute-tool", "route"):
                    return "livemcpbench"
        return "openai_chat"
    if any(k in sample for k in ("trajectory", "steps", "records")):
        return "mcp_universe"
    if "timestamp_ms" in sample:
        return "events_jsonl"
    return "canonical"


def load_trace(
    path: str,
    fmt: str = "auto",
    exclude_servers: Iterable[str] = (),
    exclude_classes: Iterable[str] = (),
    include_classes: Optional[Iterable[str]] = None,
    filter_mode: str = "preserve_gaps",
    drop_empty_sessions: bool = True,
    **kwargs,
) -> List[Session]:
    """Load any supported trace file into canonical Sessions and apply optional filtering."""
    resolved_fmt = detect_format(path) if fmt == "auto" else fmt
    if resolved_fmt not in ADAPTERS:
        raise ValueError(f"Unknown trace format {resolved_fmt!r}; available: {sorted(ADAPTERS)}")
    sessions = ADAPTERS[resolved_fmt](path, **kwargs)
    if exclude_servers or exclude_classes or include_classes is not None:
        sessions = filter_sessions(
            sessions,
            exclude_servers=exclude_servers,
            exclude_classes=exclude_classes,
            include_classes=include_classes,
            mode=filter_mode,
            drop_empty_sessions=drop_empty_sessions,
        )
    return sessions
