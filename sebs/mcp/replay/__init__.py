"""Decoupled trace-replay framework for serverless MCP benchmarks.

Four cleanly separated layers:
  1. `ir.py`       — Canonical Trace IR (`Session -> Turn -> Call`) + filtering
  2. `adapters.py` — Pluggable trace parsers (`canonical`, `livemcpbench`, `mcpmark`,
                     `openai_chat`, `mcp_universe`, `events_jsonl`)
  3. `models.py`   — Delay models, arrival models, and distribution-backed `WorkloadResolver`
  4. `invokers.py` — Pluggable `MCPInvoker`, `HTTPInvoker`, and `DryRunInvoker`
  5. `engine.py`   — `ReplayEngine`, `Recorder`, `timeline`, `summarize`

Backwards-compatible helpers (`replay`, `think_ms`, `fill_arguments`, `timeline`, `summarize`)
are re-exported at package level.
"""

from typing import Any, Dict, List, Optional, Sequence

from sebs.mcp.replay.adapters import (
    ADAPTERS,
    DEFAULT_LOCAL_EXCLUDE_SERVERS,
    detect_format,
    from_livemcpbench_records,
    from_mcp_universe_records,
    from_mcpmark_records,
    from_openai_chat_records,
    load_trace,
    register_adapter,
)
from sebs.mcp.replay.engine import GAP_BUCKETS_S, Recorder, ReplayEngine, summarize, timeline
from sebs.mcp.replay.invokers import DryRunInvoker, HTTPInvoker, Invoker, MCPInvoker
from sebs.mcp.replay.ir import (
    Call,
    Session,
    Turn,
    filter_sessions,
    load_jsonl,
    normalize_sessions,
    save_jsonl,
)
from sebs.mcp.replay.models import (
    DEFAULT_LLM,
    ArrivalModel,
    ConstantDelay,
    DelayModel,
    FixedIntervalArrival,
    PoissonArrival,
    RecordedDelay,
    TokenLLMDelay,
    TraceTimestampArrival,
    WorkloadResolver,
    ZeroDelay,
    delay_model_from_config,
    fill_arguments,
)


def think_ms(turn: Any, llm: Optional[Dict[str, Any]] = None) -> float:
    """Backwards-compatible helper: modeled/recorded think time (ms) for one Turn or dict."""
    t = turn if isinstance(turn, Turn) else Turn.from_dict(turn)
    return delay_model_from_config(llm).turn_delay_ms(t)


def replay(
    traces: Sequence[Any],
    config: Dict[str, Any],
    concurrency: int = 1,
    arrival_interval_s: float = 0.0,
    time_scale: float = 1.0,
    eager_init: bool = True,
    protocol: str = "auto",
    invoker: Optional[Invoker] = None,
    arrival_model: Optional[ArrivalModel] = None,
    delay_model: Optional[DelayModel] = None,
    seed: int = 42,
    profiles_path: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """High-level convenience wrapper around `ReplayEngine`."""
    dm = (
        delay_model
        if delay_model is not None
        else delay_model_from_config(config.get("llm"), time_scale=time_scale)
    )
    am = arrival_model if arrival_model is not None else FixedIntervalArrival(arrival_interval_s)
    inv = invoker if invoker is not None else MCPInvoker(protocol=protocol)
    resolver = WorkloadResolver(
        config["endpoints"],
        profiles_path=profiles_path or config.get("upstream_profiles"),
        seed=seed,
    )
    engine = ReplayEngine(
        resolver=resolver,
        delay_model=dm,
        arrival_model=am,
        invoker=inv,
        concurrency=concurrency,
        eager_init=eager_init,
    )
    return engine.run(traces)


__all__ = [
    "ADAPTERS",
    "DEFAULT_LLM",
    "DEFAULT_LOCAL_EXCLUDE_SERVERS",
    "GAP_BUCKETS_S",
    "ArrivalModel",
    "Call",
    "ConstantDelay",
    "DelayModel",
    "DryRunInvoker",
    "FixedIntervalArrival",
    "HTTPInvoker",
    "Invoker",
    "MCPInvoker",
    "PoissonArrival",
    "RecordedDelay",
    "Recorder",
    "ReplayEngine",
    "Session",
    "TokenLLMDelay",
    "TraceTimestampArrival",
    "Turn",
    "WorkloadResolver",
    "ZeroDelay",
    "delay_model_from_config",
    "detect_format",
    "fill_arguments",
    "filter_sessions",
    "from_livemcpbench_records",
    "from_mcp_universe_records",
    "from_mcpmark_records",
    "from_openai_chat_records",
    "load_jsonl",
    "load_trace",
    "normalize_sessions",
    "register_adapter",
    "replay",
    "save_jsonl",
    "summarize",
    "think_ms",
    "timeline",
]
