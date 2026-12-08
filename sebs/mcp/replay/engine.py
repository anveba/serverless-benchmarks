"""Replay orchestrator, thread-safe Recorder, dry-run timeline, and summary metrics."""

from concurrent.futures import ThreadPoolExecutor
import statistics
import threading
import time
from typing import Any, Dict, List, Optional, Sequence

from sebs.mcp.replay.invokers import Invoker, MCPInvoker
from sebs.mcp.replay.ir import Call, Session, normalize_sessions
from sebs.mcp.replay.models import (
    ArrivalModel,
    DelayModel,
    FixedIntervalArrival,
    WorkloadResolver,
    delay_model_from_config,
)

GAP_BUCKETS_S = [(0, 1), (1, 10), (10, 60), (60, 300), (300, 900), (900, float("inf"))]


class Recorder:
    """Thread-safe record sink; also tracks when each endpoint last finished a call."""

    def __init__(self, start: float):
        """Initialize recorder with monotonic start timestamp."""
        self.start = start
        self.records: List[Dict[str, Any]] = []
        self.last_end: Dict[str, float] = {}
        self.lock = threading.Lock()

    def now_ms(self) -> float:
        """Return elapsed milliseconds since replay start."""
        return (time.monotonic() - self.start) * 1000.0

    def add(self, record: Dict[str, Any]) -> None:
        """Append one event record safely from any worker thread."""
        with self.lock:
            self.records.append(record)

    def idle_gap_ms(self, endpoint_key: str, begin_ms: float) -> Optional[float]:
        """Return idle gap (ms) since `endpoint_key` last completed a call."""
        with self.lock:
            last = self.last_end.get(endpoint_key)
        return None if last is None else max(0.0, begin_ms - last)

    def finished(self, endpoint_key: str, end_ms: float) -> None:
        """Record completion timestamp (ms) for `endpoint_key`."""
        with self.lock:
            self.last_end[endpoint_key] = max(end_ms, self.last_end.get(endpoint_key, 0.0))


class _SessionRunner:
    """Execute one canonical Session using a pluggable Invoker and WorkloadResolver."""

    def __init__(
        self,
        session: Session,
        resolver: WorkloadResolver,
        invoker: Invoker,
        recorder: Recorder,
    ):
        """Initialize runner state for one session."""
        self.session = session
        self.resolver = resolver
        self.invoker = invoker
        self.recorder = recorder
        self.idle: Dict[str, List[Any]] = {}
        self.lock = threading.Lock()
        self.init_ms = 0.0

    def acquire(self, name: str, endpoint_cfg: Dict[str, Any]) -> Any:
        """Pop an idle connection handle for `name`, or open a fresh one."""
        with self.lock:
            if self.idle.get(name):
                return self.idle[name].pop()
        begin = self.recorder.now_ms()
        handle, init_records = self.invoker.open_connection(endpoint_cfg)
        self.init_ms += self.recorder.now_ms() - begin
        for r in init_records:
            self.recorder.add(
                dict(
                    r,
                    type="init",
                    session=self.session.session_id,
                    endpoint=name,
                    invoker=self.invoker.name,
                )
            )
        return handle

    def release(self, name: str, handle: Any) -> None:
        """Return a healthy connection handle to the session's idle pool."""
        with self.lock:
            self.idle.setdefault(name, []).append(handle)

    def close(self) -> None:
        """Close all open connection handles held by this session."""
        for handles in self.idle.values():
            for h in handles:
                self.invoker.close_connection(h)
        self.idle.clear()

    def _run_call(self, turn_index: int, call_index: int, call: Call, think_ms: float) -> float:
        """Resolve and execute one tool call, returning elapsed duration in ms."""
        name, endpoint, arguments, sample_meta = self.resolver.resolve(
            self.session.session_id, turn_index, call_index, call
        )
        record: Dict[str, Any] = {
            "type": "call",
            "session": self.session.session_id,
            "turn": turn_index,
            "index": call_index,
            "class": call.workload_class,
            "server": call.server,
            "tool": call.tool,
            "endpoint": name,
            "invoker": self.invoker.name,
            "think_ms": round(think_ms, 1),
            **sample_meta,
        }
        if name is None or endpoint is None:
            record["skipped"] = True
            self.recorder.add(record)
            return 0.0

        handle = self.acquire(name, endpoint)
        begin = self.recorder.now_ms()
        record["t_start_ms"] = round(begin, 1)
        gap = self.recorder.idle_gap_ms(endpoint["url"], begin)
        record["idle_gap_ms"] = None if gap is None else round(gap, 1)
        failed = False
        try:
            measured = self.invoker.invoke(handle, endpoint, arguments)
            record.update(measured)
        except Exception as e:
            record["error"] = f"{type(e).__name__}: {e}"
            failed = True
            self.invoker.close_connection(handle)
        end = self.recorder.now_ms()
        self.recorder.finished(endpoint["url"], end)
        if not failed:
            self.release(name, handle)
        self.recorder.add(record)
        return end - begin

    def run(self, delay_model: DelayModel, eager_init: bool) -> None:
        """Execute all turns in this session sequentially with per-turn think delays."""
        begin = self.recorder.now_ms()
        if eager_init:
            used_set = {
                name
                for t in self.session.turns
                for c in t.calls
                for name in (self.resolver.endpoint_name_for(c),)
                if name is not None
            }
            for name in sorted(used_set):
                ep = self.resolver.endpoints[name]
                self.release(name, self.acquire(name, ep))

        think_total = 0.0
        tools_total = 0.0
        with ThreadPoolExecutor(max_workers=8) as pool:
            for turn_index, turn in enumerate(self.session.turns):
                think = delay_model.turn_delay_ms(turn)
                if think > 0:
                    time.sleep(think / 1000.0)
                think_total += think
                if turn.calls:
                    turn_begin = self.recorder.now_ms()
                    futures = [
                        pool.submit(self._run_call, turn_index, i, c, think)
                        for i, c in enumerate(turn.calls)
                    ]
                    for f in futures:
                        f.result()
                    tools_total += self.recorder.now_ms() - turn_begin

        self.close()
        self.recorder.add(
            {
                "type": "session",
                "session": self.session.session_id,
                "source": self.session.source,
                "invoker": self.invoker.name,
                "wall_ms": round(self.recorder.now_ms() - begin, 1),
                "think_ms": round(think_total, 1),
                "tools_ms": round(tools_total, 1),
                "init_ms": round(self.init_ms, 1),
                "turns": len(self.session.turns),
            }
        )


class ReplayEngine:
    """Decoupled replay engine wiring DelayModel, ArrivalModel, WorkloadResolver, and Invoker."""

    def __init__(
        self,
        resolver: WorkloadResolver,
        delay_model: Optional[DelayModel] = None,
        arrival_model: Optional[ArrivalModel] = None,
        invoker: Optional[Invoker] = None,
        concurrency: int = 1,
        eager_init: bool = True,
    ):
        """Initialize the replay engine with resolver, models, invoker, and concurrency."""
        self.resolver = resolver
        self.delay_model = delay_model if delay_model is not None else delay_model_from_config()
        self.arrival_model = (
            arrival_model if arrival_model is not None else FixedIntervalArrival(0.0)
        )
        self.invoker = invoker if invoker is not None else MCPInvoker()
        self.concurrency = max(1, int(concurrency))
        self.eager_init = eager_init

    def run(self, sessions: Sequence[Any]) -> List[Dict[str, Any]]:
        """Execute `sessions` according to the configured arrival and delay models."""
        norm = normalize_sessions(sessions)
        offsets_s = self.arrival_model.session_offsets_s(norm)
        recorder = Recorder(time.monotonic())

        def run_one(item):
            """Sleep until scheduled arrival offset, then execute one session."""
            offset_s, session = item
            wait = offset_s - (time.monotonic() - recorder.start)
            if wait > 0:
                time.sleep(wait)
            _SessionRunner(session, self.resolver, self.invoker, recorder).run(
                self.delay_model, self.eager_init
            )

        with ThreadPoolExecutor(max_workers=self.concurrency) as pool:
            list(pool.map(run_one, zip(offsets_s, norm)))
        return recorder.records

    def dry_run(self, sessions: Sequence[Any]) -> Dict[str, Any]:
        """Compute modeled LLM times, idle gaps, and arrival span without network I/O."""
        return timeline(sessions, delay_model=self.delay_model, arrival_model=self.arrival_model)


def _percentile(values: List[float], q: float) -> Optional[float]:
    """Return the `q`-th quantile of `values`, or None if empty."""
    if not values:
        return None
    sv = sorted(values)
    return sv[min(len(sv) - 1, int(q * len(sv)))]


def timeline(
    sessions: Sequence[Any],
    llm: Optional[Dict[str, Any]] = None,
    delay_model: Optional[DelayModel] = None,
    arrival_model: Optional[ArrivalModel] = None,
) -> Dict[str, Any]:
    """Modeled inter-turn think time and same-class idle gaps without calling any endpoints."""
    norm = normalize_sessions(sessions)
    dm = delay_model if delay_model is not None else delay_model_from_config(llm)
    thinks: List[float] = []
    durations: List[float] = []
    gaps: Dict[str, List[float]] = {}

    for session in norm:
        clock = 0.0
        last_call: Dict[str, float] = {}
        total = 0.0
        for turn in session.turns:
            think = dm.turn_delay_ms(turn)
            thinks.append(think)
            clock += think
            total += think
            for call in turn.calls:
                if call.workload_class in last_call:
                    gap = clock - last_call[call.workload_class]
                    gaps.setdefault(call.workload_class, []).append(gap)
                last_call[call.workload_class] = clock
        durations.append(total)

    def stats(values: List[float]) -> Dict[str, Any]:
        """Compute count, p50, p90, and max in seconds."""
        if not values:
            return {"n": 0}
        return {
            "n": len(values),
            "p50_s": round((_percentile(values, 0.5) or 0.0) / 1000.0, 1),
            "p90_s": round((_percentile(values, 0.9) or 0.0) / 1000.0, 1),
            "max_s": round(max(values) / 1000.0, 1),
        }

    all_gaps = [g for v in gaps.values() for g in v]
    per_class = {c: stats(v) for c, v in sorted(gaps.items())}
    out: Dict[str, Any] = {
        "llm_ms_per_turn": stats(thinks),
        "llm_s_per_session": stats(durations),
        "same_class_gap": dict({"all": stats(all_gaps)}, **per_class),
        "gaps_over_60s": sum(1 for g in all_gaps if g > 60_000),
    }
    if arrival_model is not None and norm:
        offsets = arrival_model.session_offsets_s(norm)
        out["arrival_span_s"] = round(max(offsets) - min(offsets), 1)
    return out


def summarize(records: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate per-request replay records into session, class, and idle-gap summary metrics."""
    calls = [r for r in records if r["type"] == "call" and not r.get("skipped")]
    ok = [r for r in calls if "error" not in r]
    sessions = [r for r in records if r["type"] == "session"]
    summary: Dict[str, Any] = {
        "sessions": len(sessions),
        "calls": len(calls),
        "errors": len(calls) - len(ok),
        "skipped": sum(1 for r in records if r.get("skipped")),
        "cold_calls": sum(1 for r in ok if r.get("is_cold")),
        "cold_inits": sum(1 for r in records if r["type"] == "init" and r.get("is_cold")),
        "containers": len(
            {(r["endpoint"], r.get("container_id")) for r in ok if r.get("container_id")}
        ),
    }
    if sessions:
        shares = [s["tools_ms"] / s["wall_ms"] for s in sessions if s["wall_ms"]]
        if shares:
            summary["tool_share_of_session_median"] = round(statistics.median(shares), 3)
        wall_med = statistics.median(s["wall_ms"] for s in sessions) / 1000.0
        summary["session_wall_s_median"] = round(wall_med, 1)

    by_class: Dict[str, List[Dict[str, Any]]] = {}
    for r in ok:
        by_class.setdefault(r["class"], []).append(r)
    summary["by_class"] = {
        c: {
            "calls": len(rs),
            "cold": sum(1 for r in rs if r.get("is_cold")),
            "client_ms_median": round(statistics.median(r["client_us"] for r in rs) / 1000.0, 1),
            "client_ms_p95": round(
                (_percentile([r["client_us"] for r in rs], 0.95) or 0.0) / 1000.0, 1
            ),
        }
        for c, rs in sorted(by_class.items())
    }

    gaps: Dict[str, List[Dict[str, Any]]] = {
        "first call": [r for r in ok if r.get("idle_gap_ms") is None]
    }
    for low, high in GAP_BUCKETS_S:
        gaps[f"{low}-{high}s"] = [
            r for r in ok
            if r.get("idle_gap_ms") is not None and low <= r["idle_gap_ms"] / 1000.0 < high
        ]
    summary["cold_rate_by_idle_gap"] = {
        k: {"calls": len(rs), "cold": sum(1 for r in rs if r.get("is_cold"))}
        for k, rs in gaps.items()
        if rs
    }
    return summary
