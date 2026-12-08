"""Canonical Trace IR for agent/serverless trace replay.

Every trace adapter normalizes its source format into `Session -> Turn -> Call` objects,
serializable as JSON lines (one session per line, using `session` / `class` keys).
"""

from dataclasses import dataclass, field
import json
from typing import Any, Dict, Iterable, List, Optional, Sequence


@dataclass
class Call:
    """One tool or HTTP invocation issued within a turn."""

    workload_class: str
    server: str = "unknown"
    tool: str = "unknown"
    arguments_chars: int = 0
    response_chars: int = 0
    timestamp_ms: Optional[float] = None
    payload: Optional[Dict[str, Any]] = None
    upstream_spec: Optional[Dict[str, Any]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize this call to a JSON-compatible dictionary."""
        d: Dict[str, Any] = {
            "server": self.server,
            "tool": self.tool,
            "class": self.workload_class,
            "arguments_chars": self.arguments_chars,
            "response_chars": self.response_chars,
        }
        if self.timestamp_ms is not None:
            d["timestamp_ms"] = self.timestamp_ms
        if self.payload is not None:
            d["payload"] = self.payload
        if self.upstream_spec is not None:
            d["upstream_spec"] = self.upstream_spec
        return d

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Call":
        """Deserialize a Call from a canonical dictionary."""
        return cls(
            workload_class=d.get("workload_class") or d.get("class") or "unknown",
            server=d.get("server", "unknown"),
            tool=d.get("tool", "unknown"),
            arguments_chars=int(d.get("arguments_chars", 0)),
            response_chars=int(d.get("response_chars", 0)),
            timestamp_ms=d.get("timestamp_ms"),
            payload=d.get("payload"),
            upstream_spec=d.get("upstream_spec"),
        )


@dataclass
class Turn:
    """One reasoning/think step followed by zero or more concurrent calls."""

    calls: List[Call] = field(default_factory=list)
    output_chars: int = 0
    context_chars: int = 0
    think_ms: Optional[float] = None
    timestamp_ms: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        """Serialize this turn to a JSON-compatible dictionary."""
        d: Dict[str, Any] = {
            "output_chars": self.output_chars,
            "context_chars": self.context_chars,
            "calls": [c.to_dict() for c in self.calls],
        }
        if self.think_ms is not None:
            d["think_ms"] = self.think_ms
        if self.timestamp_ms is not None:
            d["timestamp_ms"] = self.timestamp_ms
        return d

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Turn":
        """Deserialize a Turn from a canonical dictionary."""
        return cls(
            calls=[c if isinstance(c, Call) else Call.from_dict(c) for c in d.get("calls", [])],
            output_chars=int(d.get("output_chars", 0)),
            context_chars=int(d.get("context_chars", 0)),
            think_ms=d.get("think_ms"),
            timestamp_ms=d.get("timestamp_ms"),
        )


@dataclass
class Session:
    """One multi-turn agent session (or grouped invocation sequence)."""

    session_id: str
    source: str = ""
    turns: List[Turn] = field(default_factory=list)
    category: Optional[str] = None
    start_offset_ms: Optional[float] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize this session to a JSON-compatible dictionary."""
        d: Dict[str, Any] = {
            "session": self.session_id,
            "source": self.source,
            "category": self.category,
            "turns": [t.to_dict() for t in self.turns],
        }
        if self.start_offset_ms is not None:
            d["start_offset_ms"] = self.start_offset_ms
        if self.metadata:
            d["metadata"] = self.metadata
        return d

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Session":
        """Deserialize a Session from a canonical dictionary."""
        return cls(
            session_id=str(d.get("session_id") or d.get("session") or ""),
            source=d.get("source", ""),
            turns=[t if isinstance(t, Turn) else Turn.from_dict(t) for t in d.get("turns", [])],
            category=d.get("category"),
            start_offset_ms=d.get("start_offset_ms"),
            metadata=dict(d.get("metadata") or {}),
        )

    def total_calls(self) -> int:
        """Return the total number of tool calls across all turns."""
        return sum(len(t.calls) for t in self.turns)


def normalize_sessions(sessions: Sequence[Any]) -> List[Session]:
    """Accept either Session instances or raw canonical dicts."""
    return [s if isinstance(s, Session) else Session.from_dict(s) for s in sessions]


def filter_sessions(
    sessions: Sequence[Any],
    exclude_servers: Iterable[str] = (),
    exclude_classes: Iterable[str] = (),
    include_classes: Optional[Iterable[str]] = None,
    mode: str = "preserve_gaps",
    drop_empty_sessions: bool = True,
) -> List[Session]:
    """Filter calls by server or workload class.

    Modes:
      - `preserve_gaps` (default): strip matching calls from turns (`calls=[]`) while
        keeping each turn's LLM think time so inter-call idle gaps on remaining remote
        tools stay faithful to the original timeline.
      - `drop_turns`: drop any turn whose calls were all filtered out.
    """
    if mode not in ("preserve_gaps", "drop_turns"):
        raise ValueError(f"filter mode must be 'preserve_gaps' or 'drop_turns', got {mode!r}")

    excl_srv = {s.lower() for s in exclude_servers}
    excl_cls = set(exclude_classes)
    incl_cls = set(include_classes) if include_classes is not None else None

    def keep(call: Call) -> bool:
        """Return True if `call` passes the server and workload-class filters."""
        if call.server.lower() in excl_srv:
            return False
        if call.workload_class in excl_cls:
            return False
        if incl_cls is not None and call.workload_class not in incl_cls:
            return False
        return True

    filtered: List[Session] = []
    for s in normalize_sessions(sessions):
        new_turns: List[Turn] = []
        for t in s.turns:
            kept_calls = [c for c in t.calls if keep(c)]
            if mode == "drop_turns" and t.calls and not kept_calls:
                continue
            new_turns.append(
                Turn(
                    calls=kept_calls,
                    output_chars=t.output_chars,
                    context_chars=t.context_chars,
                    think_ms=t.think_ms,
                    timestamp_ms=t.timestamp_ms,
                )
            )
        ns = Session(
            session_id=s.session_id,
            source=s.source,
            turns=new_turns,
            category=s.category,
            start_offset_ms=s.start_offset_ms,
            metadata=dict(s.metadata),
        )
        if drop_empty_sessions and ns.total_calls() == 0:
            continue
        filtered.append(ns)
    return filtered


def load_jsonl(path: str) -> List[Session]:
    """Load canonical sessions from a JSON-lines file."""
    with open(path) as f:
        return [Session.from_dict(json.loads(line)) for line in f if line.strip()]


def save_jsonl(sessions: Sequence[Any], path: str) -> None:
    """Write canonical sessions to a JSON-lines file."""
    with open(path, "w") as f:
        for s in normalize_sessions(sessions):
            f.write(json.dumps(s.to_dict()) + "\n")
