"""Pluggable delay, arrival, and workload-parameter models for trace replay.

Decouples *when* turns and sessions happen and *what* upstream parameters each call
receives from both trace parsing (`adapters.py`) and transport execution (`invokers.py`).
"""

from abc import ABC, abstractmethod
import hashlib
import random
from typing import Any, Dict, List, Optional, Sequence, Tuple

from sebs.mcp.distributions import DEFAULT_PROFILES_PATH, DistributionSampler, load_profiles
from sebs.mcp.replay.ir import Call, Session, Turn

DEFAULT_LLM = {
    "ttft_ms": 400,
    "prefill_tokens_per_s": 20000,
    "decode_tokens_per_s": 60,
    "chars_per_token": 4,
}


# ---------------------------------------------------------------------------
# Inter-turn delay (LLM think time) models
# ---------------------------------------------------------------------------

class DelayModel(ABC):
    """Abstract interface for inter-turn think-time delay models."""

    @abstractmethod
    def turn_delay_ms(self, turn: Turn) -> float:
        """Delay (ms) before issuing `turn.calls`."""


class ZeroDelay(DelayModel):
    """Delay model that returns zero think time between turns."""

    def turn_delay_ms(self, turn: Turn) -> float:
        """Return 0.0 ms delay."""
        return 0.0


class ConstantDelay(DelayModel):
    """Delay model returning a fixed scaled delay for every turn."""

    def __init__(self, delay_ms: float = 0.0, time_scale: float = 1.0):
        """Initialize with constant `delay_ms` and `time_scale` multiplier."""
        self.delay_ms = float(delay_ms)
        self.time_scale = float(time_scale)

    def turn_delay_ms(self, turn: Turn) -> float:
        """Return `delay_ms * time_scale` clamped at zero."""
        return max(0.0, self.delay_ms * self.time_scale)


class TokenLLMDelay(DelayModel):
    """Estimate LLM think time from prompt context and generated output lengths."""

    def __init__(
        self,
        ttft_ms: float = 400,
        prefill_tokens_per_s: float = 20000,
        decode_tokens_per_s: float = 60,
        chars_per_token: float = 4,
        time_scale: float = 1.0,
    ):
        """Configure TTFT, prefill/decode rates, char-to-token ratio, and scale."""
        self.ttft_ms = float(ttft_ms)
        self.prefill_tokens_per_s = float(prefill_tokens_per_s)
        self.decode_tokens_per_s = float(decode_tokens_per_s)
        self.chars_per_token = float(chars_per_token)
        self.time_scale = float(time_scale)

    def turn_delay_ms(self, turn: Turn) -> float:
        """Estimate turn latency in milliseconds from context and output sizes."""
        context_tokens = turn.context_chars / self.chars_per_token
        output_tokens = turn.output_chars / self.chars_per_token
        raw = (
            self.ttft_ms +
            1000.0 * context_tokens / self.prefill_tokens_per_s +
            1000.0 * output_tokens / self.decode_tokens_per_s
        )
        return max(0.0, raw * self.time_scale)


class RecordedDelay(DelayModel):
    """Use recorded `turn.think_ms` when available; fall back to another DelayModel otherwise."""

    def __init__(self, fallback: Optional[DelayModel] = None, time_scale: float = 1.0):
        """Initialize with an optional fallback delay model and time scale."""
        self.fallback = fallback if fallback is not None else TokenLLMDelay(time_scale=time_scale)
        self.time_scale = float(time_scale)

    def turn_delay_ms(self, turn: Turn) -> float:
        """Return scaled recorded think time, or delegate to `fallback`."""
        if turn.think_ms is not None:
            return max(0.0, float(turn.think_ms) * self.time_scale)
        return self.fallback.turn_delay_ms(turn)


def delay_model_from_config(
    llm_cfg: Optional[Dict[str, Any]] = None, time_scale: float = 1.0
) -> DelayModel:
    """Build a RecordedDelay with TokenLLMDelay fallback from a replay config's `llm` section."""
    merged = dict(DEFAULT_LLM, **(llm_cfg or {}))
    token_model = TokenLLMDelay(
        ttft_ms=merged["ttft_ms"],
        prefill_tokens_per_s=merged["prefill_tokens_per_s"],
        decode_tokens_per_s=merged["decode_tokens_per_s"],
        chars_per_token=merged["chars_per_token"],
        time_scale=time_scale,
    )
    return RecordedDelay(fallback=token_model, time_scale=time_scale)


# ---------------------------------------------------------------------------
# Inter-session arrival models
# ---------------------------------------------------------------------------

class ArrivalModel(ABC):
    """Abstract interface for inter-session arrival schedule models."""

    @abstractmethod
    def session_offsets_s(self, sessions: Sequence[Session]) -> List[float]:
        """Scheduled start offset (seconds from t=0) for each session."""


class FixedIntervalArrival(ArrivalModel):
    """Start sessions at constant intervals of `interval_s` seconds."""

    def __init__(self, interval_s: float = 0.0):
        """Initialize with fixed inter-arrival spacing in seconds."""
        self.interval_s = max(0.0, float(interval_s))

    def session_offsets_s(self, sessions: Sequence[Session]) -> List[float]:
        """Return evenly spaced start offsets in seconds."""
        return [i * self.interval_s for i in range(len(sessions))]


class PoissonArrival(ArrivalModel):
    """Reproducible open-loop Poisson arrivals (exponential inter-arrival times)."""

    def __init__(self, rate_per_s: float, seed: int = 42):
        """Initialize with arrival rate (sessions/sec) and RNG seed."""
        if rate_per_s <= 0:
            raise ValueError(f"rate_per_s must be > 0, got {rate_per_s}")
        self.rate_per_s = float(rate_per_s)
        self.seed = int(seed)

    def session_offsets_s(self, sessions: Sequence[Session]) -> List[float]:
        """Draw reproducible cumulative exponential arrival offsets."""
        rng = random.Random(self.seed)
        offsets: List[float] = []
        t = 0.0
        for i in range(len(sessions)):
            if i > 0:
                t += rng.expovariate(self.rate_per_s)
            offsets.append(t)
        return offsets


class TraceTimestampArrival(ArrivalModel):
    """Use `session.start_offset_ms` from timestamped traces (normalized to start at 0)."""

    def __init__(self, time_scale: float = 1.0, fallback_interval_s: float = 0.0):
        """Initialize with timestamp scale factor and fallback fixed interval."""
        self.time_scale = float(time_scale)
        self.fallback_interval_s = float(fallback_interval_s)

    def session_offsets_s(self, sessions: Sequence[Session]) -> List[float]:
        """Compute normalized start offsets from trace timestamps or fallback spacing."""
        if not sessions:
            return []
        raw_offsets = [s.start_offset_ms for s in sessions]
        if all(o is not None for o in raw_offsets):
            vals = [float(o) for o in raw_offsets if o is not None]
            t0 = min(vals)
            return [max(0.0, (v - t0) / 1000.0 * self.time_scale) for v in vals]
        return [i * self.fallback_interval_s for i in range(len(sessions))]


# ---------------------------------------------------------------------------
# Endpoint routing & deterministic distribution-backed argument resolution
# ---------------------------------------------------------------------------

def fill_arguments(template: Dict[str, Any], call: Any) -> Dict[str, Any]:
    """Substitute `{response_chars}` and `{arguments_chars}` placeholders in an argument dict."""
    if isinstance(call, Call):
        resp_chars, arg_chars = call.response_chars, call.arguments_chars
    else:
        resp_chars, arg_chars = call.get("response_chars", 0), call.get("arguments_chars", 0)
    values = {"{response_chars}": resp_chars, "{arguments_chars}": arg_chars}
    return {k: values.get(v, v) if isinstance(v, str) else v for k, v in template.items()}


def _deterministic_index(session_id: str, turn_index: int, call_index: int) -> int:
    """Hash `(session_id, turn_index, call_index)` into a stable sampling index."""
    key = f"{session_id}:{turn_index}:{call_index}".encode("utf-8")
    return int.from_bytes(hashlib.blake2b(key, digest_size=4).digest(), "big")


class WorkloadResolver:
    """Resolve a canonical `Call` to an endpoint + deterministic tool arguments.

    When an endpoint specifies `"profile"` (e.g., `"api_wrapper"`, `"search_fetch"`,
    `"data_analysis"`), draws `(latency_ms, size_bytes, payload_seed)` deterministically
    from `DistributionSampler` keyed by `(seed, session_id, turn_index, call_index)`.
    Every cloud provider therefore receives the exact same paired workload sequence even
    under concurrent execution.
    """

    def __init__(
        self,
        endpoints: Dict[str, Dict[str, Any]],
        profiles: Optional[Dict[str, dict]] = None,
        profiles_path: Optional[str] = None,
        seed: int = 42,
    ):
        """Initialize resolver with endpoint configs, optional distribution profiles, and seed."""
        self.endpoints = endpoints
        self.seed = int(seed)
        if profiles is not None:
            self.sampler: Optional[DistributionSampler] = DistributionSampler(
                profiles=profiles, seed=self.seed
            )
        elif profiles_path is not None:
            self.sampler = DistributionSampler(
                profiles=load_profiles(profiles_path), seed=self.seed
            )
        else:
            # Lazily load default profiles only if an endpoint references `"profile"`.
            self.sampler = None

    def _get_sampler(self) -> DistributionSampler:
        """Lazily load and return the distribution sampler."""
        if self.sampler is None:
            self.sampler = DistributionSampler(
                profiles=load_profiles(DEFAULT_PROFILES_PATH), seed=self.seed
            )
        return self.sampler

    def endpoint_name_for(self, call: Call) -> Optional[str]:
        """Return the configured endpoint key matching `call.workload_class`, or `'default'`."""
        if call.workload_class in self.endpoints:
            return call.workload_class
        return "default" if "default" in self.endpoints else None

    def resolve(
        self, session_id: str, turn_index: int, call_index: int, call: Call
    ) -> Tuple[Optional[str], Optional[Dict[str, Any]], Dict[str, Any], Dict[str, Any]]:
        """Returns `(endpoint_name, endpoint_cfg, arguments, sample_meta)`."""
        name = self.endpoint_name_for(call)
        if name is None:
            return None, None, {}, {}
        endpoint = self.endpoints[name]
        args = fill_arguments(endpoint.get("arguments", {}), call)
        sample_meta: Dict[str, Any] = {}

        profile_name = endpoint.get("profile")
        if profile_name:
            idx = _deterministic_index(session_id, turn_index, call_index)
            drawn = self._get_sampler().sample(profile_name, index=idx)
            args["latency_ms"] = drawn["latency_ms"]
            args["size"] = drawn["size_bytes"]
            args.setdefault("seed", drawn["payload_seed"])
            sample_meta = {
                "upstream_profile": profile_name,
                "sampled_latency_ms": drawn["latency_ms"],
                "sampled_size_bytes": drawn["size_bytes"],
            }

        if call.upstream_spec:
            if "latency_ms" in call.upstream_spec:
                args["latency_ms"] = call.upstream_spec["latency_ms"]
            if "size_bytes" in call.upstream_spec:
                args["size"] = call.upstream_spec["size_bytes"]
            if "seed" in call.upstream_spec:
                args["seed"] = call.upstream_spec["seed"]

        if call.payload:
            args.update(call.payload)

        return name, endpoint, args, sample_meta
