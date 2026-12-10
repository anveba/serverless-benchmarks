# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Deterministic parametric upstream workload sampler (stdlib only).

Draws reproducible `(latency_ms, size_bytes, payload_seed)` tuples from versioned
distribution profiles (default: `sebs/mcp/upstream-distributions.json`), supporting:

  - `lognormal`: independent clamped log-normal marginals for latency and size
  - `bivariate_lognormal`: correlated clamped log-normal pair via Cholesky factor
  - `fixed`: constant `(latency_ms, size_bytes)` for controlled ablations

Sampling is keyed deterministically by `(seed, index)` via a hash so concurrent
threads and cross-cloud runs (AWS, GCP, Azure) receive identical paired sequences.
"""

import hashlib
import json
import math
import os
import random
import threading
from typing import Dict, List, Optional

DEFAULT_PROFILES_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "upstream-distributions.json"
)


def load_profiles(path: Optional[str] = None) -> Dict[str, dict]:
    """Load the `profiles` mapping from a distribution config JSON file."""
    target = path or DEFAULT_PROFILES_PATH
    with open(target) as f:
        data = json.load(f)
    return data["profiles"] if "profiles" in data else data


def _clamp(value: float, lo: Optional[float], hi: Optional[float]) -> float:
    """Clamp `value` to optional `[lo, hi]` bounds."""
    if lo is not None and value < lo:
        value = lo
    if hi is not None and value > hi:
        value = hi
    return value


def _rng_for(seed: int, index: int, salt: str = "") -> random.Random:
    """Create a deterministic RNG keyed by `(seed, index, salt)`."""
    digest = hashlib.blake2b(f"{seed}:{index}:{salt}".encode("utf-8"), digest_size=8).digest()
    return random.Random(int.from_bytes(digest, "big"))


def sample_pair(profile: dict, seed: int, index: int = 0) -> dict:
    """Draw one deterministic `(latency_ms, size_bytes, payload_seed)` sample from `profile`."""
    kind = profile.get("kind", "lognormal")
    rng = _rng_for(seed, index, kind)
    payload_seed = rng.randint(1, 1_000_000)

    if kind == "fixed":
        latency_ms = float(profile["latency_ms"])
        size_bytes = int(profile["size_bytes"])
        return {
            "latency_ms": round(max(0.0, latency_ms), 1),
            "size_bytes": max(1, size_bytes),
            "payload_seed": payload_seed,
        }

    lat_spec = profile["latency_ms"]
    sz_spec = profile["size_bytes"]
    z_size = rng.gauss(0.0, 1.0)
    z_indep = rng.gauss(0.0, 1.0)

    if kind == "bivariate_lognormal":
        rho = max(-0.999, min(0.999, float(profile.get("log_corr", 0.0))))
        z_lat = rho * z_size + math.sqrt(1.0 - rho * rho) * z_indep
    elif kind == "lognormal":
        z_lat = z_indep
    else:
        raise ValueError(f"Unsupported distribution kind: {kind!r}")

    raw_size = math.exp(float(sz_spec["mu"]) + float(sz_spec["sigma"]) * z_size)
    raw_lat = math.exp(float(lat_spec["mu"]) + float(lat_spec["sigma"]) * z_lat)

    size_bytes = int(round(_clamp(raw_size, sz_spec.get("min"), sz_spec.get("max"))))
    latency_ms = _clamp(raw_lat, lat_spec.get("min"), lat_spec.get("max"))
    return {
        "latency_ms": round(max(0.0, latency_ms), 1),
        "size_bytes": max(1, size_bytes),
        "payload_seed": payload_seed,
    }


class DistributionSampler:
    """Thread-safe deterministic sampler backed by a profiles dict or JSON config file."""

    def __init__(
        self,
        profiles: Optional[Dict[str, dict]] = None,
        seed: int = 42,
        profiles_path: Optional[str] = None,
    ):
        """Initialize the sampler with a profiles dict or JSON path and RNG seed."""
        self.profiles = profiles if profiles is not None else load_profiles(profiles_path)
        self.seed = int(seed)
        self._counters: Dict[str, int] = {}
        self._lock = threading.Lock()

    def profile_names(self) -> List[str]:
        """Return sorted available profile names."""
        return sorted(self.profiles.keys())

    def sample(self, profile_name: str, index: Optional[int] = None) -> dict:
        """Draw one deterministic sample for `profile_name` at `index` (or next index)."""
        if profile_name not in self.profiles:
            raise KeyError(
                f"Unknown upstream profile {profile_name!r}; available: {self.profile_names()}"
            )
        if index is None:
            with self._lock:
                index = self._counters.get(profile_name, 0)
                self._counters[profile_name] = index + 1
        out = sample_pair(self.profiles[profile_name], self.seed, index)
        out["profile"] = profile_name
        out["sample_index"] = index
        return out

    def sequence(self, profile_name: str, count: int, start_index: int = 0) -> List[dict]:
        """Generate `count` paired samples for indices `[start_index, start_index + count)`."""
        return [self.sample(profile_name, start_index + i) for i in range(count)]
