# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Mock upstream service for MCP tool benchmarks.

Most MCP tools wrap a remote API or fetch a web page.
Benchmarking against live services gives rate limits, regional blocking and
latency we don't control, so the tools call this server instead. Each request
either sets delay and size explicitly or draws them from a fitted profile:

    GET /api?latency_ms=200&size=8192&seed=1        JSON list of records, ~size bytes
    GET /page?latency_ms=100&size=100000&seed=1     HTML article with boilerplate, ~size bytes
    GET /api?profile=api_wrapper&sample_seed=42&sample_index=0
    GET /health

Bodies are assembled in O(size) from cached per-seed byte templates (so continuous
sampled sizes never stall on JSON/HTML generation CPU), and generation time is
subtracted from the simulated delay so delivered upstream latency stays accurate.
Responses are uncompressed HTTP so `upstream_bytes` equals parsed payload bytes.

    python -m sebs.mcp.mock_upstream --port 8080
    export SEBS_MOCK_UPSTREAM=http://<host>:8080
"""

import argparse
import functools
import json
import os
import random
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Optional
from urllib.parse import parse_qs, urlsplit

from sebs.mcp.distributions import DEFAULT_PROFILES_PATH, load_profiles, sample_pair

MAX_SIZE = 16 * 1024 * 1024
API_POOL_SIZE = 256
PAGE_POOL_SIZE = 128
WORDS = (
    "agent tool server latency request cloud function cold warm protocol session result "
    "network region memory billing invocation container runtime payload stream gateway "
    "model context data query record update index cache storage compute timeout retry"
).split()


def _sentence(rng: random.Random, words: int) -> str:
    """Generate a synthetic sentence of `words` random tokens."""
    text = " ".join(rng.choice(WORDS) for _ in range(words))
    return text[0].upper() + text[1:] + "."


@functools.lru_cache(maxsize=64)
def _api_template_pool(seed: int) -> tuple:
    """Pre-serialized item suffixes (everything after `{"id": <n>`) for O(size) assembly."""
    rng = random.Random(seed)
    suffixes = []
    for i in range(API_POOL_SIZE):
        # Guarantee at least the first item is in_stock so tiny (~500 B) payloads always match.
        in_stock = True if i == 0 else (rng.random() > 0.3)
        item = {
            "name": " ".join(rng.choice(WORDS) for _ in range(2)).title(),
            "price": round(rng.uniform(1, 1000), 2),
            "rating": round(rng.uniform(1, 5), 1),
            "in_stock": in_stock,
            "tags": rng.sample(WORDS, 3),
            "updated": f"2026-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}T12:00:00Z",
            "description": _sentence(rng, rng.randint(8, 30)),
        }
        # Strip leading '{' so we can prepend `b'{"id": ' + id_bytes + b', '` directly.
        suffix = b", " + json.dumps(item).encode()[1:]
        suffixes.append(suffix)
    return tuple(suffixes)


def api_body(size: int, seed: int) -> bytes:
    """A JSON page of records with unique IDs, padded to about `size` bytes."""
    suffixes = _api_template_pool(seed)
    pool_len = len(suffixes)
    chunks = []
    length = 40
    item_id = 0
    while length < size:
        suffix = suffixes[item_id % pool_len]
        item_id += 1
        chunk = b'{"id": ' + str(item_id).encode() + suffix
        chunks.append(chunk)
        length += len(chunk) + 2
    header = f'{{"total": {item_id}, "page": 1, "items": ['.encode()
    return header + b", ".join(chunks) + b"]}"


@functools.lru_cache(maxsize=64)
def _page_template_pool(seed: int) -> tuple:
    """Pre-built HTML head, tail, and content blocks for O(size) page assembly."""
    rng = random.Random(seed)
    nav = "".join(f"<a href='/section/{w}'>{w.title()}</a>" for w in WORDS[:12])
    head = (
        "<!doctype html><html><head><meta charset='utf-8'><title>Benchmark article</title>"
        "<style>body{font-family:sans-serif}.nav{display:flex}</style>"
        "<script>window.dataLayer=window.dataLayer||[];"
        "function gtag(){dataLayer.push(arguments)}</script>"
        f"</head><body><header><nav class='nav'>{nav}"
        "</nav></header><main><article><h1>Benchmark article</h1>"
    ).encode()
    related = "".join(f"<li><a href='/related/{i}'>{_sentence(rng, 5)}</a></li>" for i in range(5))
    tail = (
        f"</article></main><aside><h3>Related</h3><ul>{related}"
        "</ul></aside><footer><p>Footer text and links.</p></footer>"
        "<script>console.log('analytics')</script></body></html>"
    ).encode()

    blocks = []
    section = 0
    for i in range(PAGE_POOL_SIZE):
        # Include a table early so even small pages exercise table-to-markdown conversion.
        kind = 0.22 if i == 2 else rng.random()
        if kind < 0.1:
            section += 1
            block = f"<h2>Section {section}: {_sentence(rng, 4)}</h2>"
        elif kind < 0.2:
            block = "<ul>" + "".join(f"<li>{_sentence(rng, 8)}</li>" for _ in range(4)) + "</ul>"
        elif kind < 0.25:
            rows = "".join(
                f"<tr><td>{rng.choice(WORDS)}</td><td>{rng.randint(1, 999)}</td></tr>"
                for _ in range(5)
            )
            block = f"<table><tr><th>Name</th><th>Value</th></tr>{rows}</table>"
        elif kind < 0.3:
            block = f"<pre><code>{' '.join(rng.choice(WORDS) for _ in range(12))}</code></pre>"
        else:
            words = [rng.choice(WORDS) for _ in range(rng.randint(30, 90))]
            link = rng.randrange(len(words))
            words[link] = f"<a href='https://example.com/{words[link]}'>{words[link]}</a>"
            block = "<p>" + " ".join(words) + ".</p>"
        blocks.append(block.encode())
    return head, tail, tuple(blocks)


def page_body(size: int, seed: int) -> bytes:
    """An HTML article wrapped in realistic page boilerplate, padded to about `size` bytes."""
    head, tail, blocks = _page_template_pool(seed)
    pool_len = len(blocks)
    parts = [head]
    length = len(head) + len(tail)
    idx = 0
    while length < size:
        block = blocks[idx % pool_len]
        parts.append(block)
        length += len(block)
        idx += 1
    parts.append(tail)
    return b"".join(parts)


class Handler(BaseHTTPRequestHandler):
    """HTTP request handler serving `/api`, `/page`, and `/health`."""

    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    profiles: Dict[str, dict] = {}

    def do_GET(self):
        """Serve a deterministic JSON/HTML mock response after the configured delay."""
        t0 = time.perf_counter()
        url = urlsplit(self.path)
        query = {k: v[-1] for k, v in parse_qs(url.query).items()}

        if url.path == "/health":
            return self._send(200, b'{"status": "ok"}', "application/json")
        if url.path not in ("/api", "/page"):
            return self._send(404, b'{"error": "not found"}', "application/json")

        profile_name = query.get("profile")
        try:
            if profile_name:
                if profile_name not in self.profiles:
                    err = f'{{"error": "unknown profile: {profile_name}"}}'.encode()
                    return self._send(400, err, "application/json")
                sample_seed = int(query.get("sample_seed", 42))
                sample_index = int(query.get("sample_index", 0))
                sampled = sample_pair(self.profiles[profile_name], sample_seed, sample_index)
                latency_ms = (
                    float(query["latency_ms"]) if "latency_ms" in query else sampled["latency_ms"]
                )
                raw_size = int(query["size"]) if "size" in query else sampled["size_bytes"]
                size = min(raw_size, MAX_SIZE)
                seed = int(query["seed"]) if "seed" in query else sampled["payload_seed"]
            else:
                latency_ms = float(query.get("latency_ms", 0))
                size = min(int(query.get("size", 1024)), MAX_SIZE)
                seed = int(query.get("seed", 0))
        except ValueError:
            return self._send(400, b'{"error": "invalid parameters"}', "application/json")

        if url.path == "/api":
            body, content_type = api_body(size, seed), "application/json"
        else:
            body, content_type = page_body(size, seed), "text/html; charset=utf-8"

        # Subtract body assembly time so total server wait matches `latency_ms`.
        remaining = latency_ms / 1000.0 - (time.perf_counter() - t0)
        if remaining > 0:
            time.sleep(remaining)

        headers = {
            "X-Upstream-Latency-Ms": str(latency_ms),
            "X-Upstream-Bytes": str(len(body)),
        }
        if profile_name:
            headers["X-Upstream-Profile"] = profile_name
        self._send(200, body, content_type, headers)

    def _send(
        self,
        status: int,
        body: bytes,
        content_type: str,
        headers: Optional[dict] = None,
    ):
        """Send an HTTP response with content length and optional headers."""
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        """Suppress per-request stderr access logs."""
        pass


def serve(host: str, port: int, profiles: Optional[Dict[str, dict]] = None) -> ThreadingHTTPServer:
    """Create a configured threaded HTTP server for the mock upstream."""
    if profiles is None and os.path.exists(DEFAULT_PROFILES_PATH):
        profiles = load_profiles(DEFAULT_PROFILES_PATH)

    class ConfiguredHandler(Handler):
        """Handler subclass bound to the loaded upstream profiles."""

        pass

    ConfiguredHandler.profiles = profiles or {}
    server = ThreadingHTTPServer((host, port), ConfiguredHandler)
    server.daemon_threads = True
    return server


def main(argv=None):
    """CLI entrypoint for `python -m sebs.mcp.mock_upstream`."""
    parser = argparse.ArgumentParser(
        description="Mock upstream API and web pages for MCP tool benchmarks."
    )
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--profiles",
        default=None,
        help="Optional path to upstream-distributions.json (defaults to bundled profiles)",
    )
    args = parser.parse_args(argv)
    profiles = load_profiles(args.profiles) if args.profiles else None
    server = serve(args.host, args.port, profiles=profiles)
    print(f"mock upstream on http://{args.host}:{server.server_address[1]}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
