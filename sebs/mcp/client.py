# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Measure MCP tool calls against a serverless function, phase by phase.

Acts as an MCP client over Streamable HTTP and records, for every request,
the client-side timings (TCP/TLS connect, time to first byte, total) next to
the server-side measurements the SeBS MCP wrapper returns in `_meta.sebs`.
The same function can be invoked in `plain` mode (the benchmark input posted
as-is, as SeBS does) to isolate the cost of the MCP protocol.

    python -m sebs.mcp.client --url http://host:9000/mcp \
        --arguments '{"upstream": "http://host:8080", "latency_ms": 100}'
    python -m sebs.mcp.client --url http://host:9000/mcp --protocol modern \
        --arguments '{"upstream": "http://host:8080", "latency_ms": 100}'
    python -m sebs.mcp.client --url http://host:9000/ --mode plain \
        --arguments '{"upstream": "http://host:8080", "latency_ms": 100}'

Protocol modes (--protocol):
- auto (default): Matches the official MCP 2.x SDK client's version negotiation.
  Probes `server/discover` at revision 2026-07-28; if supported, subsequent requests
  run statelessly without a handshake, otherwise falls back to the 2025-06-18
  `initialize` handshake.
- modern: Pins MCP revision 2026-07-28 (stateless HTTP). Skips session setup
  entirely and sends protocol version and client metadata on every request
  (`params._meta` plus `Mcp-Method` / `Mcp-Name` headers).
- legacy: Pins pre-2026-07-28 MCP (revision 2025-06-18), where each session must
  begin with a two-request handshake (`initialize`, then `notifications/initialized`)
  before listing or calling tools.
"""

import argparse
import http.client
import json
import os
import secrets
import socket
import statistics
import sys
import time
from datetime import datetime
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

PROTOCOL_VERSION = "2025-06-18"  # handshake revision requested by `initialize`
PROTOCOL_VERSION_MODERN = "2026-07-28"
PROTOCOLS = ("legacy", "modern", "auto")
CLIENT_INFO = {"name": "sebs-mcp-client", "version": "0.1.0"}


def _us(seconds: float) -> int:
    """Convert elapsed seconds to integer microseconds."""
    return int(seconds * 1e6)


class Connection:
    """One keep-alive HTTP connection that times connect, first byte and total per request."""

    # Send a fresh X-Cloud-Trace-Context with every request (--trace-header or env var).
    # Cloud Run logs it as the request's trace so every request (including handshake and 202
    # responses) can be matched with its platform request log entry.
    send_trace = os.environ.get("SEBS_MCP_TRACE_HEADER") == "1"

    def __init__(self, url: str, timeout: float = 900):
        """Prepare an HTTP/HTTPS connection to `url` with `timeout` seconds."""
        parts = urlsplit(url)
        self.path = parts.path or "/"
        if parts.query:
            self.path += "?" + parts.query
        cls = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
        self._conn = cls(parts.netloc, timeout=timeout)
        self._connected = False

    def post(self, body: bytes, headers: dict):
        """POST `body` with `headers` and return `(status, resp_headers, data, timing)`."""
        timing: Dict[str, Any] = {"connect_us": 0, "ts": round(time.time(), 6)}
        begin = time.perf_counter()
        if not self._connected:
            self._conn.connect()
            # Like curl: avoid Nagle + delayed-ACK stalls on small requests.
            assert self._conn.sock is not None
            self._conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._connected = True
            timing["connect_us"] = _us(time.perf_counter() - begin)
        if self.send_trace:
            trace_id = secrets.token_hex(16)
            trace_hdr = f"{trace_id}/{secrets.randbits(63) or 1};o=0"
            headers = dict(headers, **{"X-Cloud-Trace-Context": trace_hdr})
            timing["trace_id"] = trace_id
        sent = time.perf_counter()
        self._conn.request("POST", self.path, body=body, headers=headers)
        response = self._conn.getresponse()
        first_byte = time.perf_counter()
        data = response.read()
        end = time.perf_counter()
        if (response.getheader("Connection") or "").lower() == "close":
            self.close()
        timing["ttfb_us"] = _us(first_byte - sent)
        timing["client_us"] = _us(end - begin)
        # Lambda Function URLs name the invocation in a header, also for bodiless 202 responses,
        # so every request can be matched with its billed duration in the platform logs.
        amzn_id = response.getheader("x-amzn-RequestId")
        if amzn_id:
            timing["amzn_request_id"] = amzn_id
        azure_id = response.getheader("X-Sebs-Invocation-Id")
        if azure_id:
            timing["azure_invocation_id"] = azure_id
        return response.status, dict(response.getheaders()), data, timing

    def close(self):
        """Close the underlying socket connection."""
        self._conn.close()
        self._connected = False


def _parse_body(status: int, headers: dict, data: bytes) -> Optional[dict]:
    """Decode a JSON or SSE Streamable HTTP response body."""
    if status == 202 or not data:
        return None
    content_type = {k.lower(): v for k, v in headers.items()}.get("content-type", "")
    if content_type.startswith("text/event-stream"):
        # A server may stream the response; the JSON-RPC response is the last data event.
        events = [
            line[5:].strip() for line in data.decode().splitlines() if line.startswith("data:")
        ]
        return json.loads(events[-1]) if events else None
    return json.loads(data)


def _server_times(meta: dict) -> dict:
    """Execution time and cold-start flag as reported by the function."""
    if not meta:
        return {}
    times = {"is_cold": meta.get("is_cold"), "container_id": meta.get("container_id")}
    for key in (
        "request_id",
        "is_cold_worker",
        "cpu_us",
        "child_cpu_us",
        "import_us",
        "init_import_us",
        "init_us",
        "sdk_versions",
        "runtime_info",
    ):
        if key in meta:
            times[key] = meta[key]
    if "begin" in meta and "end" in meta:
        begin = datetime.fromtimestamp(float(meta["begin"]))
        end = datetime.fromtimestamp(float(meta["end"]))
        times["exec_us"] = _us((end - begin).total_seconds())
    return times


def _tool_measurement(output) -> dict:
    """The benchmark's own measurements (upstream wait, processing, ...), prefixed with m_."""
    measurement = output.get("measurement") if isinstance(output, dict) else None
    if not isinstance(measurement, dict):
        return {}
    return {f"m_{k}": v for k, v in measurement.items() if isinstance(v, (int, float, bool))}


class MCPClient:
    """Stateless-friendly MCP client; follows Mcp-Session-Id if the server assigns one."""

    def __init__(self, url: str, fresh_connection: bool = False, protocol: str = "auto"):
        """Initialize the MCP client for `url` using `protocol` (`auto`, `modern`, or `legacy`)."""
        if protocol not in PROTOCOLS:
            raise ValueError(f"protocol must be one of {PROTOCOLS}, got {protocol!r}")
        self.url = url
        self.fresh_connection = fresh_connection
        self.protocol = protocol
        self.conn = Connection(url)
        self.session_id: Optional[str] = None
        self.protocol_version: Optional[str] = None
        # 2026-07-28: no handshake, so the version is fixed up front (auto settles it in connect()).
        self.modern = protocol == "modern"
        if self.modern:
            self.protocol_version = PROTOCOL_VERSION_MODERN
        self._next_id = 0

    def _exchange(self, method: str, params: Optional[dict] = None, notification: bool = False):
        """Send one JSON-RPC message and return `(status, response_or_none, record)`."""
        if self.modern:
            # Each 2026-07-28 request is self-contained: it names the version and the client itself.
            params = dict(params or {})
            params["_meta"] = {
                **params.get("_meta", {}),
                "io.modelcontextprotocol/protocolVersion": self.protocol_version,
                "io.modelcontextprotocol/clientInfo": CLIENT_INFO,
                "io.modelcontextprotocol/clientCapabilities": {},
            }
        message: Dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            message["params"] = params
        if not notification:
            self._next_id += 1
            message["id"] = self._next_id
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.protocol_version:
            headers["MCP-Protocol-Version"] = self.protocol_version
        if self.modern:
            # Mirrored into headers so gateways can route without parsing the body.
            headers["Mcp-Method"] = method
            if method == "tools/call" and params is not None:
                headers["Mcp-Name"] = params["name"]
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id

        if self.fresh_connection:
            self.conn.close()
        body = json.dumps(message).encode()
        status, resp_headers, data, timing = self.conn.post(body, headers)
        session = {k.lower(): v for k, v in resp_headers.items()}.get("mcp-session-id")
        if session:
            self.session_id = session
        try:
            response = _parse_body(status, resp_headers, data)
        except ValueError:
            response = None
        record = {"phase": method, "request_bytes": len(body), "response_bytes": len(data)}
        record.update(timing)
        return status, response, record

    def _send(self, method: str, params: Optional[dict] = None, notification: bool = False):
        """Send one JSON-RPC message and raise on HTTP or JSON-RPC errors."""
        status, response, record = self._exchange(method, params, notification)
        if response is not None and "error" in response:
            raise RuntimeError(f"{method}: {response['error']}")
        if status not in (200, 202):
            raise RuntimeError(f"{method}: HTTP {status}")
        return (response or {}).get("result"), record

    def close(self):
        """Close the client HTTP connection."""
        self.conn.close()

    def initialize(self):
        """Run the legacy `initialize` + `notifications/initialized` MCP handshake."""
        result, record = self._send(
            "initialize",
            {"protocolVersion": PROTOCOL_VERSION, "capabilities": {}, "clientInfo": CLIENT_INFO},
        )
        self.protocol_version = result["protocolVersion"]
        record.update(_server_times(result.get("_meta", {}).get("sebs", {})))
        _, notify_record = self._send("notifications/initialized", notification=True)
        return result, [record, notify_record]

    def discover(self):
        """Probe `server/discover` at 2026-07-28; return `(result_or_none, record)`."""
        self.modern, self.protocol_version = True, PROTOCOL_VERSION_MODERN
        status, response, record = self._exchange("server/discover")
        result = (response or {}).get("result")
        supported = result.get("supportedVersions", []) if result else []
        if status == 200 and result and PROTOCOL_VERSION_MODERN in supported:
            record.update(_server_times(result.get("_meta", {}).get("sebs", {})))
            return result, record
        self.modern, self.protocol_version = False, None
        record["error"] = (response or {}).get("error", {}).get("code", status)
        return None, record

    def connect(self):
        """Start a session as the chosen protocol does; returns the records of its requests."""
        if self.protocol == "legacy":
            return self.initialize()[1]
        if self.protocol == "modern":
            return []
        result, record = self.discover()
        if result is not None:
            return [record]
        return [record] + self.initialize()[1]  # the server only speaks the handshake revisions

    def list_tools(self):
        """Invoke `tools/list` and return `(tools, record)`."""
        result, record = self._send("tools/list")
        record.update(_server_times(result.get("_meta", {}).get("sebs", {})))
        return result["tools"], record

    def call_tool(self, name: str, arguments: dict):
        """Invoke `tools/call` for `name` with `arguments` and return `(result, record)`."""
        result, record = self._send("tools/call", {"name": name, "arguments": arguments})
        if result.get("isError"):
            raise RuntimeError(f"Tool {name} failed: {result['content']}")
        record.update(_server_times(result.get("_meta", {}).get("sebs", {})))
        record.update(_tool_measurement(result.get("structuredContent")))
        return result, record


def _sampled_args(base_args: dict, sampler, profile: Optional[str], index: int):
    """Return `(call_args, sample_meta)` for call `index` using `sampler` if `profile` is set."""
    if not profile:
        return base_args, {}
    drawn = sampler.sample(profile, index=index)
    call_args = dict(base_args)
    call_args["latency_ms"] = drawn["latency_ms"]
    call_args["size"] = drawn["size_bytes"]
    call_args["seed"] = drawn["payload_seed"]
    meta = {
        "upstream_profile": profile,
        "sampled_latency_ms": drawn["latency_ms"],
        "sampled_size_bytes": drawn["size_bytes"],
        "sampled_seed": drawn["payload_seed"],
        "sample_index": drawn["sample_index"],
    }
    return call_args, meta


def run_mcp(
    url: str,
    arguments: dict,
    calls: int,
    fresh_connection: bool,
    tool: Optional[str],
    interval: float = 0.0,
    protocol: str = "auto",
    profile: Optional[str] = None,
    profiles_path: Optional[str] = None,
    seed: int = 42,
    start_index: int = 0,
    warmup: int = 0,
    list_tools: bool = True,
):
    """Run an MCP session of `calls` invocations and return per-request timing records."""
    sampler = None
    if profile:
        from sebs.mcp.distributions import DistributionSampler

        sampler = DistributionSampler(profiles_path=profiles_path, seed=seed)
    client = MCPClient(url, fresh_connection, protocol)
    try:
        records = client.connect()
        name = tool
        if list_tools or not name:
            tools, record = client.list_tools()
            records.append(record)
            name = name or tools[0]["name"]
        for w in range(warmup):
            w_args, _ = (
                _sampled_args(arguments, sampler, profile, start_index - warmup + w)
                if profile
                else (arguments, {})
            )
            client.call_tool(name, w_args)
        for i in range(calls):
            if i and interval:
                time.sleep(interval)
            call_args, sample_meta = _sampled_args(arguments, sampler, profile, start_index + i)
            _, record = client.call_tool(name, call_args)
            record["call"] = i
            if sample_meta:
                record.update(sample_meta)
            records.append(record)
    finally:
        client.close()
    return records


def run_plain(
    url: str,
    arguments: dict,
    calls: int,
    fresh_connection: bool,
    interval: float = 0.0,
    profile: Optional[str] = None,
    profiles_path: Optional[str] = None,
    seed: int = 42,
    start_index: int = 0,
    warmup: int = 0,
):
    """Invoke the function the way SeBS's HTTP trigger does, for a protocol-free baseline."""
    sampler = None
    if profile:
        from sebs.mcp.distributions import DistributionSampler

        sampler = DistributionSampler(profiles_path=profiles_path, seed=seed)
    conn = Connection(url)
    records = []
    try:
        for w in range(warmup):
            w_args, _ = (
                _sampled_args(arguments, sampler, profile, start_index - warmup + w)
                if profile
                else (arguments, {})
            )
            if fresh_connection:
                conn.close()
            w_body = json.dumps(w_args).encode()
            status, _, data, _ = conn.post(w_body, {"Content-Type": "application/json"})
            if status != 200:
                raise RuntimeError(f"HTTP {status}: {data[:500]!r}")
        for i in range(calls):
            if i and interval:
                time.sleep(interval)
            if fresh_connection:
                conn.close()
            call_args, sample_meta = _sampled_args(arguments, sampler, profile, start_index + i)
            body = json.dumps(call_args).encode()
            status, _, data, timing = conn.post(body, {"Content-Type": "application/json"})
            if status != 200:
                raise RuntimeError(f"HTTP {status}: {data[:500]!r}")
            output = json.loads(data)
            if "body" in output:
                body_out = output["body"]
                output = body_out if isinstance(body_out, dict) else json.loads(body_out)
            record = {
                "phase": "plain",
                "call": i,
                "request_bytes": len(body),
                "response_bytes": len(data),
            }
            record.update(timing)
            record.update(_server_times(output))
            record.update(_tool_measurement(output.get("result")))
            if sample_meta:
                record.update(sample_meta)
            records.append(record)
    finally:
        conn.close()
    return records


def summarize(records: list) -> dict:
    """Summarize per-phase counts, median/max timings, and cold-start counts."""
    phases: dict = {}
    for r in records:
        phases.setdefault(r["phase"], []).append(r)
    summary = {}
    for phase, rs in phases.items():
        entry = {"count": len(rs)}
        for key in ("client_us", "ttfb_us", "connect_us", "exec_us"):
            values = [r[key] for r in rs if key in r]
            if values:
                entry[f"{key}_median"] = int(statistics.median(values))
                entry[f"{key}_max"] = max(values)
        cold = [r for r in rs if r.get("is_cold")]
        if cold:
            entry["cold"] = len(cold)
        summary[phase] = entry
    return summary


def main(argv=None):
    """CLI entrypoint for `python -m sebs.mcp.client`."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--url", required=True, help="Function URL (the /mcp route on local)")
    parser.add_argument("--mode", choices=["mcp", "plain"], default="mcp")
    parser.add_argument(
        "--protocol",
        choices=PROTOCOLS,
        default="auto",
        help="MCP revision: auto (discover 2026-07-28, else handshake), modern (2026-07-28), "
        "or legacy (2025-06-18 handshake)",
    )
    parser.add_argument("--arguments", default="{}", help="Tool arguments / benchmark input (JSON)")
    parser.add_argument("--tool", help="Tool name; defaults to the first tool listed")
    parser.add_argument("--calls", type=int, default=10, help="Tool calls per session")
    parser.add_argument(
        "--fresh-connection",
        action="store_true",
        help="Open a new TCP/TLS connection for every request",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=0.0,
        help="Seconds to wait between tool calls (default: back to back)",
    )
    parser.add_argument(
        "--meta",
        default="{}",
        help="JSON object merged into every output record (experiment labels)",
    )
    parser.add_argument("--output", help="Write per-request records as JSON lines")
    parser.add_argument(
        "--trace-header",
        action="store_true",
        help="Send a fresh X-Cloud-Trace-Context per request and record trace_id (GCP)",
    )
    parser.add_argument(
        "--profile",
        help="Upstream distribution profile (api_wrapper, search_fetch, data_analysis)",
    )
    parser.add_argument(
        "--profiles",
        help="Path to upstream-distributions.json (defaults to bundled profiles)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic RNG seed for --profile sampling",
    )
    parser.add_argument(
        "--start-index",
        type=int,
        default=0,
        help="Starting sample index for --profile sampling",
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=0,
        help="Unrecorded warm-up calls before the measured --calls",
    )
    parser.add_argument(
        "--skip-list-tools",
        action="store_true",
        help="Skip tools/list when --tool is provided (e.g. cached schema / 2026-07-28)",
    )
    args = parser.parse_args(argv)

    arguments = json.loads(args.arguments)
    if args.trace_header:
        Connection.send_trace = True
    if args.mode == "mcp":
        records = run_mcp(
            args.url,
            arguments,
            args.calls,
            args.fresh_connection,
            args.tool,
            args.interval,
            args.protocol,
            profile=args.profile,
            profiles_path=args.profiles,
            seed=args.seed,
            start_index=args.start_index,
            warmup=args.warmup,
            list_tools=not args.skip_list_tools,
        )
    else:
        records = run_plain(
            args.url,
            arguments,
            args.calls,
            args.fresh_connection,
            args.interval,
            profile=args.profile,
            profiles_path=args.profiles,
            seed=args.seed,
            start_index=args.start_index,
            warmup=args.warmup,
        )
    labels = json.loads(args.meta)
    for r in records:
        r.update(labels)

    if args.output:
        with open(args.output, "w") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")
    json.dump(summarize(records), sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
