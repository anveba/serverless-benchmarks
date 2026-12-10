# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Measure MCP tool calls against a serverless function, phase by phase.

Acts as an MCP client over Streamable HTTP and records, for every request,
the client-side timings (TCP/TLS connect, time to first byte, total) next to
the server-side measurements the SeBS MCP wrapper returns in `_meta.sebs`.
The same function can be invoked in `plain` mode (the benchmark input posted
as-is, as SeBS does) to isolate the cost of the MCP protocol.

    python -m sebs.mcp.client --url http://host:9000/mcp \
        --arguments '{"sleep": 0.1}' --output records.jsonl
    python -m sebs.mcp.client --url http://host:9000/mcp --protocol modern \
        --arguments '{"sleep": 0.1}' --output records.jsonl
    python -m sebs.mcp.client --url http://host:9000/ --mode plain \
        --arguments '{"sleep": 0.1}' --output records.jsonl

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
import ssl
import statistics
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlsplit

PROTOCOL_VERSION = "2025-06-18"  # handshake revision requested by `initialize`
PROTOCOL_VERSION_MODERN = "2026-07-28"
PROTOCOLS = ("legacy", "modern", "auto")
CLIENT_INFO = {"name": "sebs-mcp-client", "version": "0.1.0"}


def _us(seconds: float) -> int:
    """Convert elapsed seconds to integer microseconds."""
    return int(seconds * 1e6)


def _extract_sebs_meta(result: Any) -> Dict[str, Any]:
    """Safely extract `_meta.sebs` from a JSON-RPC result object."""
    if not isinstance(result, dict):
        return {}
    meta = result.get("_meta")
    if not isinstance(meta, dict):
        return {}
    sebs_meta = meta.get("sebs")
    return sebs_meta if isinstance(sebs_meta, dict) else {}


class Connection:
    """One keep-alive HTTP connection timing connect, first byte, and total per request.

    Not thread-safe: concurrent callers must use a separate `Connection` per thread.
    """

    # A keep-alive connection the server closed while idle (load balancer or platform idle
    # timeout, e.g. with long --interval) fails on first reuse with one of these before the
    # request reaches the function: reconnect and retry once. Note that if a server closes
    # a reused socket mid-handling, retrying a non-idempotent tools/call may re-execute it.
    _STALE_CONNECTION = (
        ConnectionResetError,
        BrokenPipeError,
        ConnectionAbortedError,
        ssl.SSLEOFError,
    )

    def __init__(
        self,
        url: str,
        timeout: float = 900.0,
        send_trace: Optional[bool] = None,
    ) -> None:
        """Prepare an HTTP/HTTPS connection to `url` with `timeout` seconds."""
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            raise ValueError(f"Expected an http(s) URL with host, got {url!r}")
        self.path = parts.path or "/"
        if parts.query:
            self.path += "?" + parts.query
        if send_trace is None:
            self.send_trace = os.environ.get("SEBS_MCP_TRACE_HEADER") == "1"
        else:
            self.send_trace = bool(send_trace)
        cls = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
        self._conn = cls(parts.netloc, timeout=timeout)

    def __enter__(self) -> "Connection":
        """Enter context manager returning this connection."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Close the underlying socket on context exit."""
        self.close()

    def _open(self) -> int:
        """Open a new connection and return the TCP (+TLS) connect time in microseconds."""
        begin = time.perf_counter_ns()
        self._conn.connect()
        # Like curl: avoid Nagle + delayed-ACK stalls on small requests.
        assert self._conn.sock is not None
        self._conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return (time.perf_counter_ns() - begin) // 1000

    def post(
        self, body: bytes, headers: Dict[str, str]
    ) -> Tuple[int, Dict[str, str], bytes, Dict[str, Any]]:
        """POST `body` with `headers` and return `(status, resp_headers, data, timing)`."""
        timing: Dict[str, Any] = {"connect_us": 0, "ts": round(time.time(), 6)}
        if self.send_trace:
            trace_id = secrets.token_hex(16)
            trace_hdr = f"{trace_id}/{secrets.randbits(63) or 1};o=0"
            headers = dict(headers, **{"X-Cloud-Trace-Context": trace_hdr})
            timing["trace_id"] = trace_id
        begin = time.perf_counter_ns()
        # http.client drops the socket after HTTP/1.0 or `Connection: close` responses; it
        # would reopen it silently inside request(), so open (and time) it here instead.
        reused = self._conn.sock is not None
        try:
            if not reused:
                timing["connect_us"] = self._open()
            sent = time.perf_counter_ns()
            try:
                self._conn.request("POST", self.path, body=body, headers=headers)
                response = self._conn.getresponse()
            except self._STALE_CONNECTION:
                if not reused:
                    raise
                self.close()
                timing["reconnected"] = True
                timing["connect_us"] = self._open()
                sent = time.perf_counter_ns()
                self._conn.request("POST", self.path, body=body, headers=headers)
                response = self._conn.getresponse()
            first_byte = time.perf_counter_ns()
            data = response.read()
            end = time.perf_counter_ns()
        except Exception:
            # Never leave HTTPConnection in a half-sent/unread state after a failure.
            self.close()
            raise
        timing["ttfb_us"] = (first_byte - sent) // 1000
        timing["client_us"] = (end - begin) // 1000
        # Lambda Function URLs name the invocation in a header, also for bodiless 202 responses,
        # so every request can be matched with its billed duration in the platform logs.
        amzn_id = response.getheader("x-amzn-RequestId")
        if amzn_id:
            timing["amzn_request_id"] = amzn_id
        azure_id = response.getheader("X-Sebs-Invocation-Id")
        if azure_id:
            timing["azure_invocation_id"] = azure_id
        return response.status, dict(response.getheaders()), data, timing

    def close(self) -> None:
        """Close the underlying socket connection."""
        self._conn.close()


def _parse_body(
    status: int,
    headers: Dict[str, str],
    data: bytes,
    expected_id: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """Decode a JSON or SSE Streamable HTTP response body into a JSON-RPC object."""
    if status in (202, 204) or not data:
        return None
    raw_ct = {k.lower(): v for k, v in headers.items()}.get("content-type", "")
    media_type = raw_ct.split(";", 1)[0].strip().lower()
    if media_type == "text/event-stream":
        # WHATWG SSE line endings are CRLF, CR, or LF (not Unicode line separators).
        text = data.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")
        messages: List[Dict[str, Any]] = []
        event_type = ""
        data_lines: List[str] = []
        for line in text.split("\n") + [""]:
            if not line:
                if data_lines and event_type in ("", "message"):
                    payload = "\n".join(data_lines)
                    if payload:
                        decoded = json.loads(payload)
                        if isinstance(decoded, dict):
                            messages.append(decoded)
                event_type = ""
                data_lines = []
            elif line.startswith(":"):
                continue
            elif line.startswith("event:"):
                val = line[6:]
                event_type = val[1:] if val.startswith(" ") else val
            elif line.startswith("data:"):
                val = line[5:]
                data_lines.append(val[1:] if val.startswith(" ") else val)
        if not messages:
            return None
        if expected_id is not None:
            for msg in messages:
                if msg.get("id") == expected_id:
                    return msg
            for msg in messages:
                if "error" in msg and msg.get("id") is None:
                    return msg
            return None
        return messages[-1]
    parsed = json.loads(data)
    if not isinstance(parsed, dict):
        return None
    if expected_id is not None and "error" not in parsed and parsed.get("id") != expected_id:
        return None
    return parsed


def _server_times(meta: Dict[str, Any]) -> Dict[str, Any]:
    """Execution time and cold-start flag as reported by the function."""
    if not meta:
        return {}
    times: Dict[str, Any] = {
        "is_cold": meta.get("is_cold"),
        "container_id": meta.get("container_id"),
    }
    for key in (
        "request_id",
        "is_cold_worker",
        "cpu_us",
        "child_cpu_us",
        "import_us",
        "init_import_us",
        "init_us",
        "reinit_us",
        "sdk_versions",
        "runtime_info",
    ):
        if key in meta:
            times[key] = meta[key]
    if "begin" in meta and "end" in meta:
        times["exec_us"] = _us(float(meta["end"]) - float(meta["begin"]))
    return times


def _tool_measurement(output: Any) -> Dict[str, Any]:
    """The benchmark's own measurements (upstream wait, processing, ...), prefixed with m_."""
    measurement = output.get("measurement") if isinstance(output, dict) else None
    if not isinstance(measurement, dict):
        return {}
    return {f"m_{k}": v for k, v in measurement.items() if isinstance(v, (int, float, bool))}


class MCPClient:
    """Stateless-friendly MCP client; follows Mcp-Session-Id in legacy mode if assigned.

    Not thread-safe: wraps a single keep-alive `Connection`, so concurrent sessions must
    construct one `MCPClient` per thread.
    """

    def __init__(
        self,
        url: str,
        fresh_connection: bool = False,
        protocol: str = "auto",
        timeout: float = 900.0,
        send_trace: Optional[bool] = None,
    ) -> None:
        """Initialize the MCP client for `url` using `protocol` (`auto`, `modern`, or `legacy`)."""
        if protocol not in PROTOCOLS:
            raise ValueError(f"protocol must be one of {PROTOCOLS}, got {protocol!r}")
        self.url = url
        self.fresh_connection = fresh_connection
        self.protocol = protocol
        self.conn = Connection(url, timeout=timeout, send_trace=send_trace)
        self.session_id: Optional[str] = None
        self.protocol_version: Optional[str] = None
        # 2026-07-28: no handshake, so the version is fixed up front (auto settles it in connect()).
        self.modern = protocol == "modern"
        if self.modern:
            self.protocol_version = PROTOCOL_VERSION_MODERN
        self._next_id = 0

    def __enter__(self) -> "MCPClient":
        """Enter context manager returning this client."""
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        """Close the underlying connection on context exit."""
        self.close()

    def _exchange(
        self,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        notification: bool = False,
    ) -> Tuple[int, Optional[Dict[str, Any]], bytes, Dict[str, Any]]:
        """Send one JSON-RPC message and return `(status, response_or_none, raw_data, record)`."""
        if self.modern:
            # Each 2026-07-28 request is self-contained: it names the version and the client itself.
            params = dict(params or {})
            existing_meta = params.get("_meta")
            params["_meta"] = {
                **(existing_meta if isinstance(existing_meta, dict) else {}),
                "io.modelcontextprotocol/protocolVersion": self.protocol_version,
                "io.modelcontextprotocol/clientInfo": CLIENT_INFO,
                "io.modelcontextprotocol/clientCapabilities": {},
            }
        message: Dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            message["params"] = params
        expected_id: Optional[int] = None
        if not notification:
            self._next_id += 1
            expected_id = self._next_id
            message["id"] = expected_id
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
        elif self.session_id:
            headers["Mcp-Session-Id"] = self.session_id

        if self.fresh_connection:
            self.conn.close()
        body = json.dumps(message).encode()
        status, resp_headers, data, timing = self.conn.post(body, headers)
        if not self.modern:
            session = {k.lower(): v for k, v in resp_headers.items()}.get("mcp-session-id")
            if session:
                self.session_id = session
        try:
            response = _parse_body(status, resp_headers, data, expected_id=expected_id)
        except ValueError:
            response = None
        record: Dict[str, Any] = {
            "phase": method,
            "request_bytes": len(body),
            "response_bytes": len(data),
        }
        record.update(timing)
        return status, response, data, record

    def _send(
        self,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        notification: bool = False,
    ) -> Tuple[Any, Dict[str, Any]]:
        """Send one JSON-RPC message and raise on HTTP or JSON-RPC errors."""
        status, response, data, record = self._exchange(method, params, notification)
        if response is not None and "error" in response:
            raise RuntimeError(f"{method}: {response['error']}")
        valid_statuses = (200, 202, 204) if notification else (200,)
        if status not in valid_statuses:
            snippet = f": {data[:200]!r}" if data else ""
            raise RuntimeError(f"{method}: HTTP {status}{snippet}")
        if not notification and (response is None or "result" not in response):
            raise RuntimeError(f"{method}: HTTP {status} without a JSON-RPC result")
        return (response or {}).get("result"), record

    def close(self) -> None:
        """Close the client HTTP connection.

        Omits HTTP DELETE session teardown since SeBS targets stateless serverless endpoints.
        """
        self.conn.close()

    def initialize(self) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        """Run the legacy `initialize` + `notifications/initialized` MCP handshake."""
        result, record = self._send(
            "initialize",
            {"protocolVersion": PROTOCOL_VERSION, "capabilities": {}, "clientInfo": CLIENT_INFO},
        )
        self.protocol_version = result["protocolVersion"]
        record.update(_server_times(_extract_sebs_meta(result)))
        _, notify_record = self._send("notifications/initialized", notification=True)
        return result, [record, notify_record]

    def discover(self) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
        """Probe `server/discover` at 2026-07-28; return `(result_or_none, record)`."""
        prev_modern, prev_version = self.modern, self.protocol_version
        self.modern, self.protocol_version = True, PROTOCOL_VERSION_MODERN
        try:
            status, response, _, record = self._exchange("server/discover")
        except Exception:
            self.modern, self.protocol_version = prev_modern, prev_version
            raise
        result = response.get("result") if isinstance(response, dict) else None
        if isinstance(result, dict):
            record.update(_server_times(_extract_sebs_meta(result)))
            supported = result.get("supportedVersions", [])
            if (
                status == 200
                and isinstance(supported, list)
                and PROTOCOL_VERSION_MODERN in supported
            ):
                return result, record
        self.modern, self.protocol_version, self.session_id = False, None, None
        err = response.get("error") if isinstance(response, dict) else None
        if isinstance(err, dict) and "code" in err:
            record["error"] = err["code"]
        elif status == 200 and isinstance(result, dict):
            record["error"] = "unsupported_version"
        else:
            record["error"] = status
        return None, record

    def connect(self) -> List[Dict[str, Any]]:
        """Start a session as the chosen protocol does; returns the records of its requests."""
        if self.protocol == "legacy":
            return self.initialize()[1]
        if self.protocol == "modern":
            return []
        result, record = self.discover()
        if result is not None:
            return [record]
        return [record] + self.initialize()[1]  # the server only speaks the handshake revisions

    def list_tools(self) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
        """Invoke `tools/list` and return `(tools, record)`."""
        result, record = self._send("tools/list")
        record.update(_server_times(_extract_sebs_meta(result)))
        return result["tools"], record

    def call_tool(
        self, name: str, arguments: Dict[str, Any]
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Invoke `tools/call` for `name` with `arguments` and return `(result, record)`."""
        result, record = self._send("tools/call", {"name": name, "arguments": arguments})
        if result.get("isError"):
            raise RuntimeError(f"Tool {name} failed: {result.get('content')}")
        record.update(_server_times(_extract_sebs_meta(result)))
        record.update(_tool_measurement(result.get("structuredContent")))
        return result, record


def run_mcp(
    url: str,
    arguments: Dict[str, Any],
    calls: int,
    fresh_connection: bool,
    tool: Optional[str],
    interval: float = 0.0,
    protocol: str = "auto",
    warmup: int = 0,
    list_tools: bool = True,
    timeout: float = 900.0,
    send_trace: Optional[bool] = None,
) -> List[Dict[str, Any]]:
    """Run an MCP session of `calls` invocations and return per-request timing records."""
    with MCPClient(
        url,
        fresh_connection=fresh_connection,
        protocol=protocol,
        timeout=timeout,
        send_trace=send_trace,
    ) as client:
        records = client.connect()
        name = tool
        if list_tools or not name:
            tools, record = client.list_tools()
            records.append(record)
            if not name:
                if not tools:
                    raise RuntimeError("Server returned no tools")
                name = tools[0]["name"]
        for _ in range(warmup):
            client.call_tool(name, arguments)
        for i in range(calls):
            if i and interval:
                time.sleep(interval)
            _, record = client.call_tool(name, arguments)
            record["call"] = i
            records.append(record)
    return records


def run_plain(
    url: str,
    arguments: Dict[str, Any],
    calls: int,
    fresh_connection: bool,
    interval: float = 0.0,
    warmup: int = 0,
    timeout: float = 900.0,
    send_trace: Optional[bool] = None,
) -> List[Dict[str, Any]]:
    """Invoke the function the way SeBS's HTTP trigger does, for a protocol-free baseline."""
    body = json.dumps(arguments).encode()
    headers = {"Content-Type": "application/json"}
    records: List[Dict[str, Any]] = []
    with Connection(url, timeout=timeout, send_trace=send_trace) as conn:
        for _ in range(warmup):
            if fresh_connection:
                conn.close()
            status, _, data, _ = conn.post(body, headers)
            if status != 200:
                raise RuntimeError(f"HTTP {status}: {data[:500]!r}")
        for i in range(calls):
            if i and interval:
                time.sleep(interval)
            if fresh_connection:
                conn.close()
            status, _, data, timing = conn.post(body, headers)
            if status != 200:
                raise RuntimeError(f"HTTP {status}: {data[:500]!r}")
            output = json.loads(data)
            if isinstance(output, dict) and "body" in output:
                body_out = output["body"]
                output = body_out if isinstance(body_out, dict) else json.loads(body_out)
            record: Dict[str, Any] = {
                "phase": "plain",
                "call": i,
                "request_bytes": len(body),
                "response_bytes": len(data),
            }
            record.update(timing)
            if isinstance(output, dict):
                record.update(_server_times(output))
                record.update(_tool_measurement(output.get("result")))
            records.append(record)
    return records


def summarize(records: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, int]]:
    """Summarize per-phase counts, median/max timings, and cold-start counts."""
    phases: Dict[str, List[Dict[str, Any]]] = {}
    for r in records:
        phases.setdefault(r["phase"], []).append(r)
    summary: Dict[str, Dict[str, int]] = {}
    for phase, rs in phases.items():
        entry: Dict[str, int] = {"count": len(rs)}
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


def main(argv: Optional[Sequence[str]] = None) -> None:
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
        "--timeout",
        type=float,
        default=900.0,
        help="Per-request HTTP socket timeout in seconds (default: 900)",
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

    if args.calls < 0 or args.warmup < 0 or args.interval < 0 or args.timeout <= 0:
        parser.error("--calls, --warmup, --interval must be >= 0 and --timeout must be > 0")
    arguments = json.loads(args.arguments)
    if not isinstance(arguments, dict):
        parser.error("--arguments must decode to a JSON object")
    labels = json.loads(args.meta)
    if not isinstance(labels, dict):
        parser.error("--meta must decode to a JSON object")

    send_trace: Optional[bool] = True if args.trace_header else None
    if args.mode == "mcp":
        records = run_mcp(
            args.url,
            arguments,
            args.calls,
            args.fresh_connection,
            args.tool,
            args.interval,
            args.protocol,
            warmup=args.warmup,
            list_tools=not args.skip_list_tools,
            timeout=args.timeout,
            send_trace=send_trace,
        )
    else:
        records = run_plain(
            args.url,
            arguments,
            args.calls,
            args.fresh_connection,
            args.interval,
            warmup=args.warmup,
            timeout=args.timeout,
            send_trace=send_trace,
        )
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
