# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Lightweight local Streamable HTTP test server for SeBS MCP client tests.

Loads a benchmark's real `python/function.py` handler in-process and exposes both
MCP Streamable HTTP (legacy `2025-06-18` and modern `2026-07-28` revisions) and
plain JSON POST, so `sebs.mcp.client` tests run without external SDK wheels or Docker.
"""

import datetime
import http.server
import importlib.util
import json
import os
import threading
import time
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BENCHMARKS = os.path.join(ROOT, "benchmarks")

TOOL_NAMES = {
    "000.microbenchmarks/010.sleep": "sleep",
}

MODERN_VERSION = "2026-07-28"
LEGACY_VERSION = "2025-06-18"


def _load_function_module(benchmark: str):
    path = os.path.join(BENCHMARKS, benchmark, "python", "function.py")
    mod_name = f"bench_fn_{benchmark.replace('/', '_').replace('.', '_')}_{uuid.uuid4().hex[:6]}"
    spec = importlib.util.spec_from_file_location(mod_name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeMCPServer:
    """In-process HTTP server wrapping a real benchmark's `function.handler`."""

    def __init__(
        self,
        benchmark: str,
        *,
        support_modern: bool = True,
        session_id: str = "",
        extra_headers: dict = None,
    ):
        self.benchmark = benchmark
        self.tool_name = TOOL_NAMES[benchmark]
        self.support_modern = support_modern
        self.session_id = session_id
        self.extra_headers = dict(extra_headers or {})
        self.received_headers = []
        self.module = _load_function_module(benchmark)
        self.container_id = uuid.uuid4().hex[:8]
        self._cold = True
        self._lock = threading.Lock()
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def log_message(self, fmt, *args):
                pass

            def _next_meta(self):
                with parent._lock:
                    is_cold = parent._cold
                    parent._cold = False
                return {
                    "is_cold": is_cold,
                    "container_id": parent.container_id,
                    "request_id": str(uuid.uuid4()),
                }

            def _send(self, status: int, body: bytes = b"", content_type: str = "application/json"):
                self.send_response(status)
                if body:
                    self.send_header("Content-Type", content_type)
                if parent.session_id:
                    self.send_header("Mcp-Session-Id", parent.session_id)
                for k, v in parent.extra_headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def _rpc_error(self, req_id, code: int, message: str, status: int = 200):
                payload = json.dumps(
                    {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}
                ).encode()
                self._send(status, payload)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                with parent._lock:
                    parent.received_headers.append({k.lower(): v for k, v in self.headers.items()})
                msg = json.loads(raw)

                # Plain SeBS invocation
                if not (isinstance(msg, dict) and msg.get("jsonrpc") == "2.0"):
                    meta = self._next_meta()
                    begin = datetime.datetime.now()
                    cpu_b = time.process_time()
                    ret = parent.module.handler(msg)
                    end = datetime.datetime.now()
                    out = dict(
                        meta,
                        begin=begin.strftime("%s.%f"),
                        end=end.strftime("%s.%f"),
                        cpu_us=int((time.process_time() - cpu_b) * 1e6),
                        import_us=0,
                        result=ret,
                    )
                    self._send(200, json.dumps(out).encode())
                    return

                method = msg.get("method")
                req_id = msg.get("id")
                params = msg.get("params") or {}
                meta_in = params.get("_meta") if isinstance(params, dict) else None
                req_ver = (
                    meta_in.get("io.modelcontextprotocol/protocolVersion")
                    if isinstance(meta_in, dict)
                    else None
                )
                is_modern = req_ver == MODERN_VERSION

                if method == "notifications/initialized":
                    self._send(202)
                    return

                meta = self._next_meta()
                if req_ver and req_ver != MODERN_VERSION and method != "initialize":
                    self._rpc_error(req_id, -32602, f"Unsupported protocol version: {req_ver}")
                    return

                if method == "server/discover":
                    if not parent.support_modern:
                        self._rpc_error(req_id, -32601, "Method not found")
                        return
                    result = {
                        "supportedVersions": [MODERN_VERSION, LEGACY_VERSION],
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": f"sebs-{parent.tool_name}", "version": "0.1"},
                        "_meta": {"sebs": meta},
                    }
                elif method == "initialize":
                    if is_modern:
                        self._rpc_error(req_id, -32601, "initialize removed in 2026-07-28")
                        return
                    result = {
                        "protocolVersion": LEGACY_VERSION,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": f"sebs-{parent.tool_name}", "version": "0.1"},
                        "_meta": {"sebs": meta},
                    }
                elif method == "tools/list":
                    result = {
                        "tools": [{"name": parent.tool_name, "inputSchema": {"type": "object"}}],
                        "_meta": {"sebs": meta},
                    }
                    if is_modern:
                        result.update(resultType="snapshot", cacheScope="server", ttlMs=60000)
                elif method == "tools/call":
                    if params.get("name") != parent.tool_name:
                        self._rpc_error(req_id, -32602, f"Unknown tool: {params.get('name')}")
                        return
                    begin = datetime.datetime.now()
                    cpu_b = time.process_time()
                    try:
                        out = parent.module.handler(params.get("arguments") or {})
                        end = datetime.datetime.now()
                        call_meta = dict(
                            meta,
                            begin=begin.strftime("%s.%f"),
                            end=end.strftime("%s.%f"),
                            cpu_us=int((time.process_time() - cpu_b) * 1e6),
                            import_us=0,
                        )
                        result = {
                            "content": [{"type": "text", "text": json.dumps(out)}],
                            "structuredContent": out,
                            "isError": False,
                            "_meta": {"sebs": call_meta},
                        }
                    except Exception as exc:
                        result = {
                            "content": [{"type": "text", "text": f"{type(exc).__name__}: {exc}"}],
                            "isError": True,
                            "_meta": {"sebs": meta},
                        }
                else:
                    self._rpc_error(req_id, -32601, f"Unknown method: {method}")
                    return

                payload = json.dumps({"jsonrpc": "2.0", "id": req_id, "result": result}).encode()
                self._send(200, payload)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
