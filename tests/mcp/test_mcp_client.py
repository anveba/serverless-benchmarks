# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Tests for `sebs.mcp.client` across legacy, modern (2026-07-28), auto, and plain modes."""

import contextlib
import http.server
import io
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import unittest

from sebs.mcp.client import (
    PROTOCOL_VERSION,
    PROTOCOL_VERSION_MODERN,
    Connection,
    MCPClient,
    _parse_body,
    _server_times,
    _tool_measurement,
    main as client_main,
    run_mcp,
    run_plain,
    summarize,
)
from tests.mcp.fake_mcp_server import FakeMCPServer
from tests.mcp.sdk_fixture import HAS_MCP, serve_aws_fixture


class ClientProtocolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fn = FakeMCPServer("000.microbenchmarks/010.sleep")
        cls.args = {"sleep": 0}

    @classmethod
    def tearDownClass(cls):
        cls.fn.stop()

    def test_legacy_session_runs_handshake_headers_and_session_id(self):
        fresh = FakeMCPServer(
            "000.microbenchmarks/010.sleep",
            session_id="sess-42",
            extra_headers={
                "x-amzn-RequestId": "amzn-req-1",
                "X-Sebs-Invocation-Id": "az-inv-1",
            },
        )
        self.addCleanup(fresh.stop)
        recs = run_mcp(
            fresh.url,
            self.args,
            calls=2,
            fresh_connection=False,
            tool="sleep",
            protocol="legacy",
            warmup=1,
            send_trace=True,
        )
        self.assertEqual(
            [r["phase"] for r in recs],
            ["initialize", "notifications/initialized", "tools/list", "tools/call", "tools/call"],
        )
        self.assertTrue(recs[0]["is_cold"])
        self.assertFalse(recs[-1]["is_cold"])
        self.assertEqual(recs[0]["amzn_request_id"], "amzn-req-1")
        self.assertEqual(recs[0]["azure_invocation_id"], "az-inv-1")
        self.assertIn("trace_id", recs[0])
        # Verify headers sent: initialize has Accept; post-init requests carry protocol+session id.
        self.assertEqual(
            fresh.received_headers[0]["accept"], "application/json, text/event-stream"
        )
        self.assertNotIn("mcp-session-id", fresh.received_headers[0])
        self.assertIn("x-cloud-trace-context", fresh.received_headers[0])
        for hdrs in fresh.received_headers[1:]:
            self.assertEqual(hdrs["mcp-protocol-version"], PROTOCOL_VERSION)
            self.assertEqual(hdrs["mcp-session-id"], "sess-42")
            self.assertNotIn("mcp-method", hdrs)

    def test_modern_session_skips_handshake_and_sends_routing_headers(self):
        fresh = FakeMCPServer("000.microbenchmarks/010.sleep", session_id="ignored-in-modern")
        self.addCleanup(fresh.stop)
        recs = run_mcp(
            fresh.url,
            self.args,
            calls=1,
            fresh_connection=False,
            tool="sleep",
            protocol="modern",
        )
        self.assertEqual([r["phase"] for r in recs], ["tools/list", "tools/call"])
        # Verify modern routing headers and that Mcp-Session-Id is NOT echoed in 2026-07-28.
        self.assertEqual(fresh.received_headers[0]["mcp-protocol-version"], PROTOCOL_VERSION_MODERN)
        self.assertEqual(fresh.received_headers[0]["mcp-method"], "tools/list")
        self.assertEqual(fresh.received_headers[1]["mcp-method"], "tools/call")
        self.assertEqual(fresh.received_headers[1]["mcp-name"], "sleep")
        self.assertNotIn("mcp-session-id", fresh.received_headers[1])

        # Also test list_tools=False when tool name is supplied.
        recs_skip = run_mcp(
            fresh.url,
            self.args,
            calls=1,
            fresh_connection=True,
            tool="sleep",
            protocol="modern",
            list_tools=False,
        )
        self.assertEqual([r["phase"] for r in recs_skip], ["tools/call"])
        self.assertGreater(recs_skip[0]["connect_us"], 0)

    def test_auto_discovers_modern_and_falls_back_on_legacy_server(self):
        recs = run_mcp(
            self.fn.url,
            self.args,
            calls=1,
            fresh_connection=False,
            tool="sleep",
            protocol="auto",
        )
        self.assertEqual(
            [r["phase"] for r in recs],
            ["server/discover", "tools/list", "tools/call"],
        )

        legacy_only = FakeMCPServer("000.microbenchmarks/010.sleep", support_modern=False)
        self.addCleanup(legacy_only.stop)
        recs_fb = run_mcp(
            legacy_only.url,
            self.args,
            calls=1,
            fresh_connection=False,
            tool="sleep",
            protocol="auto",
        )
        self.assertEqual(
            [r["phase"] for r in recs_fb],
            [
                "server/discover",
                "initialize",
                "notifications/initialized",
                "tools/list",
                "tools/call",
            ],
        )
        self.assertEqual(recs_fb[0]["error"], -32601)

    def test_plain_invocation_and_summarize_and_cli(self):
        plain = run_plain(self.fn.url, self.args, calls=2, fresh_connection=False, warmup=1)
        self.assertEqual(len(plain), 2)
        self.assertEqual(plain[0]["phase"], "plain")
        summary = summarize(plain)
        self.assertEqual(summary["plain"]["count"], 2)
        self.assertIn("client_us_median", summary["plain"])
        self.assertIn("exec_us_median", summary["plain"])

        tmp = tempfile.mkdtemp(prefix="sebs-mcp-cli-")
        self.addCleanup(shutil.rmtree, tmp)
        out_path = os.path.join(tmp, "out.jsonl")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            client_main(
                [
                    "--url",
                    self.fn.url,
                    "--protocol",
                    "modern",
                    "--tool",
                    "sleep",
                    "--skip-list-tools",
                    "--arguments",
                    '{"sleep": 0}',
                    "--calls",
                    "1",
                    "--meta",
                    '{"run": "t1"}',
                    "--trace-header",
                    "--output",
                    out_path,
                ]
            )
        cli_summary = json.loads(buf.getvalue())
        self.assertEqual(cli_summary["tools/call"]["count"], 1)
        with open(out_path) as f:
            rows = [json.loads(line) for line in f if line.strip()]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["run"], "t1")
        self.assertIn("trace_id", rows[0])

        # Verify --trace-header did NOT leak into subsequent connections.
        with Connection(self.fn.url) as conn:
            self.assertFalse(conn.send_trace)

        # Invalid CLI arguments must fail cleanly.
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                client_main(["--url", self.fn.url, "--arguments", "[]"])
            with self.assertRaises(SystemExit):
                client_main(["--url", self.fn.url, "--calls", "-1"])


class _Echo(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        body = b'{"ok": 1}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class _KeepAliveEcho(_Echo):
    protocol_version = "HTTP/1.1"


def _serve(handler_cls):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, f"http://127.0.0.1:{server.server_address[1]}/"


def _read_http_request(sock: socket.socket) -> bytes:
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            return buf
        buf += chunk
    head, rest = buf.split(b"\r\n\r\n", 1)
    content_len = 0
    for line in head.decode("latin-1").split("\r\n")[1:]:
        if line.lower().startswith("content-length:"):
            content_len = int(line.split(":", 1)[1].strip())
    while len(rest) < content_len:
        chunk = sock.recv(4096)
        if not chunk:
            break
        rest += chunk
    return head + b"\r\n\r\n" + rest


class ConnectionTests(unittest.TestCase):
    def _connection(self, handler_cls):
        server, thread, url = _serve(handler_cls)
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        conn = Connection(url, timeout=5.0)
        self.addCleanup(conn.close)
        return conn

    def test_url_validation(self):
        with self.assertRaises(ValueError):
            Connection("localhost:9000/mcp")
        with self.assertRaises(ValueError):
            Connection("ftp://example.com/mcp")

    def test_connect_time_counted_when_server_closes_each_connection(self):
        # BaseHTTPRequestHandler speaks HTTP/1.0 by default, like bottle's server on local.
        conn = self._connection(_Echo)
        for _ in range(3):
            status, _, _, timing = conn.post(b"{}", {})
            self.assertEqual(status, 200)
            self.assertGreater(timing["connect_us"], 0)

    def test_keep_alive_connection_is_reused(self):
        conn = self._connection(_KeepAliveEcho)
        first = conn.post(b"{}", {})[3]
        second = conn.post(b"{}", {})[3]
        self.assertGreater(first["connect_us"], 0)
        self.assertEqual(second["connect_us"], 0)

    def test_reconnects_after_idle_close(self):
        # HTTP/1.1 server that closes an idle keep-alive connection, like a platform front end.
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(2)
        self.addCleanup(listener.close)
        first_closed = threading.Event()

        def serve():
            for idx in range(2):
                client, _ = listener.accept()
                try:
                    _read_http_request(client)
                    client.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                finally:
                    client.close()
                    if idx == 0:
                        first_closed.set()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)

        with Connection(f"http://127.0.0.1:{listener.getsockname()[1]}/", timeout=5.0) as conn:
            self.assertEqual(conn.post(b"{}", {})[0], 200)
            self.assertTrue(first_closed.wait(timeout=5.0))
            status, _, _, timing = conn.post(b"{}", {})
            self.assertEqual(status, 200)
            self.assertTrue(timing["reconnected"])
            self.assertGreater(timing["connect_us"], 0)

    def test_sse_parsing_edge_cases_and_id_matching(self):
        # Multiline data, CRLF, BOM, comments, priming event, non-message event, and notifications.
        stream = (
            b"\xef\xbb\xbf"
            b": keepalive comment\r\n\r\n"
            b"data:\r\n\r\n"
            b"event: ping\r\ndata: {\"ignored\": true}\r\n\r\n"
            b"event: message\r\ndata: {\"jsonrpc\": \"2.0\",\r\n"
            b"data:  \"id\": 1, \"result\": {\"ok\": 1}}\r\n\r\n"
            b"data: {\"jsonrpc\": \"2.0\", \"method\": \"notifications/progress\","
            b" \"params\": {}}\r\n\r\n"
        )
        ct = {"Content-Type": "TEXT/EVENT-STREAM; charset=utf-8"}
        parsed = _parse_body(200, ct, stream, expected_id=1)
        self.assertEqual(parsed, {"jsonrpc": "2.0", "id": 1, "result": {"ok": 1}})
        # Without expected_id, returns last non-empty message event.
        parsed_last = _parse_body(200, ct, stream)
        self.assertEqual(parsed_last["method"], "notifications/progress")
        # 204 returns None.
        self.assertIsNone(_parse_body(204, {}, b""))
        # Non-dict JSON returns None rather than crashing callers.
        self.assertIsNone(_parse_body(200, {"Content-Type": "application/json"}, b"[1, 2]"))
        # Mismatched id on single JSON response is rejected.
        self.assertIsNone(
            _parse_body(
                200,
                {"Content-Type": "application/json"},
                b'{"jsonrpc":"2.0","id":99,"result":{}}',
                expected_id=1,
            )
        )

    def test_server_times_and_tool_measurement_and_null_meta(self):
        times = _server_times(
            {
                "is_cold": True,
                "container_id": "abc",
                "begin": "100.1",
                "end": "100.35",
                "init_import_us": 1000,
                "init_us": 1200,
                "reinit_us": 350,
            }
        )
        self.assertEqual(times["exec_us"], 250000)
        self.assertEqual(times["reinit_us"], 350)
        meas = _tool_measurement(
            {"measurement": {"upstream_wait_us": 1200, "cached": True, "tag": "x"}}
        )
        self.assertEqual(meas, {"m_upstream_wait_us": 1200, "m_cached": True})

    def test_error_and_edge_responses(self):
        scenarios = []

        class _EdgeHandler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                req = json.loads(raw) if raw else {}
                status, body = scenarios.pop(0)(req)
                self.send_response(status)
                if body:
                    self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)

        server, thread, url = _serve(_EdgeHandler)
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        # 1. discover returns HTTP 200 with unsupportedVersions + _meta.sebs -> keeps timing & error
        scenarios.append(
            lambda r: (
                200,
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": r["id"],
                        "result": {
                            "supportedVersions": ["2025-06-18"],
                            "_meta": {"sebs": {"is_cold": True, "container_id": "c1"}},
                        },
                    }
                ).encode(),
            )
        )
        # 2. initialize with "_meta": null + notifications/initialized returning HTTP 204
        scenarios.append(
            lambda r: (
                200,
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": r["id"],
                        "result": {"protocolVersion": PROTOCOL_VERSION, "_meta": None},
                    }
                ).encode(),
            )
        )
        scenarios.append(lambda r: (204, b""))
        # 3. tools/call returning isError=True without content key
        scenarios.append(
            lambda r: (
                200,
                json.dumps({"jsonrpc": "2.0", "id": r["id"], "result": {"isError": True}}).encode(),
            )
        )
        # 4. HTTP 502 with plain text body -> includes snippet in RuntimeError
        scenarios.append(lambda r: (502, b"Bad Gateway upstream"))
        # 5. tools/list returning empty list -> run_mcp raises RuntimeError
        scenarios.append(
            lambda r: (
                200,
                json.dumps({"jsonrpc": "2.0", "id": r["id"], "result": {"tools": []}}).encode(),
            )
        )
        # 6. Plain Lambda-wrapped body string
        scenarios.append(
            lambda r: (
                200,
                json.dumps(
                    {
                        "body": json.dumps(
                            {
                                "is_cold": False,
                                "container_id": "l1",
                                "begin": "10.0",
                                "end": "10.05",
                                "result": {"measurement": {"parse_us": 500}},
                            }
                        )
                    }
                ).encode(),
            )
        )

        with MCPClient(url, protocol="auto", timeout=5.0) as client:
            res, rec = client.discover()
            self.assertIsNone(res)
            self.assertEqual(rec["error"], "unsupported_version")
            self.assertTrue(rec["is_cold"])
            self.assertFalse(client.modern)
            _, init_recs = client.initialize()
            self.assertEqual(len(init_recs), 2)
            with self.assertRaisesRegex(RuntimeError, "Tool demo failed"):
                client.call_tool("demo", {})
            with self.assertRaisesRegex(RuntimeError, "HTTP 502.*Bad Gateway"):
                client.list_tools()

        with self.assertRaisesRegex(RuntimeError, "no tools"):
            run_mcp(url, {}, calls=1, fresh_connection=False, tool=None, protocol="modern")

        plain = run_plain(url, {"a": 1}, calls=1, fresh_connection=False)
        self.assertEqual(plain[0]["exec_us"], 50000)
        self.assertEqual(plain[0]["m_parse_us"], 500)

    def test_response_without_result_is_an_error(self):
        server, thread, url = _serve(_KeepAliveEcho)  # answers 200 with a non-JSON-RPC body
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with MCPClient(url, protocol="modern", timeout=5.0) as client:
            with self.assertRaisesRegex(RuntimeError, "without a JSON-RPC result"):
                client.list_tools()


@unittest.skipUnless(HAS_MCP, "requires the mcp package in the test interpreter")
class RealSDKTests(unittest.TestCase):
    """The client against the real MCP SDK behind the AWS handler and bridge."""

    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.mkdtemp(prefix="sebs-mcp-client-")
        cls.addClassCleanup(shutil.rmtree, cls.directory, True)
        cls.proc, cls.url = serve_aws_fixture(cls.directory)

        def _stop_proc():
            cls.proc.terminate()
            try:
                cls.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                cls.proc.kill()
                cls.proc.wait(timeout=5)

        cls.addClassCleanup(_stop_proc)

    def test_protocols(self):
        expected = {
            "legacy": ["initialize", "notifications/initialized", "tools/list"],
            "modern": ["tools/list"],
            "auto": ["server/discover", "tools/list"],
        }
        for protocol, setup in expected.items():
            with self.subTest(protocol=protocol):
                records = run_mcp(
                    self.url,
                    {"value": 3},
                    calls=2,
                    fresh_connection=False,
                    tool="echo",
                    protocol=protocol,
                )
                self.assertEqual([r["phase"] for r in records], setup + ["tools/call"] * 2)
                calls = [r for r in records if r["phase"] == "tools/call"]
                self.assertTrue(all("exec_us" in r and "cpu_us" in r for r in calls))
                self.assertEqual(calls[-1]["connect_us"], 0)  # keep-alive reused

    def test_plain(self):
        records = run_plain(self.url, {"value": 4}, calls=1, fresh_connection=False)
        self.assertEqual(records[0]["phase"], "plain")
        self.assertIn("exec_us", records[0])

    def test_tool_result(self):
        with MCPClient(self.url, protocol="modern") as client:
            result, _ = client.call_tool("echo", {"value": 5})
            self.assertEqual(result["structuredContent"], {"value": 5})


if __name__ == "__main__":
    unittest.main()
