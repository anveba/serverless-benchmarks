# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Tests for `sebs.mcp.client` across legacy, modern (2026-07-28), auto, and plain modes."""

import unittest

from sebs.mcp.client import PROTOCOL_VERSION_MODERN, MCPClient, run_mcp, run_plain
from tests.mcp.fake_mcp_server import FakeMCPServer
from tests.mcp.test_mcp_tools import Upstream


class ClientProtocolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.upstream = Upstream()
        cls.fn = FakeMCPServer("600.mcp/610.api-proxy")
        cls.args = {"upstream": cls.upstream.url, "latency_ms": 0, "size": 2048, "seed": 1}

    @classmethod
    def tearDownClass(cls):
        cls.fn.stop()
        cls.upstream.stop()

    def test_legacy_session_runs_handshake_and_tool_call(self):
        fresh = FakeMCPServer("600.mcp/610.api-proxy")
        self.addCleanup(fresh.stop)
        recs = run_mcp(fresh.url, self.args, calls=2, fresh_connection=False,
                       tool="search_products", protocol="legacy")
        self.assertEqual(
            [r["phase"] for r in recs],
            ["initialize", "notifications/initialized", "tools/list", "tools/call", "tools/call"],
        )
        self.assertTrue(recs[0]["is_cold"])
        self.assertFalse(recs[-1]["is_cold"])

    def test_modern_session_skips_handshake(self):
        recs = run_mcp(self.fn.url, self.args, calls=1, fresh_connection=False,
                       tool="search_products", protocol="modern")
        self.assertEqual([r["phase"] for r in recs], ["tools/list", "tools/call"])
        client = MCPClient(self.fn.url, protocol="modern")
        self.addCleanup(client.close)
        _, rec = client.list_tools()
        self.assertEqual(client.protocol_version, PROTOCOL_VERSION_MODERN)
        self.assertIn("client_us", rec)

    def test_auto_discovers_modern_and_falls_back_on_legacy_server(self):
        recs = run_mcp(self.fn.url, self.args, calls=1, fresh_connection=False,
                       tool="search_products", protocol="auto")
        self.assertEqual([r["phase"] for r in recs], ["server/discover", "tools/list", "tools/call"])

        legacy_only = FakeMCPServer("600.mcp/610.api-proxy", support_modern=False)
        self.addCleanup(legacy_only.stop)
        recs_fb = run_mcp(legacy_only.url, self.args, calls=1, fresh_connection=False,
                          tool="search_products", protocol="auto")
        self.assertEqual(
            [r["phase"] for r in recs_fb],
            ["server/discover", "initialize", "notifications/initialized", "tools/list", "tools/call"],
        )

    def test_plain_invocation_and_sampled_profile_determinism(self):
        plain = run_plain(self.fn.url, self.args, calls=2, fresh_connection=False)
        self.assertEqual(len(plain), 2)
        self.assertEqual(plain[0]["phase"], "plain")

        base = {"upstream": self.upstream.url}
        s1 = run_mcp(self.fn.url, base, calls=3, fresh_connection=False, tool="search_products",
                     protocol="modern", profile="api_wrapper", seed=7, list_tools=False)
        s2 = run_mcp(self.fn.url, base, calls=3, fresh_connection=False, tool="search_products",
                     protocol="modern", profile="api_wrapper", seed=7, list_tools=False)
        self.assertEqual(
            [(r["sampled_latency_ms"], r["sampled_size_bytes"], r["sampled_seed"]) for r in s1],
            [(r["sampled_latency_ms"], r["sampled_size_bytes"], r["sampled_seed"]) for r in s2],
        )


if __name__ == "__main__":
    unittest.main()
