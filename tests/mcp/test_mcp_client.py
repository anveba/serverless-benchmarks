# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Tests for `sebs.mcp.client` across legacy, modern (2026-07-28), auto, and plain modes."""

import unittest

from sebs.mcp.client import PROTOCOL_VERSION_MODERN, MCPClient, run_mcp, run_plain
from tests.mcp.fake_mcp_server import FakeMCPServer


class ClientProtocolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fn = FakeMCPServer("000.microbenchmarks/010.sleep")
        cls.args = {"sleep": 0}

    @classmethod
    def tearDownClass(cls):
        cls.fn.stop()

    def test_legacy_session_runs_handshake_and_tool_call(self):
        fresh = FakeMCPServer("000.microbenchmarks/010.sleep")
        self.addCleanup(fresh.stop)
        recs = run_mcp(
            fresh.url,
            self.args,
            calls=2,
            fresh_connection=False,
            tool="sleep",
            protocol="legacy",
        )
        self.assertEqual(
            [r["phase"] for r in recs],
            ["initialize", "notifications/initialized", "tools/list", "tools/call", "tools/call"],
        )
        self.assertTrue(recs[0]["is_cold"])
        self.assertFalse(recs[-1]["is_cold"])

    def test_modern_session_skips_handshake(self):
        recs = run_mcp(
            self.fn.url,
            self.args,
            calls=1,
            fresh_connection=False,
            tool="sleep",
            protocol="modern",
        )
        self.assertEqual([r["phase"] for r in recs], ["tools/list", "tools/call"])
        client = MCPClient(self.fn.url, protocol="modern")
        self.addCleanup(client.close)
        _, rec = client.list_tools()
        self.assertEqual(client.protocol_version, PROTOCOL_VERSION_MODERN)
        self.assertIn("client_us", rec)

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

    def test_plain_invocation(self):
        plain = run_plain(self.fn.url, self.args, calls=2, fresh_connection=False)
        self.assertEqual(len(plain), 2)
        self.assertEqual(plain[0]["phase"], "plain")


if __name__ == "__main__":
    unittest.main()
