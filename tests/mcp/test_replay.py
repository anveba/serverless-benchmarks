"""Trace adapters, filtering, delay/arrival/distribution models, and pluggable-invoker replay tests.

    python -m unittest tests.mcp.test_replay
"""

import json
import os
import tempfile
import unittest

from sebs.mcp import replay
from sebs.mcp.replay import (
    Call,
    DryRunInvoker,
    FixedIntervalArrival,
    HTTPInvoker,
    MCPInvoker,
    PoissonArrival,
    RecordedDelay,
    ReplayEngine,
    Session,
    TokenLLMDelay,
    TraceTimestampArrival,
    Turn,
    WorkloadResolver,
    filter_sessions,
    from_livemcpbench_records,
    from_mcp_universe_records,
    from_mcpmark_records,
    from_openai_chat_records,
    load_trace,
)
from tests.mcp.fake_mcp_server import FakeMCPServer
from tests.mcp.test_mcp_tools import Upstream


def tool_call(call_id, name, arguments):
    return {"id": call_id, "type": "function",
            "function": {"name": name, "arguments": json.dumps(arguments)}}


LIVEMCPBENCH_RUN = [{
    "task_id": "t1",
    "category": "work",
    "messages": [
        {"role": "system", "content": "s" * 100},
        {"role": "user", "content": "u" * 50},
        {"role": "assistant", "content": "a" * 20,
         "tool_calls": [tool_call("c1", "route", {"query": "find tools"})]},
        {"role": "tool", "tool_call_id": "c1", "content": "r" * 300},
        {"role": "assistant", "content": "",
         "tool_calls": [
             tool_call("c2", "execute-tool", {"server_name": "Asset Price MCP", "tool_name": "get_price", "params": {}}),
             tool_call("c3", "execute-tool", {"server_name": "fetch", "tool_name": "fetch", "params": {"url": "x"}}),
         ]},
        {"role": "tool", "tool_call_id": "c2", "content": "p" * 40},
        {"role": "tool", "tool_call_id": "c3", "content": "f" * 4000},
        {"role": "assistant", "content": "done"},
    ],
}]


class ConversionAndAdapters(unittest.TestCase):
    def test_livemcpbench(self):
        (session,) = [s.to_dict() for s in from_livemcpbench_records(LIVEMCPBENCH_RUN, "test")]
        self.assertEqual(session["session"], "t1")
        turns = session["turns"]
        self.assertEqual([len(t["calls"]) for t in turns], [1, 2, 0])
        route, = turns[0]["calls"]
        self.assertEqual((route["tool"], route["class"], route["response_chars"]), ("route", "memory_rag", 300))
        price, fetch = turns[1]["calls"]
        # Server names are matched to the census regardless of case and separators.
        self.assertEqual(price["class"], "api_wrapper")
        self.assertEqual((fetch["class"], fetch["response_chars"]), ("search_fetch", 4000))
        # Context counts everything the model read before the turn, including tool results.
        self.assertEqual(turns[0]["context_chars"], 150)
        self.assertEqual(turns[1]["context_chars"], 150 + 20 + len(json.dumps({"query": "find tools"})) + 300)
        self.assertEqual(turns[0]["output_chars"], 20 + len(json.dumps({"query": "find tools"})))

    def test_filtering_preserve_gaps_vs_drop_turns(self):
        s = Session(
            session_id="s1",
            source="test",
            turns=[
                Turn(calls=[Call("api_wrapper", "weather", "forecast")], think_ms=1000),
                Turn(calls=[Call("code_exec", "desktop-commander", "exec")], think_ms=2000),
                Turn(calls=[Call("api_wrapper", "weather", "forecast")], think_ms=1500),
            ],
        )
        # preserve_gaps keeps Turn 2's 2000 ms think time, so gap between api_wrapper calls is 3.5 s.
        preserved = filter_sessions([s], exclude_servers=["desktop-commander"], mode="preserve_gaps")
        self.assertEqual([len(t.calls) for t in preserved[0].turns], [1, 0, 1])
        tl_preserved = replay.timeline(preserved)
        self.assertEqual(tl_preserved["same_class_gap"]["api_wrapper"]["p50_s"], 3.5)

        # drop_turns deletes Turn 2, shrinking the gap to 1.5 s.
        dropped = filter_sessions([s], exclude_servers=["desktop-commander"], mode="drop_turns")
        self.assertEqual([len(t.calls) for t in dropped[0].turns], [1, 1])
        tl_dropped = replay.timeline(dropped)
        self.assertEqual(tl_dropped["same_class_gap"]["api_wrapper"]["p50_s"], 1.5)

        # Sessions with 0 remaining calls are dropped when drop_empty_sessions=True.
        only_local = Session("s2", turns=[Turn(calls=[Call("code_exec", "desktop-commander", "exec")])])
        self.assertEqual(filter_sessions([only_local], exclude_servers=["desktop-commander"]), [])

    def test_openai_chat_and_mcp_universe_and_events_adapters(self):
        # 1. OpenAI chat trajectory with namespaced tool names & recorded timestamps
        chat = [{
            "task_id": "chat-1",
            "messages": [
                {"role": "user", "content": "check weather", "timestamp_ms": 0},
                {"role": "assistant", "content": "", "timestamp_ms": 1200,
                 "tool_calls": [tool_call("1", "weather__get_forecast", {"city": "Zurich"})]},
                {"role": "tool", "tool_call_id": "1", "content": "sunny", "timestamp_ms": 1400},
                {"role": "assistant", "content": "It is sunny.", "timestamp_ms": 2000},
            ],
        }]
        (cs,) = from_openai_chat_records(chat)
        self.assertEqual(cs.session_id, "chat-1")
        self.assertEqual(cs.turns[0].think_ms, 1200.0)
        self.assertEqual((cs.turns[0].calls[0].server, cs.turns[0].calls[0].workload_class), ("weather", "api_wrapper"))
        self.assertEqual(cs.turns[1].think_ms, 600.0)

        # 2. MCP-Universe trajectory with recorded thought durations
        uni = [{
            "task_id": "uni-1",
            "domain": "web",
            "trajectory": [
                {"type": "thought", "content": "Let me fetch the page", "duration_ms": 1500},
                {"type": "tool_call", "server": "fetch", "tool": "fetch", "arguments": {"url": "x"}, "output": "a" * 500},
            ],
        }]
        (us,) = from_mcp_universe_records(uni)
        self.assertEqual(us.turns[0].think_ms, 1500.0)
        self.assertEqual((us.turns[0].calls[0].workload_class, us.turns[0].calls[0].response_chars), ("search_fetch", 500))

        # 3. Auto-detect + load_trace on generic events_jsonl
        with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as tf:
            tf.write(json.dumps({"session": "e1", "timestamp_ms": 100, "class": "api_wrapper", "payload": {"k": 1}}) + "\n")
            tf.write(json.dumps({"session": "e1", "timestamp_ms": 600, "class": "api_wrapper", "payload": {"k": 2}}) + "\n")
            path = tf.name
        try:
            loaded = load_trace(path, fmt="auto")
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0].start_offset_ms, 100.0)
            self.assertEqual([t.think_ms for t in loaded[0].turns], [0.0, 500.0])
            self.assertEqual(loaded[0].turns[1].calls[0].payload, {"k": 2})
        finally:
            os.remove(path)

        # 4. MCPMark (OpenAI Responses API format + meta.json) — JSON bundle and directory auto-detect
        mcpmark_records = [{
            "meta": {"task_name": "chinook__sales", "model_name": "claude-sonnet-4-20250514", "mcp": "postgres"},
            "messages": [
                {"role": "user", "content": "u" * 80},
                {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "a" * 30}]},
                {"type": "function_call", "call_id": "fc1", "name": "list_schemas", "arguments": "{}"},
                {"type": "function_call", "call_id": "fc2", "name": "execute_sql", "arguments": '{"sql":"SELECT 1"}'},
                {"type": "function_call_output", "call_id": "fc1", "output": "public"},
                {"type": "function_call_output", "call_id": "fc2", "output": "r" * 200},
                {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "done"}]},
            ],
        }]
        (ms,) = from_mcpmark_records(mcpmark_records)
        self.assertEqual(ms.session_id, "postgres/chinook__sales")
        self.assertEqual(ms.source, "MCPMark/claude-sonnet-4-20250514")
        self.assertEqual([len(t.calls) for t in ms.turns], [2, 0])
        self.assertEqual((ms.turns[0].calls[0].workload_class, ms.turns[0].calls[0].tool), ("local_data", "list_schemas"))
        self.assertEqual((ms.turns[0].calls[1].tool, ms.turns[0].calls[1].response_chars), ("execute_sql", 200))
        self.assertEqual(ms.turns[0].context_chars, 80)

        with tempfile.TemporaryDirectory() as td:
            tdir = os.path.join(td, "task1")
            os.makedirs(tdir)
            with open(os.path.join(tdir, "meta.json"), "w") as f:
                json.dump(mcpmark_records[0]["meta"], f)
            with open(os.path.join(tdir, "messages.json"), "w") as f:
                json.dump(mcpmark_records[0]["messages"], f)
            loaded_dir = load_trace(td, fmt="auto")
            self.assertEqual(len(loaded_dir), 1)
            self.assertEqual(loaded_dir[0].session_id, "postgres/chinook__sales")

    def test_delay_and_arrival_models(self):
        llm = {"ttft_ms": 400, "prefill_tokens_per_s": 20000, "decode_tokens_per_s": 50, "chars_per_token": 4}
        self.assertAlmostEqual(replay.think_ms({"context_chars": 80000, "output_chars": 400}, llm), 400 + 1000 + 2000)

        # RecordedDelay uses recorded think_ms when present and falls back to TokenLLMDelay otherwise.
        dm = RecordedDelay(fallback=TokenLLMDelay(**llm, time_scale=1.0), time_scale=0.5)
        self.assertAlmostEqual(dm.turn_delay_ms(Turn(think_ms=800)), 400.0)
        self.assertAlmostEqual(dm.turn_delay_ms(Turn(context_chars=80000, output_chars=400)), 3400.0)

        # PoissonArrival is deterministic for a fixed seed and non-decreasing.
        dummy = [Session(f"s{i}", start_offset_ms=i * 2000.0) for i in range(5)]
        p1 = PoissonArrival(rate_per_s=0.5, seed=42).session_offsets_s(dummy)
        p2 = PoissonArrival(rate_per_s=0.5, seed=42).session_offsets_s(dummy)
        self.assertEqual(p1, p2)
        self.assertEqual(p1[0], 0.0)
        self.assertEqual(p1, sorted(p1))
        self.assertEqual(FixedIntervalArrival(2.5).session_offsets_s(dummy), [0.0, 2.5, 5.0, 7.5, 10.0])
        self.assertEqual(TraceTimestampArrival(time_scale=0.5).session_offsets_s(dummy), [0.0, 1.0, 2.0, 3.0, 4.0])

    def test_timeline_and_fill_arguments(self):
        sessions = [s.to_dict() for s in from_livemcpbench_records(LIVEMCPBENCH_RUN, "test")]
        llm = {"ttft_ms": 1000, "prefill_tokens_per_s": 1e12, "decode_tokens_per_s": 1e12}
        stats = replay.timeline(sessions, llm)
        self.assertEqual(stats["llm_ms_per_turn"]["n"], 3)
        self.assertEqual(stats["llm_s_per_session"]["p50_s"], 3.0)
        self.assertNotIn("api_wrapper", stats["same_class_gap"])

        filled = replay.fill_arguments({"max_length": "{response_chars}", "size": 10, "u": "x"},
                                       {"response_chars": 123})
        self.assertEqual(filled, {"max_length": 123, "size": 10, "u": "x"})

    def test_workload_resolver_deterministic_distribution_sampling(self):
        endpoints = {
            "api_wrapper": {"url": "http://x/", "tool": "search_products", "profile": "api_wrapper",
                            "arguments": {"upstream": "http://u"}},
        }
        r1 = WorkloadResolver(endpoints, seed=42)
        r2 = WorkloadResolver(endpoints, seed=42)
        c = Call("api_wrapper", "osm", "search")
        _, _, a1, m1 = r1.resolve("sess-a", 1, 0, c)
        _, _, a2, m2 = r2.resolve("sess-a", 1, 0, c)
        self.assertEqual(a1, a2)
        self.assertEqual(m1, m2)
        self.assertEqual(m1["upstream_profile"], "api_wrapper")
        self.assertIn("latency_ms", a1)
        self.assertIn("size", a1)


class Replay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.upstream = Upstream()
        cls.api = FakeMCPServer("600.mcp/610.api-proxy")
        cls.fetch = FakeMCPServer("600.mcp/620.fetch-markdown")
        cls.fallback = FakeMCPServer("600.mcp/610.api-proxy")
        cls.config = {
            "endpoints": {
                "api_wrapper": {"url": cls.api.url, "tool": "search_products",
                                "arguments": {"upstream": cls.upstream.url, "latency_ms": 5, "size": 4096}},
                "search_fetch": {"url": cls.fetch.url, "tool": "fetch",
                                 "arguments": {"upstream": cls.upstream.url, "size": 20000,
                                               "max_length": "{response_chars}"}},
                "default": {"url": cls.fallback.url, "tool": "search_products",
                            "arguments": {"upstream": cls.upstream.url, "latency_ms": 1, "size": 1024}},
            },
            "llm": {"ttft_ms": 30, "prefill_tokens_per_s": 1e9, "decode_tokens_per_s": 1e9},
        }

    @classmethod
    def tearDownClass(cls):
        for function in (cls.api, cls.fetch, cls.fallback):
            function.stop()
        cls.upstream.stop()

    def test_replay_two_sessions(self):
        sessions = [s.to_dict() for s in from_livemcpbench_records(LIVEMCPBENCH_RUN * 2, "test")]
        sessions[1]["session"] = "t2"
        records = replay.replay(sessions, self.config, concurrency=2)
        calls = [r for r in records if r["type"] == "call"]
        self.assertEqual(len(calls), 6)
        self.assertFalse([r for r in calls if "error" in r])
        self.assertEqual({r["endpoint"] for r in calls}, {"default", "api_wrapper", "search_fetch"})
        fetches = [r for r in calls if r["class"] == "search_fetch"]
        self.assertTrue(all(r["exec_us"] > 0 for r in fetches))

        # With eager init the handshake reaches each fresh container first and absorbs
        # its cold start (at most one per container); tool calls are then warm.
        cold_inits = [r for r in records if r["type"] == "init" and r.get("is_cold")]
        self.assertEqual(len(cold_inits), len({r["endpoint"] for r in cold_inits}))
        self.assertFalse(any(r.get("is_cold") for r in calls))

        summary = replay.summarize(records)
        self.assertEqual(summary["sessions"], 2)
        self.assertEqual(summary["calls"], 6)
        self.assertGreater(summary["tool_share_of_session_median"], 0)
        session = next(r for r in records if r["type"] == "session")
        # Three turns with at least 30 ms of modeled LLM time each.
        self.assertGreaterEqual(session["think_ms"], 90)

    def test_lazy_init_and_parallel_calls(self):
        (session,) = [s.to_dict() for s in from_livemcpbench_records(LIVEMCPBENCH_RUN, "test")]
        records = replay.replay([session], self.config, time_scale=0, eager_init=False)
        parallel = [r for r in records if r["type"] == "call" and r["turn"] == 1]
        self.assertEqual({r["class"] for r in parallel}, {"api_wrapper", "search_fetch"})
        starts = sorted(r["t_start_ms"] for r in parallel)
        self.assertLess(starts[1] - starts[0], min(r["client_us"] for r in parallel) / 1000)

    def test_unmapped_class_is_skipped_without_default(self):
        config = dict(self.config, endpoints={"api_wrapper": self.config["endpoints"]["api_wrapper"]})
        (session,) = [s.to_dict() for s in from_livemcpbench_records(LIVEMCPBENCH_RUN, "test")]
        records = replay.replay([session], config, time_scale=0)
        self.assertEqual(replay.summarize(records)["skipped"], 2)

    def test_modern_and_auto_protocol_and_http_invoker(self):
        (session,) = [s.to_dict() for s in from_livemcpbench_records(LIVEMCPBENCH_RUN, "test")]
        filtered = filter_sessions([session], exclude_servers=["tool-router"])

        # Modern 2026-07-28: 0 init records
        modern_recs = replay.replay(filtered, self.config, time_scale=0, protocol="modern")
        self.assertEqual([r for r in modern_recs if r["type"] == "init"], [])
        modern_calls = [r for r in modern_recs if r["type"] == "call"]
        self.assertEqual(len(modern_calls), 2)
        self.assertTrue(all(r["protocol"] == "modern" and "error" not in r for r in modern_calls))

        # Auto: server/discover per endpoint, no initialize
        auto_recs = replay.replay(filtered, self.config, time_scale=0, protocol="auto")
        self.assertTrue(all(r["phase"] == "server/discover" for r in auto_recs if r["type"] == "init"))

        # Plain HTTP invoker against the exact same deployed endpoints
        http_recs = replay.replay(filtered, self.config, time_scale=0, invoker=HTTPInvoker())
        http_calls = [r for r in http_recs if r["type"] == "call"]
        self.assertEqual(len(http_calls), 2)
        self.assertTrue(all(r["invoker"] == "http" and "error" not in r and r["exec_us"] > 0 for r in http_calls))

    def test_distribution_backed_replay_end_to_end(self):
        (session,) = [s.to_dict() for s in from_livemcpbench_records(LIVEMCPBENCH_RUN, "test")]
        filtered = filter_sessions([session], exclude_servers=["tool-router"])
        tiny_profiles = {
            "fast_api": {"kind": "fixed", "latency_ms": 8.0, "size_bytes": 2048},
            "fast_fetch": {"kind": "fixed", "latency_ms": 10.0, "size_bytes": 25000},
        }
        endpoints = {
            "api_wrapper": {"url": self.api.url, "tool": "search_products", "profile": "fast_api",
                            "arguments": {"upstream": self.upstream.url}},
            "search_fetch": {"url": self.fetch.url, "tool": "fetch", "profile": "fast_fetch",
                             "arguments": {"upstream": self.upstream.url, "max_length": "{response_chars}"}},
        }
        engine = ReplayEngine(
            resolver=WorkloadResolver(endpoints, profiles=tiny_profiles, seed=42),
            delay_model=TokenLLMDelay(ttft_ms=0, time_scale=0),
            invoker=MCPInvoker(protocol="modern"),
        )
        recs = engine.run(filtered)
        calls = {r["class"]: r for r in recs if r["type"] == "call"}
        self.assertEqual(calls["api_wrapper"]["sampled_latency_ms"], 8.0)
        self.assertEqual(calls["api_wrapper"]["sampled_size_bytes"], 2048)
        self.assertGreaterEqual(calls["api_wrapper"]["m_upstream_wait_us"], 8000)
        self.assertEqual(calls["search_fetch"]["sampled_latency_ms"], 10.0)
        self.assertEqual(calls["search_fetch"]["sampled_size_bytes"], 25000)

        # DryRunInvoker produces zero-error records with zero network traffic
        dry_engine = ReplayEngine(
            resolver=WorkloadResolver(endpoints, profiles=tiny_profiles, seed=42),
            delay_model=TokenLLMDelay(ttft_ms=0, time_scale=0),
            invoker=DryRunInvoker(),
        )
        dry_recs = dry_engine.run(filtered)
        self.assertEqual(len([r for r in dry_recs if r["type"] == "call" and "error" not in r]), 2)


if __name__ == "__main__":
    unittest.main()
