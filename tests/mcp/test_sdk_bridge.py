# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Unit and integration tests for `mcp_sdk_bridge.py` and the MCP platform handlers.

Stdlib unit tests exercise `mcp_sdk_bridge.py` helpers directly. Real-SDK tests run the
packaged AWS and GCP handlers against the official MCP Python SDK and are skipped when
`mcp` is not installed in the test interpreter.

    python -m unittest tests.mcp.test_sdk_bridge
"""

import asyncio
import importlib.metadata
import importlib.util
import json
import multiprocessing
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest

from tests.mcp.sdk_fixture import FIXTURES, HAS_MCP, package

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MCP_WRAPPERS = os.path.join(ROOT, "benchmarks", "wrappers", "mcp", "python")
BRIDGE_DRIVER = os.path.join(FIXTURES, "bridge_driver.py")


def _cold_test_child(bridge_mod, cold_file, barrier, queue):
    os.environ["SEBS_COLD_RUN_FILE"] = cold_file
    barrier.wait()
    queue.put(bridge_mod.cold_test())


def _load_bridge_module():
    spec = importlib.util.spec_from_file_location(
        "test_mcp_sdk_bridge_mod", os.path.join(MCP_WRAPPERS, "mcp_sdk_bridge.py")
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class SDKBridgeUnitTests(unittest.TestCase):
    """Stdlib-only unit tests for `mcp_sdk_bridge.py` helpers."""

    def setUp(self):
        self.bridge_mod = _load_bridge_module()

    def test_is_jsonrpc(self):
        fn = self.bridge_mod.is_jsonrpc
        self.assertTrue(fn({"jsonrpc": "2.0", "method": "ping"}))
        self.assertTrue(fn([{"jsonrpc": "2.0", "id": 1, "method": "ping"}]))
        self.assertFalse(fn([]))
        self.assertFalse(fn(None))
        self.assertFalse(fn(123))
        self.assertFalse(fn({"value": 1}))
        self.assertFalse(fn([{"jsonrpc": "2.0"}, "bad"]))

    def test_cold_test_atomic_and_isolated(self):
        tmp = tempfile.mkdtemp(prefix="sebs-cold-test-")
        self.addCleanup(shutil.rmtree, tmp)
        cold_file = os.path.join(tmp, "cold_run")
        old = os.environ.get("SEBS_COLD_RUN_FILE")
        os.environ["SEBS_COLD_RUN_FILE"] = cold_file
        self.addCleanup(
            lambda: os.environ.pop("SEBS_COLD_RUN_FILE", None)
            if old is None
            else os.environ.__setitem__("SEBS_COLD_RUN_FILE", old)
        )

        results = []

        def worker():
            results.append(self.bridge_mod.cold_test())

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        cold_flags = [flag for flag, _ in results]
        container_ids = {cid for _, cid in results}
        self.assertEqual(cold_flags.count(True), 1)
        self.assertEqual(len(container_ids), 1)
        self.assertTrue(next(iter(container_ids)))

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork()")
    def test_cold_test_across_processes_never_returns_empty_id(self):
        tmp = tempfile.mkdtemp(prefix="sebs-cold-test-")
        self.addCleanup(shutil.rmtree, tmp)
        ctx = multiprocessing.get_context("fork")
        for attempt in range(20):
            cold_file = os.path.join(tmp, f"cold_run_{attempt}")
            barrier = ctx.Barrier(8)
            queue = ctx.Queue()
            procs = [
                ctx.Process(
                    target=_cold_test_child,
                    args=(self.bridge_mod, cold_file, barrier, queue),
                )
                for _ in range(8)
            ]
            for p in procs:
                p.start()
            results = [queue.get(timeout=30) for _ in procs]
            for p in procs:
                p.join(timeout=30)
            self.assertEqual([flag for flag, _ in results].count(True), 1, results)
            self.assertEqual({cid for _, cid in results}, {results[0][1]}, results)
            self.assertTrue(results[0][1], results)
            self.assertEqual(os.listdir(tmp).count(f"cold_run_{attempt}"), 1)
        self.assertFalse([name for name in os.listdir(tmp) if name.endswith(".tmp")])

    def test_handle_reports_reinit_after_fork(self):
        loop = asyncio.new_event_loop()
        thread = threading.Thread(target=loop.run_forever, daemon=True)
        thread.start()
        self.addCleanup(
            lambda: (loop.call_soon_threadsafe(loop.stop), thread.join(5), loop.close())
        )

        bridge = object.__new__(self.bridge_mod.SDKBridge)
        bridge.init_import_us, bridge.init_us = 11, 22
        bridge.versions, bridge.runtime_info = {}, {}
        bridge.loop = loop
        bridge._pid_lock = threading.Lock()
        bridge._loop_pid = None  # as left by _reset_after_fork in a forked worker
        starts = []

        def fake_start_loop():
            starts.append(1)
            time.sleep(0.002)
            bridge._loop_pid = os.getpid()

        async def fake_request(body, headers, request_meta, **kwargs):
            return request_meta

        bridge._start_loop = fake_start_loop
        bridge._request = fake_request

        first = bridge.handle(b"", {}, {"is_cold": True})
        second = bridge.handle(b"", {}, {"is_cold": False})
        self.assertEqual(len(starts), 1)
        self.assertGreaterEqual(first["reinit_us"], 2000)
        self.assertEqual(second["reinit_us"], 0)
        self.assertEqual((first["init_import_us"], first["init_us"]), (11, 22))

    def test_sebs_meta_handles_none_and_does_not_mutate_in_place(self):
        var = self.bridge_mod.contextvars.ContextVar("m", default={"request_id": "r1"})
        bridge_stub = types.SimpleNamespace(request_meta_var=var)
        mw = self.bridge_mod._SebsMeta(bridge_stub)

        async def run():
            ctx_call = types.SimpleNamespace(method="tools/call", request_id=1)
            shared_meta = {"existing": 1}
            dict_with_none = {"_meta": None}
            out1 = await mw(ctx_call, lambda c: asyncio.sleep(0, result=dict_with_none))
            self.assertEqual(out1["_meta"]["sebs"]["request_id"], "r1")
            self.assertIn("begin", out1["_meta"]["sebs"])
            self.assertIn("cpu_us", out1["_meta"]["sebs"])

            dict_with_meta = {"_meta": shared_meta}
            out2 = await mw(ctx_call, lambda c: asyncio.sleep(0, result=dict_with_meta))
            self.assertIn("sebs", out2["_meta"])
            self.assertNotIn("sebs", shared_meta)

            obj = types.SimpleNamespace(meta=None)
            out3 = await mw(ctx_call, lambda c: asyncio.sleep(0, result=obj))
            self.assertEqual(out3.meta["sebs"]["request_id"], "r1")

            ctx_notif = types.SimpleNamespace(method="notifications/initialized", request_id=None)
            out4 = await mw(ctx_notif, lambda c: asyncio.sleep(0, result={"ok": True}))
            self.assertNotIn("_meta", out4)

        asyncio.run(run())

    def test_lifespan_crash_raises_without_deadlock(self):
        pkg_name = "sebs_test_crash_pkg"
        pkg = types.ModuleType(pkg_name)
        srv_mod = types.ModuleType(f"{pkg_name}.mcp_server")

        class _CrashServer:
            middleware = []

            def streamable_http_app(self, **kwargs):
                async def app(scope, receive, send):
                    raise RuntimeError("boom during lifespan")

                return app

        srv_mod.mcp = _CrashServer()
        sys.modules[pkg_name] = pkg
        sys.modules[f"{pkg_name}.mcp_server"] = srv_mod
        self.addCleanup(sys.modules.pop, pkg_name, None)
        self.addCleanup(sys.modules.pop, f"{pkg_name}.mcp_server", None)

        with self.assertRaisesRegex(RuntimeError, "boom during lifespan"):
            self.bridge_mod.SDKBridge(pkg_name)

    def test_probe_runtime_resolves_cgroup_v2_and_v1_paths(self):
        tmp = tempfile.mkdtemp(prefix="sebs-cg-")
        self.addCleanup(shutil.rmtree, tmp)
        # cgroup v2 nested path
        v2_dir = os.path.join(tmp, "cg2", "kubepods", "pod1")
        os.makedirs(v2_dir)
        with open(os.path.join(v2_dir, "cpu.max"), "w") as f:
            f.write("100000 100000\n")
        with open(os.path.join(v2_dir, "memory.max"), "w") as f:
            f.write("2147483648\n")
        proc2 = os.path.join(tmp, "proc2")
        with open(proc2, "w") as f:
            f.write("0::/kubepods/pod1\n")
        info2 = self.bridge_mod.SDKBridge._probe_runtime(
            cgroup_root=os.path.join(tmp, "cg2"), proc_cgroup=proc2
        )
        self.assertEqual(info2["cgroup_cpu_max"], "100000 100000")
        self.assertEqual(info2["cgroup_memory_max"], "2147483648")

        # cgroup v1 nested path (Azure Flex style)
        v1_cpu = os.path.join(tmp, "cg1", "cpu", "sandbox")
        v1_mem = os.path.join(tmp, "cg1", "memory", "sandbox")
        os.makedirs(v1_cpu)
        os.makedirs(v1_mem)
        with open(os.path.join(v1_cpu, "cpu.cfs_quota_us"), "w") as f:
            f.write("25000\n")
        with open(os.path.join(v1_cpu, "cpu.cfs_period_us"), "w") as f:
            f.write("100000\n")
        with open(os.path.join(v1_mem, "memory.limit_in_bytes"), "w") as f:
            f.write("822083584\n")
        proc1 = os.path.join(tmp, "proc1")
        with open(proc1, "w") as f:
            f.write("3:cpu,cpuacct:/sandbox\n5:memory:/sandbox\n")
        info1 = self.bridge_mod.SDKBridge._probe_runtime(
            cgroup_root=os.path.join(tmp, "cg1"), proc_cgroup=proc1
        )
        self.assertEqual(info1["cgroup_cpu_max"], "25000 100000")
        self.assertEqual(info1["cgroup_memory_max"], "822083584")


@unittest.skipUnless(HAS_MCP, "requires the mcp package in the test interpreter")
class SDKBridgeTests(unittest.TestCase):
    def _run(self, platform: str) -> dict:
        directory = tempfile.mkdtemp(prefix=f"sebs-mcp-{platform}-")
        self.addCleanup(shutil.rmtree, directory)
        package(platform, directory)
        env = dict(os.environ, SEBS_COLD_RUN_FILE=os.path.join(directory, "cold_run"))
        proc = subprocess.run(
            [sys.executable, BRIDGE_DRIVER, directory, platform],
            capture_output=True,
            text=True,
            timeout=120,
            cwd=directory,
            env=env,
        )
        self.assertEqual(proc.returncode, 0, f"driver failed:\n{proc.stdout}\n{proc.stderr}")
        lines = [line for line in proc.stdout.splitlines() if line.startswith("OBS")]
        self.assertTrue(lines, f"driver failed:\n{proc.stdout}\n{proc.stderr}")
        return json.loads(lines[-1][3:])

    def _check(self, obs: dict):
        init_meta = obs["init_meta"]
        for key in (
            "init_import_us",
            "init_us",
            "reinit_us",
            "is_cold",
            "request_id",
            "sdk_versions",
            "runtime_info",
        ):
            self.assertIn(key, init_meta)
        self.assertTrue(init_meta["is_cold"])
        self.assertEqual(obs["versions"]["mcp"], importlib.metadata.version("mcp"))
        self.assertTrue(all(obs["versions"].values()), obs["versions"])
        call_meta = obs["call_meta"]
        for key in ("begin", "end", "cpu_us", "child_cpu_us", "is_cold", "request_id"):
            self.assertIn(key, call_meta)
        self.assertFalse(call_meta["is_cold"])
        self.assertNotIn("sdk_versions", call_meta)
        self.assertEqual(obs["notification_status"], 202)
        self.assertEqual(obs["legacy_result"], {"value": 7})
        self.assertIn("2026-07-28", obs["supported_versions"])
        self.assertEqual(obs["modern_result"], {"value": 8})
        self.assertEqual(obs["plain"], [200, {"echo": 9}])
        # Concurrent calls keep their own result and request id.
        for i in range(4):
            value, request_id = obs["concurrent"][str(i)]
            self.assertEqual(value, i)
            self.assertEqual(request_id, f"req-{i}")

    def test_aws_handler(self):
        self._check(self._run("aws"))

    def test_gcp_handler(self):
        self._check(self._run("gcp"))


if __name__ == "__main__":
    unittest.main()
