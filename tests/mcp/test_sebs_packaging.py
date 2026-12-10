# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Verify SeBS opt-in MCP module packaging and non-MCP isolation.

    python -m unittest tests.mcp.test_sebs_packaging
"""

import json
import os
import shutil
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SEBS_DIR = ROOT
BENCHMARKS = os.path.join(SEBS_DIR, "benchmarks")

try:
    import sebs.benchmark  # noqa: F401

    HAS_SEBS = True
except Exception:
    HAS_SEBS = False


class StaticLayoutAndIsolation(unittest.TestCase):
    def test_systems_json_has_no_global_mcp_wrappers(self):
        with open(os.path.join(SEBS_DIR, "configs", "systems.json")) as f:
            text = f.read()
        self.assertNotIn("mcp_sdk_bridge", text)

    def test_generic_platform_handlers_have_no_mcp_code(self):
        for platform in ("aws", "gcp", "azure"):
            path = os.path.join(BENCHMARKS, "wrappers", platform, "python", "handler.py")
            with open(path) as f:
                source = f.read()
            self.assertNotIn("mcp_sdk_bridge", source, platform)
            self.assertNotIn("jsonrpc", source, platform)


@unittest.skipUnless(HAS_SEBS, "requires sebs to be importable")
class SeBSPackaging(unittest.TestCase):
    def _make_benchmark(
        self,
        benchmark_name: str,
        deployment: str,
        variant: str,
        benchmark_path: str = "",
    ):
        from sebs.benchmark import Benchmark, BenchmarkConfig
        from sebs.config import SeBSConfig
        from sebs.sebs_types import Language
        from sebs.utils import find_benchmark

        bench = object.__new__(Benchmark)
        bench._benchmark = benchmark_name
        bench._deployment_name = deployment
        bench._language = Language.PYTHON
        bench._language_version = "3.11"
        bench._language_variant = variant
        bench._benchmark_path = benchmark_path or find_benchmark(benchmark_name, "benchmarks")
        with open(os.path.join(bench._benchmark_path, "config.json")) as f:
            bench._benchmark_config = BenchmarkConfig.deserialize(json.load(f))
        bench._system_config = SeBSConfig()
        bench.wrapper = type(
            "Log", (), {"info": lambda *a, **k: None, "debug": lambda *a, **k: None}
        )()
        return bench

    def test_module_enum(self):
        from sebs.sebs_types import BenchmarkModule

        self.assertEqual(BenchmarkModule("mcp"), BenchmarkModule.MCP)

    def test_mcp_module_packages_opt_in_handlers(self):
        fixture_dir = tempfile.mkdtemp(prefix="sebs-mcp-fixture-")
        self.addCleanup(shutil.rmtree, fixture_dir)
        py_dir = os.path.join(fixture_dir, "python")
        os.makedirs(py_dir)
        with open(os.path.join(fixture_dir, "config.json"), "w") as f:
            json.dump(
                {
                    "timeout": 30,
                    "memory": 256,
                    "languages": [{"language": "python", "variants": ["default"]}],
                    "modules": ["mcp"],
                },
                f,
            )
        with open(os.path.join(py_dir, "function.py"), "w") as f:
            f.write("def handler(event):\n    return {'result': event}\n")
        with open(os.path.join(py_dir, "mcp_server.py"), "w") as f:
            f.write("mcp = None\n")
        with open(os.path.join(py_dir, "requirements.txt"), "w") as f:
            f.write("mcp==2.3.0\n")

        for deployment in ("aws", "gcp", "azure", "local"):
            with self.subTest(deployment=deployment):
                bench = self._make_benchmark("fixture", deployment, "default", fixture_dir)
                out_dir = tempfile.mkdtemp(prefix="sebs-pkg-test-")
                try:
                    bench.copy_code(out_dir)
                    bench.add_deployment_files(out_dir)
                    files = set(os.listdir(out_dir))
                    self.assertIn("function.py", files)
                    self.assertIn("mcp_sdk_bridge.py", files)
                    self.assertIn("mcp_server.py", files)
                    if deployment != "local":
                        self.assertIn("handler.py", files)
                        self.assertIn("sebs_handler.py", files)
                        with open(os.path.join(out_dir, "handler.py")) as f:
                            source = f.read()
                            self.assertIn("mcp_sdk_bridge", source)
                            self.assertIn("sebs_handler", source)
                    else:
                        self.assertNotIn("sebs_handler.py", files)
                finally:
                    shutil.rmtree(out_dir)

    def _mcp_fixture(self) -> str:
        fixture_dir = tempfile.mkdtemp(prefix="sebs-mcp-fixture-")
        self.addCleanup(shutil.rmtree, fixture_dir)
        os.makedirs(os.path.join(fixture_dir, "python"))
        with open(os.path.join(fixture_dir, "config.json"), "w") as f:
            json.dump(
                {
                    "timeout": 30,
                    "memory": 256,
                    "languages": [{"language": "python", "variants": ["default"]}],
                    "modules": ["mcp"],
                },
                f,
            )
        return fixture_dir

    def test_mcp_module_rejects_unsupported_targets(self):
        from sebs.sebs_types import Language

        fixture_dir = self._mcp_fixture()
        out_dir = tempfile.mkdtemp(prefix="sebs-pkg-test-")
        self.addCleanup(shutil.rmtree, out_dir)

        old_python = self._make_benchmark("fixture", "azure", "default", fixture_dir)
        old_python._language_version = "3.9"
        with self.assertRaisesRegex(RuntimeError, "3.10"):
            old_python.add_deployment_files(out_dir)

        bad_version = self._make_benchmark("fixture", "aws", "default", fixture_dir)
        bad_version._language_version = "3"
        with self.assertRaisesRegex(RuntimeError, "invalid version"):
            bad_version.add_deployment_files(out_dir)

        non_python = self._make_benchmark("fixture", "aws", "default", fixture_dir)
        non_python._language = Language.NODEJS
        with self.assertRaisesRegex(RuntimeError, "only Python"):
            non_python.add_deployment_files(out_dir)

        no_handler = self._make_benchmark("fixture", "openwhisk", "default", fixture_dir)
        with self.assertRaisesRegex(RuntimeError, "openwhisk"):
            no_handler.add_deployment_files(out_dir)

        # Boundary check: Python 3.10 is accepted.
        py310 = self._make_benchmark("fixture", "aws", "default", fixture_dir)
        py310._language_version = "3.10"
        py310._check_mcp_support()

    def test_mcp_wrappers_change_hash_only_for_mcp_benchmarks(self):
        from sebs.benchmark import Benchmark
        from sebs.sebs_types import BenchmarkModule, Language

        path = os.path.join(BENCHMARKS, "000.microbenchmarks", "010.sleep", "python")
        for deployment in ("aws", "local"):
            with self.subTest(deployment=deployment):
                plain = Benchmark.hash_directory(path, deployment, Language.PYTHON)
                self.assertEqual(
                    plain,
                    Benchmark.hash_directory(path, deployment, Language.PYTHON, modules=[]),
                )
                self.assertEqual(
                    plain,
                    Benchmark.hash_directory(
                        path, deployment, Language.PYTHON, modules=[BenchmarkModule.STORAGE]
                    ),
                )
                with_mcp = Benchmark.hash_directory(
                    path, deployment, Language.PYTHON, modules=[BenchmarkModule.MCP]
                )
                self.assertNotEqual(plain, with_mcp)

    def test_non_mcp_package_has_no_mcp_files(self):
        for deployment in ("aws", "gcp", "azure", "local"):
            for bench_name in ("010.sleep", "110.dynamic-html"):
                with self.subTest(deployment=deployment, benchmark=bench_name):
                    bench = self._make_benchmark(bench_name, deployment, "default")
                    out_dir = tempfile.mkdtemp(prefix="sebs-pkg-test-")
                    try:
                        bench.copy_code(out_dir)
                        bench.add_deployment_files(out_dir)
                        files = set(os.listdir(out_dir))
                        self.assertFalse(
                            files & {"mcp_sdk_bridge.py", "mcp_server.py", "sebs_handler.py"}
                        )
                        if deployment != "local":
                            with open(os.path.join(out_dir, "handler.py")) as f:
                                self.assertNotIn("mcp_sdk_bridge", f.read())
                    finally:
                        shutil.rmtree(out_dir)


if __name__ == "__main__":
    unittest.main()
