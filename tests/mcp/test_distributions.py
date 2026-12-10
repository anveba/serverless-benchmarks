# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Tests for parametric upstream distribution sampling and fast continuous-size mock_upstream.

    python -m unittest tests.mcp.test_distributions
"""

import json
import math
import statistics
import threading
import time
import unittest
import urllib.request

from sebs.mcp import distributions, mock_upstream


def _pearson(xs, ys):
    mx, my = statistics.mean(xs), statistics.mean(ys)
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    den = math.sqrt(sum((x - mx) ** 2 for x in xs) * sum((y - my) ** 2 for y in ys))
    return num / den if den > 0 else 0.0


class DistributionSamplerTests(unittest.TestCase):
    def setUp(self):
        self.profiles = distributions.load_profiles()

    def test_expected_profiles_present_and_valid(self):
        self.assertEqual(set(self.profiles), {"api_wrapper", "search_fetch", "data_analysis"})
        for name, p in self.profiles.items():
            self.assertIn(p["kind"], ("lognormal", "bivariate_lognormal"), name)
            self.assertGreater(p["latency_ms"]["sigma"], 0, name)
            self.assertGreater(p["size_bytes"]["sigma"], 0, name)
            self.assertLessEqual(p["latency_ms"]["min"], p["latency_ms"]["max"], name)
            self.assertLessEqual(p["size_bytes"]["min"], p["size_bytes"]["max"], name)

    def test_deterministic_paired_sampling(self):
        s1 = distributions.DistributionSampler(self.profiles, seed=42)
        s2 = distributions.DistributionSampler(self.profiles, seed=42)
        s3 = distributions.DistributionSampler(self.profiles, seed=99)

        for name in ("api_wrapper", "search_fetch", "data_analysis"):
            seq1 = s1.sequence(name, 25)
            seq2 = s2.sequence(name, 25)
            seq3 = s3.sequence(name, 25)
            self.assertEqual(seq1, seq2)
            self.assertNotEqual(seq1, seq3)
            # Direct indexed lookup matches sequence order regardless of call order.
            self.assertEqual(s1.sample(name, index=17), seq1[17])

    def test_fixed_profile(self):
        sampler = distributions.DistributionSampler(
            {"const": {"kind": "fixed", "latency_ms": 123.4, "size_bytes": 4096}}, seed=7
        )
        for i in range(5):
            sample = sampler.sample("const", i)
            self.assertEqual(sample["latency_ms"], 123.4)
            self.assertEqual(sample["size_bytes"], 4096)

    def test_statistical_convergence_and_clamping(self):
        sampler = distributions.DistributionSampler(self.profiles, seed=12345)
        for name, p in self.profiles.items():
            samples = sampler.sequence(name, 6000)
            lats = [s["latency_ms"] for s in samples]
            sizes = [s["size_bytes"] for s in samples]

            # Strict clamp bounds
            self.assertGreaterEqual(min(lats), round(p["latency_ms"]["min"], 1) - 0.1)
            self.assertLessEqual(max(lats), round(p["latency_ms"]["max"], 1) + 0.1)
            self.assertGreaterEqual(min(sizes), p["size_bytes"]["min"])
            self.assertLessEqual(max(sizes), p["size_bytes"]["max"])

            # Scale-free median check in log-space: |median(ln X) - mu| / sigma < 0.06
            med_log_lat = statistics.median(math.log(x) for x in lats)
            med_log_sz = statistics.median(math.log(x) for x in sizes)
            self.assertLess(abs(med_log_lat - p["latency_ms"]["mu"]) / p["latency_ms"]["sigma"], 0.06, name)
            self.assertLess(abs(med_log_sz - p["size_bytes"]["mu"]) / p["size_bytes"]["sigma"], 0.06, name)

            # Bivariate profile reproduces target log-space correlation
            if p["kind"] == "bivariate_lognormal":
                r_obs = _pearson([math.log(x) for x in sizes], [math.log(y) for y in lats])
                self.assertAlmostEqual(r_obs, p["log_corr"], delta=0.06, msg=name)


class FastMockUpstreamTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = mock_upstream.serve("127.0.0.1", 0)
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def test_continuous_sizes_assemble_quickly_with_unique_ids(self):
        # 50 distinct continuous sizes up to 500 KB must assemble in well under 0.5 s total.
        t0 = time.perf_counter()
        for i in range(50):
            sz = 580 + i * 9731
            body = mock_upstream.api_body(sz, seed=1)
            self.assertGreaterEqual(len(body), sz)
            self.assertLess(len(body), sz + 600)
        elapsed = time.perf_counter() - t0
        self.assertLess(elapsed, 0.5, f"50 continuous api_body calls took {elapsed:.2f}s")

        # Verify valid JSON + unique IDs + at least one in-stock item even at tiny p10 size (580 B)
        tiny = json.loads(mock_upstream.api_body(580, seed=1))
        self.assertGreaterEqual(len(tiny["items"]), 1)
        self.assertTrue(any(it["in_stock"] for it in tiny["items"]))

        medium = json.loads(mock_upstream.api_body(50_000, seed=7))
        ids = [it["id"] for it in medium["items"]]
        self.assertEqual(ids, list(range(1, len(ids) + 1)))

        # Verify page_body assembly speed and table presence across continuous sizes
        t0 = time.perf_counter()
        for i in range(25):
            sz = 30_000 + i * 25_123
            page = mock_upstream.page_body(sz, seed=2)
            self.assertGreaterEqual(len(page), sz)
        self.assertLess(time.perf_counter() - t0, 0.5)
        self.assertIn(b"<table>", mock_upstream.page_body(47224, seed=1))

    def test_server_side_profile_sampling(self):
        url = f"{self.url}/api?profile=api_wrapper&sample_seed=42&sample_index=3&latency_ms=5"
        with urllib.request.urlopen(url, timeout=10) as resp:
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.headers["X-Upstream-Profile"], "api_wrapper")
            self.assertEqual(resp.headers["X-Upstream-Latency-Ms"], "5.0")
            body = resp.read()
        expected = distributions.DistributionSampler(seed=42).sample("api_wrapper", index=3)
        self.assertGreaterEqual(len(body), expected["size_bytes"])
        self.assertEqual(int(resp.headers["X-Upstream-Bytes"]), len(body))

    def test_delay_compensation_is_accurate(self):
        # 2 MB body with 60 ms target latency should land near 60 ms (not 60 ms + slow generation).
        t0 = time.perf_counter()
        with urllib.request.urlopen(f"{self.url}/api?latency_ms=60&size=2000000&seed=1", timeout=10) as resp:
            body = resp.read()
        elapsed_ms = (time.perf_counter() - t0) * 1000
        self.assertGreaterEqual(len(body), 2_000_000)
        self.assertGreaterEqual(elapsed_ms, 55.0)
        self.assertLess(elapsed_ms, 180.0)


if __name__ == "__main__":
    unittest.main()
