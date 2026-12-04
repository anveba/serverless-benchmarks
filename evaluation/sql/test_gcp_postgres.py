"""Offline checks of the GCP PostgreSQL direct vs function study."""
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from evaluation.sql import gcp_driver, gcp_postgres

INPUT = {"namespace": "sebs_720_abc", "input_fingerprint": "f" * 64, "queries": ["q6"],
         "scale_factor": 1, "connection_policy": "fresh", "statement_timeout_ms": 120000}
TRACE = {"input": INPUT, "requests": [], "settings": {}}


class GCPPostgresTests(unittest.TestCase):
    def test_workloads_match_aws_study(self):
        tasks = gcp_driver.make_tasks("all", 100, backends=["gcp-pg-direct", "gcp-pg-function"],
                                      workloads=gcp_postgres.WORKLOADS)
        self.assertEqual(len(tasks), 18)
        # direct first on odd repetitions, reversed on even ones
        self.assertEqual([t["backend"] for t in tasks[:4]],
                         ["gcp-pg-direct", "gcp-pg-function", "gcp-pg-function", "gcp-pg-direct"])

    def test_burst8_has_eight_in_flight(self):
        burst8 = gcp_driver.workload_trace(TRACE, "burst8", 100)
        burst = gcp_driver.workload_trace(TRACE, "burst", 100)
        self.assertEqual(burst8["settings"]["max-in-flight"], 8)
        self.assertEqual(burst["settings"]["max-in-flight"], 2)
        self.assertEqual({r["at"] for r in burst8["requests"]}, {0})
        self.assertEqual(burst8["requests"], burst["requests"])

    def test_different_input_rejected(self):
        client = gcp_postgres.GCPPostgresFunctionClient(
            {"name": "f", "url": "https://f", "region": "europe-west1"}, INPUT)
        with self.assertRaises(ValueError):
            client.verify({}, {"input": {**INPUT, "namespace": "sebs_720_other"}})
        client.verify({}, TRACE)

    def test_bundle_contains_handler_package(self):
        driver = gcp_driver.Driver.__new__(gcp_driver.Driver)
        plan = {"pg_secret": "projects/p/secrets/s/versions/latest", "pg_function": {}}
        archive = tarfile.open(fileobj=io.BytesIO(driver.bundle(plan, TRACE, None)))
        names = set(archive.getnames())
        for name in ["driver_function/__init__.py", "driver_function/function.py", "driver_function/sql.py",
                     "comparison/traces/burst8-100.json", "evaluation/sql/gcp_postgres.py"]:
            self.assertIn(name, names)
        self.assertEqual(json.load(archive.extractfile("comparison/private-driver.json")), plan)

    def test_direct_client_runs_handler_and_hides_errors(self):
        with tempfile.TemporaryDirectory() as root:
            package = Path(root) / "driver_function"
            package.mkdir()
            (package / "__init__.py").write_text("")
            (package / "sql.py").write_text("class sql:\n    pass\n")
            (package / "function.py").write_text(
                "client = None\n"
                "def handler(event):\n"
                "    if event['queries'] == ['q1']:\n"
                "        raise RuntimeError('SQL request failed at connect (OperationalError); "
                "no query was retried')\n"
                "    return {'result': {'queries': {'q6': [[1.5]]}}, 'measurement': {'q6': {}}}\n")
            with patch.dict(os.environ), patch("sys.path", [root, *__import__("sys").path]):
                client = gcp_postgres.GCPDirectPostgresClient("projects/p/secrets/s/versions/latest", INPUT, root)
                self.assertEqual(json.loads(os.environ["SEBS_SQL_CONFIG"])["gcp_secret"],
                                 "projects/p/secrets/s/versions/latest")
                good = client.invoke("q6")
                bad = client.invoke("q1")
        self.assertFalse(good.stats.failure)
        self.assertEqual(good.output["result"], {"queries": {"q6": [[1.5]]}})
        self.assertTrue(bad.stats.failure)
        self.assertEqual((bad.output["failure_stage"], bad.output["cause_type"]), ("connect", "OperationalError"))
        self.assertNotIn("result", bad.output)


if __name__ == "__main__":
    unittest.main()
