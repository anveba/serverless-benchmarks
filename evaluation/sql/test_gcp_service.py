"""Offline checks of the GCP always-on DuckDB backend."""
import subprocess
import unittest
from unittest.mock import Mock, patch

from evaluation.sql import gcp_driver, gcp_service
from evaluation.sql.service import QueryService

INPUT = {"bucket": {"bucket": "bucket-1"}, "scale_factor": 1, "tables": {"lineitem": ["input/part-0.parquet"]}}


class GCPServiceTests(unittest.TestCase):
    def test_gcs_uses_vm_token_and_gs_paths(self):
        service = QueryService({"input": INPUT}, storage="gcs")
        con = Mock()
        con.execute.return_value.fetchall.return_value = [[1.0]]
        context = Mock(__enter__=Mock(return_value=con), __exit__=Mock(return_value=False))
        with patch("evaluation.sql.service.duckdb.connect", return_value=context), \
                patch("evaluation.sql.service.gcs_token", return_value="token-1"):
            service.execute("q6")
        sql = [call.args[0] for call in con.execute.call_args_list]
        self.assertIn("BEARER_TOKEN 'token-1'", sql[0])
        self.assertIn("gs://bucket-1/input/part-0.parquet", sql[1])

    def test_s3_remains_default(self):
        self.assertEqual(QueryService({"input": INPUT}).storage, "s3")

    def test_unknown_storage_rejected(self):
        with self.assertRaises(ValueError):
            QueryService({"input": INPUT}, storage="other")

    def test_startup_script_is_valid_and_small(self):
        script = gcp_service.startup_script({"input": INPUT})
        subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        self.assertLess(len(script.encode()), 256 * 1024)
        self.assertIn(gcp_service.SETTINGS, script)

    def test_three_backends_rotate(self):
        backends = ["gcp-vm", "gcp-function", "bigquery"]
        tasks = gcp_driver.make_tasks("all", 100, backends=backends)
        self.assertEqual(len(tasks), 24)
        self.assertEqual([task["backend"] for task in tasks[:9:3]], backends)

    def test_job_marks_end_before_deleting_driver_last(self):
        script = gcp_driver.job_script("run-1", [], "bucket-1", ["https://x/server", "https://x/driver"])
        subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        self.assertLess(script.index("finished-run-1"), script.index("x/server"))
        self.assertLess(script.index("x/server"), script.index("x/driver"))
        self.assertNotIn("DELETE", gcp_driver.job_script("run-1", [], "bucket-1"))


if __name__ == "__main__":
    unittest.main()
