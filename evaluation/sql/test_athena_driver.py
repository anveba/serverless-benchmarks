"""Offline checks of the in-region AWS driver."""
import subprocess
import unittest

from evaluation.sql import athena_driver


class DriverTests(unittest.TestCase):
    def test_backends_alternate(self):
        tasks = athena_driver.make_tasks(["moderate"], backends=["ec2", "lambda"])
        self.assertEqual([t["backend"] for t in tasks], ["ec2", "lambda", "lambda", "ec2", "ec2", "lambda"])

    def test_scripts_parse(self):
        for script in (athena_driver.server_data("eu-north-1", "b", "p/", "d", "t"),
                       athena_driver.user_data("eu-north-1", "b", "p/", "d")):
            subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        compile(athena_driver.JOB, "job.py", "exec")

    def test_server_matches_original_service(self):
        script = athena_driver.server_data("eu-north-1", "b", "p/", "d", "t")
        self.assertIn("--workers 2 --threads 2 --memory-limit 1536MB", script)
        self.assertIn("duckdb==2.0.0", script)


if __name__ == "__main__":
    unittest.main()
