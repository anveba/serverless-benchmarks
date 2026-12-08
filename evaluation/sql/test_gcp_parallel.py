"""Offline checks of the GCP distributed SQL study."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from evaluation.sql import gcp_parallel, gcp_parallel_worker


class ParallelTests(unittest.TestCase):
    def test_startup_scripts_parse(self):
        for machine, driver in (("n2-standard-2", False), ("n2-standard-16", False), ("n2-standard-2", True)):
            script = gcp_parallel.startup_script("bucket-1", "gcp-parallel/abc/", gcp_parallel.services_for(machine), driver)
            subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        big = gcp_parallel.startup_script("b", "p/", gcp_parallel.services_for("n2-standard-32"))
        self.assertIn("MemoryMax=3008M", big)
        self.assertIn("MemoryMax=24064M", big)
        self.assertIn("--memory-limit-mb 12288", big)

    def test_plans_run_standalone(self):
        """The driver VM imports plans.py with the standard library only."""
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "plans.py").write_text(gcp_parallel.plans_source())
            code = ("import plans\n"
                    "calls=[]\n"
                    "def stage(name,tasks,limit):\n"
                    "    calls.append((name,len(tasks)))\n"
                    "    return [{'result':{'key':'k'}} for _ in tasks] if name!='final' else [{'result':{'rows':[[1.0]]}}]\n"
                    "rows=plans.parallel_query('q6',{'lineitem':['a','b','c']},2,'p',stage)\n"
                    "assert rows==[[1.0]] and calls==[('partial',2),('final',1)], calls\n"
                    "assert plans.rows_match([[1.0]],[['1.00']])\n")
            subprocess.run([sys.executable, "-c", code], cwd=folder, check=True)

    def test_worker_events(self):
        config = {"input": {"bucket": {"bucket": "b", "output": "o"}, "tables": {}}}
        whole = gcp_parallel_worker.build_event(config, {"query": "q6"}, 4, 12288)
        self.assertEqual((whole["queries"], whole["threads"], whole["memory_limit_mb"]), (["q6"], 4, 12288))
        stage = gcp_parallel_worker.build_event(
            config, {"stage": "q6.partial", "inputs": {"lineitem": ["k"]}, "output": {"type": "object", "prefix": "p"}}, 2, 1536)
        self.assertEqual(stage["operation"], "stage")
        with self.assertRaises(ValueError):
            gcp_parallel_worker.build_event(config, {"query": "q6", "extra": 1}, 2, 1536)


if __name__ == "__main__":
    unittest.main()
