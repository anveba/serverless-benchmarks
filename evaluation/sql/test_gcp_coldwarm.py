"""Offline checks of the GCP cold vs warm study."""
import subprocess
import unittest
from unittest.mock import Mock

from evaluation.sql import gcp_coldwarm, gcp_driver
from sebs.faas.function import ExecutionResult


def result(cold, failure=False, rows=((1.0,),)):
    r = ExecutionResult()
    r.times.client = 2_500_000
    r.stats.cold_start, r.stats.failure = cold, failure
    r.output = {"result": {"queries": {"q6": [list(row) for row in rows]}},
                "measurement": {"queries": {"q6": {"query_time": 1_200_000}}},
                "provider_metrics": {"handler_s": 1.4},
                "execution_environment": {"container_id": "c1", "is_cold": cold}}
    return r


class ColdWarmTests(unittest.TestCase):
    def test_job_runs_coldwarm_module(self):
        tasks = [{"id": "coldwarm/run-1/gcp-function", "backend": "gcp-coldwarm", "workload": "coldwarm", "count": 10}]
        script = gcp_driver.job_script("run-1", tasks, "bucket-1")
        subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        self.assertIn("evaluation.sql.gcp_coldwarm", script)
        self.assertIn("--rounds 10", script)

    def test_sample_records_times_and_validation(self):
        client = Mock(invoke=Mock(return_value=result(True)))
        validator = Mock(validate_output=Mock(return_value=None))
        trace = {"input": {"scale_factor": 1}}
        record = gcp_coldwarm.sample(client, validator, trace, "q6", "cold", 1, 0)
        self.assertEqual((record["client_s"], record["handler_s"], record["query_s"]), (2.5, 1.4, 1.2))
        self.assertTrue(record["valid"] and record["is_cold"])

    def test_idle_study_calls_each_function_per_cycle(self):
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        calls = []
        fake = lambda state, payload: Mock(invoke=Mock(side_effect=lambda q: calls.append(state["name"]) or result(True)))
        validator = Mock(validate_output=Mock(return_value=None))
        with tempfile.TemporaryDirectory() as folder, patch.object(gcp_coldwarm, "GCPFunctionClient", fake):
            samples = gcp_coldwarm.idle_study({"q6": {"name": "f6"}, "q1": {"name": "f1"}}, {"input": {"scale_factor": 1}},
                                              validator, 0, 2, Path(folder) / "idle.json", lambda text: None)
            self.assertTrue((Path(folder) / "idle.json").exists())
        self.assertEqual(len(samples), 12)
        self.assertEqual([s["start"] for s in samples[:3]], ["idle", "warm-after-idle", "warm-after-idle"])
        self.assertEqual(calls[:3], ["f6", "f6", "f6"])

    def test_failed_call_is_invalid_without_validating(self):
        validator = Mock()
        valid, error = gcp_coldwarm.check(validator, {"input": {"scale_factor": 1}}, "q6", result(False, True))
        self.assertFalse(valid)
        validator.validate_output.assert_not_called()


if __name__ == "__main__":
    unittest.main()
