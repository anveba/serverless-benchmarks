"""Offline tests for the GCP PostgreSQL backend; no cloud requests are made."""
import ast
import base64
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from sebs.storage import gcp_postgresql_bootstrap as bootstrap
from sebs.storage.gcp_postgresql import GCPPostgreSQL
from sebs.storage.sql_config import PostgreSQLConfig

ROOT = Path(__file__).resolve().parent.parent


def config(folder, **overrides):
    values = {
        "provider": "gcp",
        "state_dir": str(folder),
        "project": "test-project",
        "region": "europe-west1",
        "zone": "europe-west1-b",
        "memory_mb": 6144,
        "storage_id": "0123456789ab",
    }
    return PostgreSQLConfig.deserialize({**values, **overrides})


class Response:
    def __init__(self, status=200, body=None, raw=b""):
        self.status_code, self.ok = status, status < 400
        self.content = json.dumps(body).encode() if body is not None else raw
        self.text = self.content.decode(errors="replace")

    def json(self):
        return json.loads(self.content)


class FakeGCP:
    """Records requests; answers the calls the backend makes during provisioning."""

    def __init__(self, instance=None):
        self.calls, self.instance, self.policies, self.objects = [], instance, {}, {}

    def request(self, method, url, timeout=None, json=None, data=None, headers=None):
        self.calls.append((method, url, json))
        path = url.split("?")[0]
        if "/machineTypes/" in path:
            return Response(body={"memoryMb": 8192, "guestCpus": 2})
        if path.endswith("/instances/sebs-pg-0123456789ab") and method == "GET":
            return Response(body=self.instance) if self.instance else Response(404)
        if path.endswith(("/iam", ":getIamPolicy")) and method == "GET":
            return Response(body=self.policies.get(path, {}))
        if path.endswith("/iam") and method == "PUT":
            self.policies[path] = json
            return Response(body=json)
        if path.endswith(":setIamPolicy"):
            self.policies[path.replace(":setIamPolicy", ":getIamPolicy")] = json["policy"]
            return Response(body=json["policy"])
        if "/upload/" in path:
            self.objects[url.split("name=")[1]] = data
            return Response(body={})
        if "/operations/" in path:
            return Response(body={"status": "DONE", "selfLink": url})
        if method in ("POST", "DELETE") and "compute.googleapis.com" in path:
            return Response(body={"status": "RUNNING", "selfLink": path + "/operations/1"})
        return Response(body={})

    def urls(self, method):
        return [url for m, url, _ in self.calls if m == method]

    def body(self, method, fragment):
        return next(body for m, url, body in self.calls if m == method and fragment in url)


class ConfigTests(unittest.TestCase):
    def test_gcp_requires_project_and_matching_zone(self):
        with tempfile.TemporaryDirectory() as folder:
            self.assertEqual(config(folder).zone, "europe-west1-b")
            with self.assertRaisesRegex(ValueError, "project"):
                config(folder, project="")
            with self.assertRaisesRegex(ValueError, "contain its zone"):
                config(folder, zone="us-central1-a")


class BootstrapTests(unittest.TestCase):
    def test_script_syntax_and_embedded_python(self):
        script = bootstrap.startup_script()
        result = subprocess.run(["bash", "-n"], input=script, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        for source in (bootstrap.HELPER, bootstrap.AGENT, bootstrap.SETUP):
            ast.parse(source)
        self.assertNotIn("PASSWORD=", script.split("SEBS_SETUP")[0])

    def test_bootstrap_is_skipped_after_completion(self):
        script = bootstrap.startup_script()
        self.assertLess(script.index("bootstrap.complete; then exit 0"), script.index("apt-get"))


class BackendTests(unittest.TestCase):
    def backend(self, folder, fake):
        return GCPPostgreSQL(config(folder), session=fake)

    def test_provisioning_scopes_access_and_embeds_no_secret(self):
        with tempfile.TemporaryDirectory() as folder:
            fake = FakeGCP()
            backend = self.backend(folder, fake)
            backend.provision()
            names = backend.names
            firewall = fake.body("POST", "/global/firewalls")
            self.assertEqual(firewall["sourceTags"], [names["client_tag"]])
            self.assertEqual(firewall["targetTags"], [names["db_tag"]])
            self.assertEqual(firewall["allowed"], [{"IPProtocol": "tcp", "ports": ["5432"]}])
            self.assertNotIn("sourceRanges", firewall)
            secret_policy = fake.policies[
                f"https://secretmanager.googleapis.com/v1/{backend.secret_name}:getIamPolicy"
            ]
            roles = {b["role"]: b["members"] for b in secret_policy["bindings"]}
            self.assertEqual(
                roles["roles/secretmanager.secretAccessor"],
                ["serviceAccount:" + names["fn_account"]],
            )
            self.assertEqual(
                roles["roles/secretmanager.secretVersionAdder"],
                ["serviceAccount:" + names["db_account"]],
            )
            vm = fake.body("POST", "/instances?requestId=")
            metadata = {item["key"]: item["value"] for item in vm["metadata"]["items"]}
            self.assertEqual(metadata["block-project-ssh-keys"], "TRUE")
            self.assertEqual(vm["tags"]["items"], [names["db_tag"]])
            self.assertEqual(vm["serviceAccounts"][0]["email"], names["db_account"])
            self.assertFalse(
                any(
                    "password" in value.lower() and "=" in value
                    for key, value in metadata.items()
                    if key != "startup-script"
                )
            )

    def test_reused_request_id_still_creates_the_vm(self):
        with tempfile.TemporaryDirectory() as folder:
            fake = FakeGCP()
            backend = self.backend(folder, fake)
            created = []
            original = fake.request

            def request(method, url, **kwargs):
                # the first insert returns an earlier, finished request; the second creates the VM
                if method == "POST" and "/instances?requestId=" in url:
                    created.append(url.split("requestId=")[1])
                    if len(created) == 2:
                        fake.instance = {"status": "PROVISIONING"}
                return original(method, url, **kwargs)

            fake.request = request
            backend.provision()
            self.assertEqual(len(created), 2)
            self.assertNotEqual(created[0], created[1])

    def test_removal_clears_local_state(self):
        with tempfile.TemporaryDirectory() as folder:
            backend = self.backend(folder, FakeGCP())
            for name in ("gcp.json", "datasets/sebs_x.json", "commands/load.json"):
                (Path(folder) / name).parent.mkdir(parents=True, exist_ok=True)
                (Path(folder) / name).write_text("{}")
            backend.remove(delete_data=True)
            for name in ("gcp.json", "datasets", "commands"):
                self.assertFalse((Path(folder) / name).exists())

    def test_existing_vm_is_not_created_again(self):
        with tempfile.TemporaryDirectory() as folder:
            fake = FakeGCP(instance={"status": "RUNNING"})
            self.backend(folder, fake).provision()
            self.assertFalse([url for url in fake.urls("POST") if "/instances" in url])

    def test_runtime_settings(self):
        with tempfile.TemporaryDirectory() as folder:
            backend = self.backend(folder, FakeGCP())
            with self.assertRaisesRegex(RuntimeError, "not ready"):
                backend.envs()
            backend.config.instance_id = backend.names["vm"]
            runtime = json.loads(backend.envs()["SEBS_SQL_CONFIG"])
            self.assertEqual(
                runtime,
                {"type": "postgresql", "gcp_secret": backend.secret_name + "/versions/latest"},
            )
            options = backend.function_options()
            self.assertEqual(options["tags"], [backend.names["client_tag"]])
            self.assertTrue(
                options["subnetwork"].endswith("/regions/europe-west1/subnetworks/default")
            )

    def test_unsent_command_is_not_resubmitted(self):
        with tempfile.TemporaryDirectory() as folder:
            backend = self.backend(folder, FakeGCP())
            path = Path(folder) / "commands" / "load-x.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps({"id": "load-x", "sent": False}))
            with self.assertRaisesRegex(RuntimeError, "outcome unknown"):
                backend.command("load-x", "true")

    def test_command_requested_through_metadata(self):
        with tempfile.TemporaryDirectory() as folder:
            fake = FakeGCP(
                instance={
                    "status": "RUNNING",
                    "metadata": {
                        "fingerprint": "abc",
                        "items": [{"key": "sebs-bucket", "value": "b"}],
                    },
                }
            )
            backend = self.backend(folder, fake)
            result = {"status": "Success", "stdout": "done", "stderr": ""}
            with patch.object(backend, "object_exists", return_value=True), patch.object(
                backend, "download", return_value=json.dumps(result).encode()
            ):
                self.assertEqual(backend.command("op-1", "echo done"), "done")
            body = fake.body("POST", "/setMetadata")
            self.assertEqual(body["fingerprint"], "abc")
            command = json.loads(
                next(i["value"] for i in body["items"] if i["key"] == "sebs-command")
            )
            self.assertEqual(command["object"], "commands/op-1.sh")
            self.assertIn("commands%2Fop-1.sh", fake.objects)

    def test_remove_requires_explicit_deletion_and_no_functions(self):
        with tempfile.TemporaryDirectory() as folder:
            fake = FakeGCP()
            backend = self.backend(folder, fake)
            with self.assertRaisesRegex(ValueError, "--delete-data"):
                backend.remove()
            self.assertIn("vm", backend.remove(dry_run=True))
            self.assertFalse(fake.urls("DELETE"))
            account = backend.names["fn_account"]
            fake.request = Mock(
                return_value=Response(
                    body={
                        "functions": [
                            {"name": "x/f", "serviceConfig": {"serviceAccountEmail": account}}
                        ]
                    }
                )
            )
            with self.assertRaisesRegex(RuntimeError, "Remove SQL functions"):
                backend.remove(delete_data=True)


class WrapperTests(unittest.TestCase):
    def test_gcp_secret_from_metadata_token(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "sql_wrapper_gcp", ROOT / "benchmarks/wrappers/common/python/sql.py"
        )
        wrapper = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(wrapper)
        reader = {
            "host": "10.0.0.2",
            "port": 5432,
            "dbname": "sebs",
            "user": "sebs_reader",
            "password": "p",
            "ca_pem": "CERT",
        }
        responses = [
            io.BytesIO(json.dumps({"access_token": "t"}).encode()),
            io.BytesIO(
                json.dumps(
                    {"payload": {"data": base64.b64encode(json.dumps(reader).encode()).decode()}}
                ).encode()
            ),
        ]
        config = {"type": "postgresql", "gcp_secret": "projects/p/secrets/s/versions/latest"}
        with patch.dict(os.environ, {"SEBS_SQL_CONFIG": json.dumps(config)}), patch(
            "urllib.request.urlopen", side_effect=responses
        ) as urlopen:
            settings, cached = wrapper.sql().credentials()
        self.assertFalse(cached)
        self.assertEqual((settings["host"], settings["sslmode"]), ("10.0.0.2", "verify-full"))
        secret_request = urlopen.call_args_list[1].args[0]
        self.assertTrue(
            secret_request.full_url.endswith("/projects/p/secrets/s/versions/latest:access")
        )
        self.assertEqual(secret_request.get_header("Authorization"), "Bearer t")


class DeploymentTests(unittest.TestCase):
    def strategy(self):
        from sebs.gcp.gcp import CloudFunctionGen2Strategy

        with patch("sebs.gcp.gcp.build"):
            strategy = CloudFunctionGen2Strategy(Mock(), Mock())
        gen2 = strategy.config.deployment_config.function_gen2_config
        gen2.min_instances, gen2.max_instances, gen2.vcpus, gen2.gcp_concurrency = 0, 20, 1, 1
        return strategy

    def test_gen2_service_config_uses_direct_vpc_only_with_sql_storage(self):
        strategy = self.strategy()
        function_config = Mock(memory=512, timeout=300)
        plain = strategy._service_config(function_config, {})
        self.assertNotIn("directVpcNetworkInterface", plain)
        strategy.sql_options = {
            "service_account": "fn@p.iam.gserviceaccount.com",
            "network": "projects/p/global/networks/default",
            "subnetwork": "projects/p/regions/r/subnetworks/default",
            "tags": ["sebs-pg-client-x"],
            "region": "r",
        }
        private = strategy._service_config(function_config, {})
        self.assertEqual(private["serviceAccountEmail"], "fn@p.iam.gserviceaccount.com")
        self.assertEqual(private["directVpcNetworkInterface"][0]["tags"], ["sebs-pg-client-x"])
        self.assertEqual(private["directVpcEgress"], "VPC_EGRESS_PRIVATE_RANGES_ONLY")

    def test_sql_storage_rejects_other_deployment_types_and_regions(self):
        from sebs.gcp.gcp import GCP
        from sebs.gcp.function import FunctionDeploymentType

        gcp = GCP.__new__(GCP)
        gcp._config = Mock(region="europe-west1")
        options = {"network": "n", "region": "europe-west1"}
        gcp._system_resources = Mock()
        gcp._system_resources.get_sql_storage.return_value.function_options.return_value = options
        package = Mock(uses_sql=True)
        with patch.object(
            GCP, "system_resources", new=gcp._system_resources, create=True
        ), patch.object(GCP, "config", new=gcp._config, create=True):
            with self.assertRaisesRegex(RuntimeError, "function-gen2"):
                gcp._attach_sql_options(Mock(), FunctionDeploymentType.CONTAINER, package)
            options["region"] = "us-central1"
            with self.assertRaisesRegex(RuntimeError, "same region"):
                gcp._attach_sql_options(Mock(), FunctionDeploymentType.FUNCTION_GEN2, package)


if __name__ == "__main__":
    unittest.main()
