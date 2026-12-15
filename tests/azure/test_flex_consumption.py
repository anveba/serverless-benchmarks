# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
from __future__ import annotations

import json
import os
import tempfile
import unittest
import uuid
from typing import TYPE_CHECKING, cast

import sebs
from sebs.faas.function import Trigger

if TYPE_CHECKING:
    import sebs.azure


class AzureFlexConsumption(unittest.TestCase):
    """Integration tests for Azure Functions Flex Consumption deployments.

    Tests Flex Consumption function creation, zip deployment, HTTP invocation,
    scale/memory reconfiguration, caching, and cleanup against live Azure.
    Requires Azure service principal credentials (AZURE_SECRET_APPLICATION_ID,
    AZURE_SECRET_TENANT, AZURE_SECRET_PASSWORD).
    """

    BENCHMARK_NAME = "110.dynamic-html"
    # Azure storage account names are `storage<prefix><8-char-uuid>` (max 24 chars),
    # leaving at most 9 alphanumeric chars for the per-run prefix.
    RESOURCE_PREFIX = "fc"

    BASE_CONFIG = {
        "deployment": {
            "name": "azure",
            "azure": {
                "region": os.environ.get("SEBS_AZURE_REGION", "swedencentral"),
                "plan": "flex-consumption",
                "flex-consumption": {
                    "maximum-instance-count": 40,
                    "always-ready-instances": 0,
                    "per-instance-concurrency": 1,
                },
            },
        },
        "experiments": {
            "deployment": "azure",
            "runtime": {"language": "python", "version": "3.11"},
            "update_code": False,
            "update_storage": False,
            "download_results": False,
            "architecture": "x64",
            "system_variant": "package",
        },
    }

    @classmethod
    def setUpClass(cls):
        cls.tmp_dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp_dir.cleanup)

        cls.resource_prefix = f"{cls.RESOURCE_PREFIX}{uuid.uuid4().hex[:6]}"
        cls.client = sebs.SeBS(cls.tmp_dir.name, cls.tmp_dir.name)
        cls.deployment_client = cast(
            "sebs.azure.Azure", cls.client.get_deployment(cls.BASE_CONFIG)
        )
        cls.addClassCleanup(cls._cleanup_deployment)

        cls.deployment_client.initialize(resource_prefix=cls.resource_prefix)

        cls.experiment_config = cls.client.get_experiment_config(cls.BASE_CONFIG["experiments"])
        cls.benchmark = cls.client.get_benchmark(
            cls.BENCHMARK_NAME, cls.deployment_client, cls.experiment_config
        )
        cls.bench_input = cls.benchmark.prepare_input(
            system_resources=cls.deployment_client.system_resources, size="test"
        )

    @classmethod
    def _cleanup_deployment(cls):
        if not hasattr(cls, "deployment_client"):
            return
        try:
            resources = cls.deployment_client.config.resources
            if (
                resources.has_resources_id
                and resources.resources_id.startswith(cls.resource_prefix)
                and getattr(resources, "_resource_group", None)
            ):
                resources.delete_resource_group(
                    cls.deployment_client.cli_instance,
                    resources._resource_group,
                    wait=False,
                )
        finally:
            cls.deployment_client.shutdown()

    def _get_function(self, suffix: str) -> sebs.azure.AzureFunction:
        """Create/get a function with the given suffix appended to the default name."""
        name = "{}-{}".format(self.deployment_client.default_function_name(self.benchmark), suffix)
        return cast(
            "sebs.azure.AzureFunction", self.deployment_client.get_function(self.benchmark, name)
        )

    def _invoke_sync(self, func: sebs.azure.AzureFunction, func_input: dict):
        """Invoke function via HTTP trigger and verify response."""
        triggers = func.triggers(Trigger.TriggerType.HTTP)
        self.assertGreater(len(triggers), 0, "No HTTP triggers found on function")
        ret = triggers[0].sync_invoke(func_input)
        self.assertFalse(ret.stats.failure)
        self.assertTrue(ret.request_id)
        self.assertGreater(ret.times.client, ret.times.benchmark)

    def _scale_config(self, func_name: str) -> dict:
        """Fetch live Flex Consumption scale config via Azure CLI."""
        rg = self.deployment_client.config.resources.resource_group(
            self.deployment_client.cli_instance
        )
        raw = self.deployment_client.cli_instance.execute(
            f"az functionapp scale config show --name {func_name} --resource-group {rg}"
        )
        return json.loads(raw.decode("utf-8"))

    # ------------------------------------------------------------------
    # Tests
    # ------------------------------------------------------------------

    def test_create_and_invoke_flex_consumption_python(self):
        """Test Flex Consumption creation, zip deployment, and HTTP invocation."""
        func = self._get_function("flex")
        triggers = func.triggers(Trigger.TriggerType.HTTP)
        self.assertGreater(len(triggers), 0)
        self.assertTrue(triggers[0].url.startswith("https://"))

        # 110.dynamic-html requests 128 MB -> snaps to minimum Flex tier (512 MB)
        self.assertEqual(func.config.memory, 512)
        scale = self._scale_config(func.name)
        self.assertEqual(scale["instanceMemoryMB"], 512)
        self.assertEqual(scale["maximumInstanceCount"], 40)
        self.assertEqual(scale["triggers"]["http"]["perInstanceConcurrency"], 1)

        self._invoke_sync(func, self.bench_input)

    def test_update_flex_consumption_memory(self):
        """Test updating Flex Consumption memory and scale settings via get_function."""
        func = self._get_function("flex")
        original_memory = self.benchmark.benchmark_config.memory
        flex = self.deployment_client.config.flex_consumption
        original_max = flex.maximum_instance_count
        original_conc = flex.per_instance_concurrency
        original_ready = flex.always_ready_instances
        try:
            self.benchmark.benchmark_config.memory = 2048
            flex.maximum_instance_count = 60
            flex.per_instance_concurrency = 2
            flex.always_ready_instances = 1
            # Re-fetching through get_function exercises is_configuration_changed()
            func = self._get_function("flex")
            self.assertEqual(func.config.memory, 2048)

            scale = self._scale_config(func.name)
            self.assertEqual(scale["instanceMemoryMB"], 2048)
            self.assertEqual(scale["maximumInstanceCount"], 60)
            self.assertEqual(scale["triggers"]["http"]["perInstanceConcurrency"], 2)
            always_ready = scale.get("alwaysReady") or []
            self.assertTrue(
                any(
                    entry.get("name") == "http" and entry.get("instanceCount") == 1
                    for entry in always_ready
                )
            )

            # Reset always_ready_instances back to 0 and verify http entry is removed
            flex.always_ready_instances = 0
            func = self._get_function("flex")
            scale_after = self._scale_config(func.name)
            always_ready_after = scale_after.get("alwaysReady") or []
            self.assertFalse(any(entry.get("name") == "http" for entry in always_ready_after))

            self._invoke_sync(func, self.bench_input)
        finally:
            self.benchmark.benchmark_config.memory = original_memory
            flex.maximum_instance_count = original_max
            flex.per_instance_concurrency = original_conc
            flex.always_ready_instances = original_ready

    def test_flex_consumption_caching(self):
        """Test that Flex Consumption functions and HTTP triggers are cached and reused."""
        func1 = self._get_function("flex")
        first_url = func1.triggers(Trigger.TriggerType.HTTP)[0].url

        func2 = self._get_function("flex")
        second_url = func2.triggers(Trigger.TriggerType.HTTP)[0].url

        self.assertEqual(first_url, second_url)


class AzureFlexConsumptionUnitTests(unittest.TestCase):
    """Offline unit tests for Flex Consumption config merging and scale reset logic."""

    _FAKE_ENV = {
        "AZURE_SECRET_APPLICATION_ID": "test-app",
        "AZURE_SECRET_TENANT": "test-tenant",
        "AZURE_SECRET_PASSWORD": "test-password",
    }

    def test_empty_flex_consumption_dict_resets_cached_settings(self):
        """Explicit `"flex-consumption": {}` persists default reset in real Cache across reloads."""
        from unittest.mock import patch

        from sebs.azure.config import AzureConfig, FlexConsumptionConfig
        from sebs.cache import Cache
        from sebs.utils import LoggingHandlers

        with tempfile.TemporaryDirectory() as cache_dir, patch.dict(os.environ, self._FAKE_ENV):
            handlers = LoggingHandlers()
            cache1 = Cache(cache_dir, handlers)
            initial_cfg = {
                "region": "swedencentral",
                "plan": "flex-consumption",
                "flex-consumption": {
                    "maximum-instance-count": 80,
                    "always-ready-instances": 2,
                    "per-instance-concurrency": 4,
                },
            }
            cfg1 = cast(AzureConfig, AzureConfig.deserialize(initial_cfg, cache1, handlers))
            cfg1.resources._resource_group = "rg-test"
            cfg1.update_cache(cache1)
            cache1.shutdown()

            # Reset with explicit empty dict and persist to disk.
            cache2 = Cache(cache_dir, handlers)
            reset_cfg = {
                "region": "swedencentral",
                "plan": "flex-consumption",
                "flex-consumption": {},
            }
            cfg2 = cast(AzureConfig, AzureConfig.deserialize(reset_cfg, cache2, handlers))
            self.assertEqual(cfg2.flex_consumption, FlexConsumptionConfig())
            cache2.shutdown()

            # Reloading with Flex omitted must keep the reset (concurrency=None), not restore 4.
            cache3 = Cache(cache_dir, handlers)
            omitted_cfg = {"region": "swedencentral", "plan": "flex-consumption"}
            cfg3 = cast(AzureConfig, AzureConfig.deserialize(omitted_cfg, cache3, handlers))
            self.assertEqual(cfg3.flex_consumption, FlexConsumptionConfig())
            self.assertIsNone(cfg3.flex_consumption.per_instance_concurrency)
            cache3.shutdown()

    def test_initialize_respects_explicit_empty_flex_consumption_dict(self):
        """Explicit `"flex-consumption": {}` in initialize uses defaults over flat keys."""
        from unittest.mock import MagicMock

        from sebs.azure.config import AzureConfig, FlexConsumptionConfig

        cfg = AzureConfig(MagicMock(), MagicMock())
        AzureConfig.initialize(
            cfg,
            {
                "region": "swedencentral",
                "plan": "flex-consumption",
                "flex-consumption": {},
                "always-ready-instances": 3,
            },
        )
        self.assertEqual(cfg.flex_consumption, FlexConsumptionConfig())

    def test_omitted_flex_consumption_preserves_cached_settings(self):
        """Omitting Flex keys preserves cached Flex scaling settings."""
        from unittest.mock import MagicMock, patch

        from sebs.azure.config import AzureConfig, FlexConsumptionConfig
        from sebs.utils import LoggingHandlers

        cached_azure = {
            "region": "swedencentral",
            "plan": "flex-consumption",
            "flex-consumption": {
                "maximum-instance-count": 80,
                "always-ready-instances": 2,
                "per-instance-concurrency": 4,
            },
            "credentials": {},
            "resources": {},
        }
        cache = MagicMock()
        cache.get_config.side_effect = lambda key: cached_azure if key == "azure" else None

        user_cfg = {"region": "swedencentral", "plan": "flex-consumption"}
        with patch.dict(os.environ, self._FAKE_ENV):
            cfg = cast(AzureConfig, AzureConfig.deserialize(user_cfg, cache, LoggingHandlers()))
        self.assertEqual(
            cfg.flex_consumption,
            FlexConsumptionConfig(
                maximum_instance_count=80,
                always_ready_instances=2,
                per_instance_concurrency=4,
            ),
        )
        flex_updates = [
            c
            for c in cache.update_config.call_args_list
            if c.kwargs.get("keys") == ["azure", "flex-consumption"]
        ]
        self.assertEqual(flex_updates, [])

    def test_apply_flex_scale_config_clears_concurrency_when_reset_to_none(self):
        """Resetting per_instance_concurrency to None removes HTTP override and threadpool env."""
        from unittest.mock import MagicMock

        from sebs.azure.azure import Azure
        from sebs.azure.config import FlexConsumptionConfig
        from sebs.sebs_types import Language

        azure_inst = object.__new__(Azure)
        azure_inst._config = MagicMock()
        azure_inst._config.resources.resource_group.return_value = "rg-test"
        azure_inst._config.flex_consumption = FlexConsumptionConfig(
            maximum_instance_count=40,
            always_ready_instances=0,
            per_instance_concurrency=None,
        )

        cmds = []

        def fake_execute(cmd: str) -> bytes:
            cmds.append(cmd)
            if cmd.startswith("az functionapp scale config set"):
                return json.dumps(
                    {
                        "alwaysReady": None,
                        "triggers": {"http": {"perInstanceConcurrency": 4}},
                    }
                ).encode("utf-8")
            if cmd.startswith("az functionapp config appsettings list"):
                return json.dumps(
                    [{"name": "PYTHON_THREADPOOL_THREAD_COUNT", "value": "4"}]
                ).encode("utf-8")
            return b"{}"

        azure_inst._system_resources = MagicMock()
        azure_inst._system_resources.cli_instance.execute.side_effect = fake_execute

        func = MagicMock()
        func.name = "fn-test"
        pkg = MagicMock()
        pkg.language = Language.PYTHON

        azure_inst._apply_flex_scale_config(func, pkg, 2048)

        self.assertTrue(
            any(
                "az resource update" in c
                and "--remove properties.functionAppConfig.scaleAndConcurrency.triggers.http" in c
                for c in cmds
            ),
            cmds,
        )
        delete_idx = next(
            i
            for i, c in enumerate(cmds)
            if "az functionapp config appsettings delete" in c
            and "--setting-names PYTHON_THREADPOOL_THREAD_COUNT" in c
        )
        remove_idx = next(i for i, c in enumerate(cmds) if "az resource update" in c)
        self.assertLess(delete_idx, remove_idx)

    def test_apply_flex_scale_config_skips_clears_without_http_override(self):
        """When no HTTP concurrency override is set, do not touch appsettings or triggers.http."""
        from unittest.mock import MagicMock

        from sebs.azure.azure import Azure
        from sebs.azure.config import FlexConsumptionConfig
        from sebs.sebs_types import Language

        azure_inst = object.__new__(Azure)
        azure_inst._config = MagicMock()
        azure_inst._config.resources.resource_group.return_value = "rg-test"
        azure_inst._config.flex_consumption = FlexConsumptionConfig(
            maximum_instance_count=40,
            always_ready_instances=0,
            per_instance_concurrency=None,
        )

        cmds = []

        def fake_execute(cmd: str) -> bytes:
            cmds.append(cmd)
            if cmd.startswith("az functionapp scale config set"):
                return json.dumps({"alwaysReady": None, "triggers": None}).encode("utf-8")
            return b"{}"

        azure_inst._system_resources = MagicMock()
        azure_inst._system_resources.cli_instance.execute.side_effect = fake_execute

        func = MagicMock()
        func.name = "fn-test"
        pkg = MagicMock()
        pkg.language = Language.PYTHON

        azure_inst._apply_flex_scale_config(func, pkg, 2048)

        self.assertFalse(any("az resource update" in c for c in cmds), cmds)
        self.assertFalse(any("appsettings" in c for c in cmds), cmds)


if __name__ == "__main__":
    unittest.main()
