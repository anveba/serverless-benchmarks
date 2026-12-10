# Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
"""Azure Function implementation for SeBS benchmarking.

The AzureFunction class extends the base Function class and adds
one Azure-specific property: storage account associated with this function.
"""

from typing import Optional

from sebs.azure.config import AzureResources, FlexConsumptionConfig
from sebs.faas.function import Function, FunctionConfig


class AzureFunction(Function):
    """Azure Function implementation.

    Attributes:
        function_storage: Azure Storage account used for function code storage
        flex_config: Optional Flex Consumption scaling configuration applied to the function
    """

    def __init__(
        self,
        name: str,
        benchmark: str,
        code_hash: str,
        function_storage: AzureResources.Storage,
        cfg: FunctionConfig,
        flex_config: Optional[FlexConsumptionConfig] = None,
    ) -> None:
        """Initialize Azure Function.

        Args:
            name: Name of the Azure Function
            benchmark: Name of the benchmark this function implements
            code_hash: Hash of the function code for caching
            function_storage: Azure Storage account for function code
            cfg: Function configuration with memory, timeout, etc.
            flex_config: Optional Flex Consumption scaling settings applied to this function
        """
        super().__init__(benchmark, name, code_hash, cfg)
        self.function_storage = function_storage
        self.flex_config = flex_config

    def serialize(self) -> dict:
        """Serialize function to dictionary.

        Returns:
            Dictionary containing function data including Azure-specific storage.
        """
        out = {
            **super().serialize(),
            "function_storage": self.function_storage.serialize(),
        }
        if self.flex_config is not None:
            out["flex_config"] = self.flex_config.serialize()
        return out

    @staticmethod
    def deserialize(cached_config: dict) -> Function:
        """Deserialize function from cached configuration.

        Recreates an AzureFunction instance from cached data including
        function configuration, storage account, and triggers.

        Args:
            cached_config: Dictionary containing cached function data

        Returns:
            AzureFunction instance with restored configuration.

        Raises:
            AssertionError: If unknown trigger type is encountered.
        """
        cfg = FunctionConfig.deserialize(cached_config["config"])
        flex_cfg = (
            FlexConsumptionConfig.deserialize(cached_config["flex_config"])
            if "flex_config" in cached_config and cached_config["flex_config"] is not None
            else None
        )
        ret = AzureFunction(
            cached_config["name"],
            cached_config["benchmark"],
            cached_config["hash"],
            AzureResources.Storage.deserialize(cached_config["function_storage"]),
            cfg,
            flex_config=flex_cfg,
        )
        from sebs.azure.triggers import HTTPTrigger

        for trigger in cached_config["triggers"]:
            trigger_type = {"HTTP": HTTPTrigger}.get(trigger["type"])
            assert trigger_type, "Unknown trigger type {}".format(trigger["type"])
            ret.add_trigger(trigger_type.deserialize(trigger))
        return ret
