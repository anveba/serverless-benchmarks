# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""A minimal MCP benchmark packaged as SeBS lays it out on AWS and GCP, for real-SDK tests."""

import importlib.util
import os
import shutil

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WRAPPERS = os.path.join(ROOT, "benchmarks", "wrappers")
FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")
HAS_MCP = importlib.util.find_spec("mcp") is not None


def package(platform: str, directory: str):
    """Lay out a fixture MCP benchmark as `package_code` does on AWS and GCP."""
    function_dir = os.path.join(directory, "function")
    os.makedirs(function_dir)
    open(os.path.join(function_dir, "__init__.py"), "w").close()
    shutil.copy2(
        os.path.join(FIXTURES, "echo_server.py"),
        os.path.join(function_dir, "mcp_server.py"),
    )
    shutil.copy2(
        os.path.join(FIXTURES, "echo_function.py"),
        os.path.join(function_dir, "function.py"),
    )
    shutil.copy2(
        os.path.join(WRAPPERS, "mcp", "python", "mcp_sdk_bridge.py"),
        os.path.join(function_dir, "mcp_sdk_bridge.py"),
    )
    shutil.copy2(
        os.path.join(WRAPPERS, platform, "python", "handler.py"),
        os.path.join(function_dir, "sebs_handler.py"),
    )
    shutil.copy2(
        os.path.join(WRAPPERS, "mcp", "python", platform, "handler.py"),
        os.path.join(directory, "handler.py"),
    )
