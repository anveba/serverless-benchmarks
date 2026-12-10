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


HTTP_FIXTURE_SERVER = os.path.join(FIXTURES, "http_fixture_server.py")


def serve_aws_fixture(directory: str):
    """Package the fixture into `directory` and serve it; returns `(process, url)`."""
    import subprocess
    import sys

    package("aws", directory)
    err_path = os.path.join(directory, "fixture_stderr.log")
    env = dict(os.environ, SEBS_COLD_RUN_FILE=os.path.join(directory, "cold_run"))
    err_file = open(err_path, "w")
    try:
        proc = subprocess.Popen(
            [sys.executable, HTTP_FIXTURE_SERVER, directory],
            stdout=subprocess.PIPE,
            stderr=err_file,
            text=True,
            cwd=directory,
            env=env,
        )
    finally:
        err_file.close()
    assert proc.stdout is not None
    line = proc.stdout.readline().strip()
    proc.stdout.close()
    if not line:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        with open(err_path) as f:
            stderr_text = f.read()
        raise RuntimeError(
            f"AWS fixture server exited before reporting its port:\n{stderr_text}"
        )
    return proc, f"http://127.0.0.1:{int(line)}/"
