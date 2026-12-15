# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Minimal official-SDK MCP server fixture for bridge and client integration tests."""

import time
from typing import Any

from mcp.server.mcpserver import MCPServer

mcp = MCPServer("sebs-fixture")


@mcp.tool()
def echo(value: int, delay: float = 0.0) -> dict[str, Any]:
    """Return `value` after `delay` seconds."""
    time.sleep(delay)
    return {"value": value}
