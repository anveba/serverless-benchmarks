# Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
"""The data-analysis tool as an MCP server built on the official Python SDK.

Wraps the tool logic in `function.py` the way real MCP servers do. Importing this module
imports pandas and numpy (through `function.py`), so the benchmark pays the full import
at instance startup, like a real server.
"""

from typing import Annotated, Any, Literal

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from . import function

mcp = MCPServer("sebs-data-analysis")


@mcp.tool()
def summarize_catalog(
    upstream: Annotated[str, Field(description="Benchmark parameter: base URL of the upstream API.")],
    latency_ms: Annotated[float, Field(description="Benchmark parameter: upstream response delay in milliseconds.")] = 0,
    size: Annotated[int, Field(description="Benchmark parameter: dataset size in bytes.")] = 1 << 20,
    seed: Annotated[int, Field(description="Benchmark parameter: selects the generated dataset.")] = 0,
    group_by: Annotated[
        Literal["month", "tag", "stock"], Field(description="Column to group the products by.")
    ] = "month",
    min_rating: Annotated[float, Field(description="Only include products rated at least this.")] = 0,
    limit: Annotated[int, Field(description="Maximum number of groups to return.")] = 12,
) -> dict[str, Any]:
    """Summarise the product catalog: count, price statistics and rating per group."""
    return function.handler(dict(
        upstream=upstream, latency_ms=latency_ms, size=size, seed=seed, group_by=group_by,
        min_rating=min_rating, limit=limit,
    ))
