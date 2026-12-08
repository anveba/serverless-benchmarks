# 610.api-proxy - MCP API Wrapper

**Type:** MCP Tools
**Languages:** Python (official MCP SDK `mcp==2.3.0`)
**Architecture:** x64, arm64

## Description

An MCP server wrapping a remote JSON REST API (`search_products`), representing the dominant class of real-world MCP tool servers (~49% of servers in practitioner MCP benchmarks). On each invocation, the tool queries the mock upstream service (`python -m sebs.mcp.mock_upstream`), filters and ranks products by rating, and returns the top results along with upstream wait and processing timings.

Input size classes (`test`, `small`, `large`) correspond to the fitted Log-Normal p10, p50, and p90 upstream latency and payload sizes from real census API endpoints (`sebs/mcp/upstream-distributions.json`). Set `SEBS_MOCK_UPSTREAM` to the reachable URL of `sebs.mcp.mock_upstream` before generating inputs.
