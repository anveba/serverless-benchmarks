# 630.data-analysis - MCP Heavy-Startup Data Analysis

**Type:** MCP Tools
**Languages:** Python (official MCP SDK `mcp==2.3.0`)
**Architecture:** x64, arm64

## Description

A heavy-startup MCP server (`summarize_catalog`) that imports `pandas` and `numpy` at module load, fetches and parses a JSON catalog dataset from the mock upstream service (`python -m sebs.mcp.mock_upstream`) on an instance's first call (cached in memory per `(upstream, size, seed)`), and answers grouped aggregation queries (`month`, `tag`, `stock`) from the cached DataFrame.

Represents scientific/data-analysis MCP servers with large dependency packages and startup data loading. Input size classes (`test`, `small`, `large`) correspond to the fitted bivariate Log-Normal p10, p50, and p90 dataset latencies and sizes (`sebs/mcp/upstream-distributions.json`). Set `SEBS_MOCK_UPSTREAM` before generating inputs.
