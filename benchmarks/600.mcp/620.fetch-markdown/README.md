# 620.fetch-markdown - MCP Web Fetch & Markdown Conversion

**Type:** MCP Tools
**Languages:** Python (official MCP SDK `mcp==2.3.0`)
**Architecture:** x64, arm64

## Description

An MCP server (`fetch`) that retrieves an HTML page from the mock upstream service (`python -m sebs.mcp.mock_upstream`), strips boilerplate (`<script>`, `<style>`, navigation), converts the main article body to Markdown, and slices it to `max_length` characters. Represents search/fetch MCP tools combining network I/O wait with response-proportional CPU parsing.

Input size classes (`test`, `small`, `large`) correspond to the fitted Log-Normal p10, p50, and p90 web-fetch latencies and page sizes (`sebs/mcp/upstream-distributions.json`). Set `SEBS_MOCK_UPSTREAM` before generating inputs.
