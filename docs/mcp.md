# MCP Benchmark Support

SeBS supports benchmarking Model Context Protocol (MCP) tool servers on AWS Lambda, GCP Cloud Run Functions, Azure Functions, and local Docker via the opt-in `mcp` benchmark module (`"modules": ["mcp"]`). Non-MCP benchmarks (`010`–`504`) are unaffected.

Benchmarks opting into `"modules": ["mcp"]` provide a Python `mcp_server.py` built on the official Python MCP SDK (`mcp==2.3.0`) and are packaged with `benchmarks/wrappers/mcp/python/mcp_sdk_bridge.py` and the platform's dedicated MCP handler (delegating non-JSON-RPC requests to the generic SeBS `sebs_handler.py`). Each endpoint speaks both the legacy handshake revisions (`2025-06-18`) and the handshake-free `2026-07-28` revision (`server/discover`), while retaining plain JSON POST support for `sebs benchmark invoke`.

## Invoking Over MCP

Use `sebs.mcp.client` to measure phase-by-phase timings (`connect_us`, `ttfb_us`, `client_us`, `exec_us`, `cpu_us`, `init_import_us`, `import_us`, `is_cold`) over Streamable HTTP or plain POST:

```bash
# Legacy handshake revision (initialize + notifications/initialized + tools/list + tools/call)
python -m sebs.mcp.client --url <function-url> --protocol legacy --tool <tool-name> \
    --arguments '{}' --calls 10

# MCP 2026-07-28 (no handshake)
python -m sebs.mcp.client --url <function-url> --protocol modern --tool <tool-name> \
    --arguments '{}' --calls 10
```
