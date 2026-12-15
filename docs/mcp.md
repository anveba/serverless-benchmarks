# MCP Benchmark Support

SeBS supports benchmarking Model Context Protocol (MCP) tool servers on AWS Lambda, GCP Cloud Run Functions, Azure Functions, and local Docker via the opt-in `mcp` benchmark module (`"modules": ["mcp"]`). Non-MCP benchmarks (`010`–`504`) are unaffected.

Benchmarks opting into `"modules": ["mcp"]` provide a Python `mcp_server.py` built on the official Python MCP SDK (`mcp==2.3.0`) and are packaged with `benchmarks/wrappers/mcp/python/mcp_sdk_bridge.py` and the platform's dedicated MCP handler (delegating non-JSON-RPC requests to the generic SeBS `sebs_handler.py`). Each endpoint speaks both the legacy handshake revisions (`2025-06-18`) and the handshake-free `2026-07-28` revision (`server/discover`), while retaining plain JSON POST support for `sebs benchmark invoke`.

## Invoking Over MCP

Use `sebs.mcp.client` to measure phase-by-phase timings over Streamable HTTP (`--protocol auto` by default, or `legacy` / `modern`) or plain JSON POST (`--mode plain`). Pass `--output records.jsonl` to record every per-request field (`connect_us`, `ttfb_us`, `client_us`, `exec_us`, `cpu_us`, `init_import_us`, `import_us`, `is_cold`); stdout prints a per-phase latency summary. On local Docker, MCP targets `<url>/mcp` while plain mode targets `<url>/`.

```bash
# Auto negotiation (probes server/discover at 2026-07-28, falls back to legacy handshake)
python -m sebs.mcp.client --url <function-url> --tool <tool-name> \
    --arguments '{}' --calls 10 --output records.jsonl

# Legacy handshake revision (initialize + notifications/initialized + tools/list + tools/call)
python -m sebs.mcp.client --url <function-url> --protocol legacy --tool <tool-name> \
    --arguments '{}' --calls 10 --output records.jsonl

# MCP 2026-07-28 (no handshake; add --skip-list-tools to omit tools/list)
python -m sebs.mcp.client --url <function-url> --protocol modern --tool <tool-name> \
    --arguments '{}' --calls 10 --output records.jsonl

# Protocol-free plain JSON POST baseline
python -m sebs.mcp.client --url <function-url> --mode plain \
    --arguments '{}' --calls 10 --output plain.jsonl
```

## Requirements and Caveats

- **Python 3.10+.** The MCP SDK does not support older versions; SeBS refuses to build an `mcp` benchmark for Python 3.9 (still offered by Azure and local).
- **Platforms.** MCP handlers exist for AWS, GCP, and Azure; local serves MCP requests at `POST /mcp` from the container's `server.py` (while plain `sebs benchmark invoke` calls continue to use `POST /`). Other deployments (e.g. OpenWhisk) are rejected at build time.
- **Local images.** The `/mcp` route lives in `dockerfiles/local/python/server.py`, which is baked into the `run.local.python.*` images: rebuild them (or pull images published after this change) before running MCP benchmarks locally.
- **`cpu_us` under concurrency.** The wrapper reports the process CPU time spent during a `tools/call`. It is per-request only when an instance serves one request at a time (always on Lambda; on GCP and Azure when request concurrency is 1).
- **Startup time on GCP.** `init_import_us` and `init_us` are measured where the wrapper is loaded. On GCP that is the gunicorn master, which then forks the worker; the worker rebuilds and starts the SDK app during its first request. That request reports the rebuild as `reinit_us` (0 on all other requests), and its latency includes it, so compare `init_us + reinit_us` (rather than `init_us` alone) when comparing startup times across platforms.
