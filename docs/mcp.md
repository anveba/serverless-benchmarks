# MCP Tool Benchmarks (`600.mcp`)

SeBS supports benchmarking Model Context Protocol (MCP) tool servers on AWS Lambda, GCP Cloud Run Functions, Azure Functions, and local Docker via the opt-in `mcp` benchmark module (`"modules": ["mcp"]`). Non-MCP benchmarks (`010`–`504`) are unaffected.

## Benchmarks

| Benchmark | Tool | Workload Class | Stack |
|---|---|---|---|
| `610.api-proxy` | `search_products` | REST API wrapper (I/O wait) | Official Python MCP SDK (`mcp==2.3.0`) |
| `620.fetch-markdown` | `fetch` | Web fetch + HTML → Markdown | Official Python MCP SDK (`mcp==2.3.0`) |
| `630.data-analysis` | `summarize_catalog` | Heavy startup (`pandas`/`numpy`) + cached aggregation | Official Python MCP SDK (`mcp==2.3.0`) |

Each benchmark exposes a Streamable HTTP MCP endpoint speaking both the legacy handshake revisions (`2025-06-18`) and the handshake-free `2026-07-28` revision (`server/discover`), while retaining plain JSON POST support for `sebs benchmark invoke`.

## Mock Upstream Service

All three `600.mcp` benchmarks call a controllable mock upstream service bundled in `sebs.mcp.mock_upstream` (backed by empirical log-normal latency and payload distributions in `sebs/mcp/upstream-distributions.json`):

```bash
python -m sebs.mcp.mock_upstream --host 0.0.0.0 --port 8080
export SEBS_MOCK_UPSTREAM=http://<reachable-host>:8080
```

## Invoking Over MCP

Use `sebs.mcp.client` to measure phase-by-phase timings (`connect_us`, `ttfb_us`, `client_us`, `exec_us`, `cpu_us`, `init_import_us`, `import_us`, `is_cold`) over Streamable HTTP or plain POST:

```bash
# Legacy handshake revision (initialize + notifications/initialized + tools/list + tools/call)
python -m sebs.mcp.client --url <function-url> --protocol legacy --tool search_products \
    --arguments '{"upstream": "http://<host>:8080", "latency_ms": 200, "size": 16384}' --calls 10

# MCP 2026-07-28 (no handshake) with deterministic sampled upstream parameters
python -m sebs.mcp.client --url <function-url> --protocol modern --tool search_products \
    --arguments '{"upstream": "http://<host>:8080"}' --profile api_wrapper --seed 42 --calls 50
```

## Agent Trace Replay

`sebs.mcp.replay` provides a decoupled four-layer trace-replay engine (Canonical Trace IR → pluggable trace adapters for `canonical`, `livemcpbench`, `mcpmark`, `openai_chat`, `mcp_universe`, `events_jsonl` → delay/arrival/distribution models → pluggable `MCPInvoker` / `HTTPInvoker`):

```bash
python -m sebs.mcp.replay <trace.jsonl> --config <replay-config.json> \
    --protocol modern --arrival fixed --arrival-interval 10 --sessions 20 --output results.jsonl
```
