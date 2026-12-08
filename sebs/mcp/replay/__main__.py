"""CLI entrypoint for `python3 -m sebs.mcp.replay`."""

import argparse
import json
import sys

from sebs.mcp.client import PROTOCOLS
from sebs.mcp.replay import (
    ADAPTERS,
    DEFAULT_LOCAL_EXCLUDE_SERVERS,
    FixedIntervalArrival,
    HTTPInvoker,
    MCPInvoker,
    PoissonArrival,
    ReplayEngine,
    TraceTimestampArrival,
    WorkloadResolver,
    delay_model_from_config,
    load_trace,
    summarize,
)


def main(argv=None):
    """CLI entrypoint for replaying agent or serverless traces."""
    parser = argparse.ArgumentParser(
        description="Replay agent or serverless traces against MCP or plain HTTP endpoints."
    )
    parser.add_argument(
        "trace",
        help=(
            "Trace file (canonical JSONL, LiveMCPBench, MCPMark, "
            "OpenAI chat, MCP-Universe, or events)"
        ),
    )
    parser.add_argument("--config", required=True, help="Endpoint and LLM-model config (JSON)")
    parser.add_argument(
        "--format",
        default="auto",
        choices=["auto", *sorted(ADAPTERS)],
        help="Trace adapter format (default: auto-detect)",
    )
    parser.add_argument(
        "--exclude-servers",
        nargs="*",
        default=[],
        help="Server names to filter out (e.g. tool-router desktop-commander)",
    )
    parser.add_argument(
        "--filter-local",
        action="store_true",
        help="Exclude LiveMCPBench harness/sandbox servers (tool-router, desktop-commander)",
    )
    parser.add_argument(
        "--exclude-classes",
        nargs="*",
        default=[],
        help="Workload classes to filter out (e.g. code_exec filesystem_git)",
    )
    parser.add_argument(
        "--include-classes",
        nargs="*",
        default=None,
        help="Only keep calls in these workload classes",
    )
    parser.add_argument(
        "--filter-mode",
        default="preserve_gaps",
        choices=("preserve_gaps", "drop_turns"),
        help="preserve_gaps keeps think time; drop_turns deletes empty turns",
    )

    parser.add_argument(
        "--invoker",
        default="mcp",
        choices=("mcp", "http"),
        help="Invocation transport: mcp (Streamable HTTP) or http (plain POST)",
    )
    parser.add_argument(
        "--protocol",
        default="auto",
        choices=PROTOCOLS,
        help="MCP revision (for --invoker mcp): auto (discover 2026-07-28, else handshake), "
        "modern (2026-07-28), or legacy (2025-06-18 handshake)",
    )
    parser.add_argument(
        "--lazy-init",
        action="store_true",
        help="Connect to each endpoint at its first call instead of session start",
    )
    parser.add_argument(
        "--list-tools-on-init",
        action="store_true",
        help="Issue tools/list during MCP session initialization",
    )
    parser.add_argument(
        "--fresh-connection",
        action="store_true",
        help="Open a new TCP/TLS connection for every request",
    )

    parser.add_argument("--sessions", type=int, help="Replay only the first N (filtered) sessions")
    parser.add_argument("--concurrency", type=int, default=1, help="Maximum concurrent sessions")
    parser.add_argument(
        "--arrival",
        default="fixed",
        choices=("fixed", "poisson", "trace"),
        help="Inter-session arrival model",
    )
    parser.add_argument(
        "--arrival-interval",
        type=float,
        default=0.0,
        help="Seconds between session starts (for --arrival fixed)",
    )
    parser.add_argument(
        "--arrival-rate",
        type=float,
        default=0.1,
        help="Mean sessions/sec (for --arrival poisson)",
    )
    parser.add_argument(
        "--time-scale",
        type=float,
        default=1.0,
        help="Multiply think/timestamp delays (0 replays back to back)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="RNG seed for Poisson arrivals and upstream distribution sampling",
    )
    parser.add_argument(
        "--upstream-profiles",
        default=None,
        help="Path to upstream-distributions.json (defaults to bundled profiles)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Report modeled timeline & idle gaps; invoke nothing",
    )
    parser.add_argument("--output", help="Write all per-event records as JSON lines")
    args = parser.parse_args(argv)

    exclude_servers = list(args.exclude_servers)
    if args.filter_local:
        exclude_servers.extend(DEFAULT_LOCAL_EXCLUDE_SERVERS)

    sessions = load_trace(
        args.trace,
        fmt=args.format,
        exclude_servers=exclude_servers,
        exclude_classes=args.exclude_classes,
        include_classes=args.include_classes,
        filter_mode=args.filter_mode,
    )
    if args.sessions is not None:
        sessions = sessions[: args.sessions]

    with open(args.config) as f:
        config = json.load(f)

    delay_model = delay_model_from_config(config.get("llm"), time_scale=args.time_scale)
    if args.arrival == "poisson":
        arrival_model = PoissonArrival(rate_per_s=args.arrival_rate, seed=args.seed)
    elif args.arrival == "trace":
        arrival_model = TraceTimestampArrival(
            time_scale=args.time_scale, fallback_interval_s=args.arrival_interval
        )
    else:
        arrival_model = FixedIntervalArrival(interval_s=args.arrival_interval)

    invoker = (
        HTTPInvoker(fresh_connection=args.fresh_connection)
        if args.invoker == "http"
        else MCPInvoker(
            protocol=args.protocol,
            fresh_connection=args.fresh_connection,
            list_tools_on_init=args.list_tools_on_init,
        )
    )
    resolver = WorkloadResolver(
        config["endpoints"],
        profiles_path=args.upstream_profiles or config.get("upstream_profiles"),
        seed=args.seed,
    )
    engine = ReplayEngine(
        resolver=resolver,
        delay_model=delay_model,
        arrival_model=arrival_model,
        invoker=invoker,
        concurrency=args.concurrency,
        eager_init=not args.lazy_init,
    )

    if args.dry_run:
        json.dump(engine.dry_run(sessions), sys.stdout, indent=2)
        print()
        return

    records = engine.run(sessions)
    if args.output:
        with open(args.output, "w") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")
    json.dump(summarize(records), sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
