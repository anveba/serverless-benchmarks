"""Pluggable invocation backends for trace replay (MCP, plain HTTP, dry-run)."""

from abc import ABC, abstractmethod
import json
from typing import Any, Dict, List, Tuple

from sebs.mcp.client import Connection, MCPClient, PROTOCOLS, _server_times, _tool_measurement


class Invoker(ABC):
    """Protocol/transport abstraction decoupled from trace parsing and scheduling."""

    name: str = "base"

    @abstractmethod
    def open_connection(self, endpoint_cfg: Dict[str, Any]) -> Tuple[Any, List[Dict[str, Any]]]:
        """Open a transport connection/session; returns `(handle, init_records)`."""

    @abstractmethod
    def invoke(
        self, handle: Any, endpoint_cfg: Dict[str, Any], arguments: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Execute one tool/HTTP call on `handle`; returns measurement fields."""

    @abstractmethod
    def close_connection(self, handle: Any) -> None:
        """Close the handle returned by `open_connection`."""


class MCPInvoker(Invoker):
    """Invoke deployed MCP endpoints over Streamable HTTP (`legacy`, `modern`, or `auto`)."""

    name = "mcp"

    def __init__(
        self,
        protocol: str = "auto",
        fresh_connection: bool = False,
        list_tools_on_init: bool = False,
    ):
        """Initialize the MCP invoker with protocol revision and connection options."""
        if protocol not in PROTOCOLS:
            raise ValueError(f"protocol must be one of {PROTOCOLS}, got {protocol!r}")
        self.protocol = protocol
        self.fresh_connection = fresh_connection
        self.list_tools_on_init = list_tools_on_init

    def open_connection(
        self, endpoint_cfg: Dict[str, Any]
    ) -> Tuple[MCPClient, List[Dict[str, Any]]]:
        """Open an MCP client session and run protocol handshake/discovery."""
        client = MCPClient(
            endpoint_cfg["url"],
            fresh_connection=self.fresh_connection,
            protocol=self.protocol,
        )
        try:
            init_records = client.connect()
            if self.list_tools_on_init:
                _, list_rec = client.list_tools()
                init_records.append(list_rec)
        except Exception:
            client.close()
            raise
        for r in init_records:
            r["protocol"] = self.protocol
        return client, init_records

    def invoke(
        self, handle: MCPClient, endpoint_cfg: Dict[str, Any], arguments: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Invoke the configured MCP tool and return timing/server metadata."""
        _, measured = handle.call_tool(endpoint_cfg["tool"], arguments)
        out = {k: v for k, v in measured.items() if k != "phase"}
        out["protocol"] = self.protocol
        return out

    def close_connection(self, handle: MCPClient) -> None:
        """Close the MCP client connection."""
        handle.close()


class HTTPInvoker(Invoker):
    """Invoke plain HTTP / SeBS JSON endpoints (non-MCP baseline or generic FaaS traces)."""

    name = "http"

    def __init__(self, fresh_connection: bool = False):
        """Initialize the plain HTTP invoker."""
        self.fresh_connection = fresh_connection

    def open_connection(
        self, endpoint_cfg: Dict[str, Any]
    ) -> Tuple[Connection, List[Dict[str, Any]]]:
        """Open a keep-alive HTTP connection to the endpoint."""
        return Connection(endpoint_cfg["url"]), []

    def invoke(
        self, handle: Connection, endpoint_cfg: Dict[str, Any], arguments: Dict[str, Any]
    ) -> Dict[str, Any]:
        """POST JSON arguments to the endpoint and return timing/server metadata."""
        if self.fresh_connection:
            handle.close()
        body = json.dumps(arguments).encode("utf-8")
        headers = {"Content-Type": "application/json", **endpoint_cfg.get("headers", {})}
        status, _, data, timing = handle.post(body, headers)
        if status != 200:
            raise RuntimeError(f"HTTP {status}: {data[:300]!r}")
        record: Dict[str, Any] = {
            "request_bytes": len(body),
            "response_bytes": len(data),
            **timing,
        }
        try:
            output = json.loads(data)
            if isinstance(output, dict):
                if "body" in output:
                    body_out = output["body"]
                    output = body_out if isinstance(body_out, dict) else json.loads(body_out)
                record.update(_server_times(output))
                record.update(_tool_measurement(output.get("result")))
        except ValueError:
            pass
        return record

    def close_connection(self, handle: Connection) -> None:
        """Close the HTTP connection."""
        handle.close()


class DryRunInvoker(Invoker):
    """Zero-network invoker for deterministic schedule/timeline testing."""

    name = "dry_run"

    def open_connection(self, endpoint_cfg: Dict[str, Any]) -> Tuple[object, List[Dict[str, Any]]]:
        """Return a dummy handle without performing network I/O."""
        return object(), []

    def invoke(
        self, handle: Any, endpoint_cfg: Dict[str, Any], arguments: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Return synthetic zero-latency timing fields."""
        return {"client_us": 0, "exec_us": 0, "is_cold": False}

    def close_connection(self, handle: Any) -> None:
        """No-op close for dummy handles."""
        pass
