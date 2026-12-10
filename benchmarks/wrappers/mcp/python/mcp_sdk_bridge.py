# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Serve a benchmark built on the official MCP Python SDK from a SeBS function.

A benchmark opting into `modules: ["mcp"]` ships `mcp_server.py`, an ordinary SDK server
(`mcp = MCPServer(...)` with `@mcp.tool()` functions), and `mcp` in its requirements. This
module runs that server the way it runs in production on a function platform: the SDK's own
Streamable HTTP app (stateless, JSON responses) behind an in-process ASGI adapter, as Mangum
on Lambda or AsgiMiddleware on Azure do. The platform wrapper hands over the raw HTTP method,
query string, body, and headers, so both protocol eras work: the handshake era (`initialize`
first) and 2026-07-28 (self-contained requests).

The server module (and with it the SDK) is imported when the wrapper loads, i.e. at instance
startup, as real MCP servers do. That time is reported as `init_import_us`; `init_us` adds
building the app and starting it. Both are measured in the process that loaded the wrapper.
Where that process forks the worker that serves requests (GCP: functions-framework imports
`main.py` in the gunicorn master), the event loop does not survive the fork, so the worker
rebuilds and restarts the app inside its first request. That request reports the time as
`reinit_us` and its latency includes it; every other request reports `reinit_us` = 0.

SeBS measurements reach the client in `_meta.sebs` of every result, added by an SDK
server middleware, so the benchmark code itself stays free of SeBS specifics. For
`tools/call` the middleware times the call through the SDK (argument validation, the
tool in its worker thread, result conversion): `begin`/`end`, `cpu_us`, `child_cpu_us`.
`cpu_us` is the CPU time of the whole process, so it is per-request only when the
instance serves one request at a time (Lambda; GCP/Azure with concurrency 1).

Only the standard library is imported at module level here; the SDK comes with the
benchmark's `mcp_server`.
"""

import asyncio
import contextvars
import datetime
import importlib
import os
import resource
import threading
import time
import uuid

SERVER_MODULE = "mcp_server"
_cold_lock = threading.Lock()
_worker_warm = False


def is_jsonrpc(message) -> bool:
    """Return True if `message` is a JSON-RPC 2.0 object or non-empty batch."""
    messages = message if isinstance(message, list) else [message]
    return bool(messages) and all(
        isinstance(m, dict) and m.get("jsonrpc") == "2.0" for m in messages
    )


def _cold_run_path() -> str:
    return os.environ.get("SEBS_COLD_RUN_FILE") or os.path.join("/tmp", "cold_run")


def _read_container_id(fname: str) -> str:
    with open(fname, "r") as f:
        return f.read().strip()


def cold_test():
    """Process- and thread-safe container cold-start check backed by `/tmp/cold_run`.

    The marker only ever appears with its id already written: the id goes to a private
    temp file first, which is then hard-linked into place (atomic, fails if the marker
    exists). A process that loses the race therefore never reads an empty id.
    """
    fname = _cold_run_path()
    with _cold_lock:
        try:
            return False, _read_container_id(fname)
        except FileNotFoundError:
            pass
        container_id = str(uuid.uuid4())[:8]
        tmp = f"{fname}.{os.getpid()}.{container_id}.tmp"
        with open(tmp, "w") as f:
            f.write(container_id)
        try:
            os.link(tmp, fname)
        except FileExistsError:
            return False, _read_container_id(fname)
        finally:
            os.unlink(tmp)
        return True, container_id


def cold_worker_test() -> bool:
    """Thread-safe per-worker cold-start check (True on the first call in this process)."""
    global _worker_warm
    with _cold_lock:
        if _worker_warm:
            return False
        _worker_warm = True
        return True


def _children_cpu():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


class _SebsMeta:
    """SDK server middleware: adds the wrapper's measurements to every result's `_meta.sebs`."""

    def __init__(self, bridge):
        self.bridge = bridge

    async def __call__(self, ctx, call_next):
        meta = dict(self.bridge.request_meta_var.get())
        if ctx.method == "tools/call":
            begin = datetime.datetime.now()
            cpu_begin, child_begin = time.process_time(), _children_cpu()
            result = await call_next(ctx)
            end = datetime.datetime.now()
            meta.update(
                begin=begin.strftime("%s.%f"),
                end=end.strftime("%s.%f"),
                cpu_us=int((time.process_time() - cpu_begin) * 1e6),
                child_cpu_us=int((_children_cpu() - child_begin) * 1e6),
                import_us=0,  # the server was imported at startup, see init_import_us
            )
        else:
            result = await call_next(ctx)
        if ctx.request_id is None:  # notification: no result to annotate
            return result
        if isinstance(result, dict):
            result["_meta"] = {**(result.get("_meta") or {}), "sebs": meta}
        elif result is not None and hasattr(result, "meta"):
            result.meta = {**(result.meta or {}), "sebs": meta}
        return result


class SDKBridge:
    """One per instance: imports the benchmark's SDK server, starts its app, serves requests."""

    def __init__(self, package: str):
        begin = time.perf_counter()
        module = importlib.import_module(f"{package}.{SERVER_MODULE}")
        self.init_import_us = int((time.perf_counter() - begin) * 1e6)

        self.server = module.mcp
        # Context-tier middleware is provisional in the SDK (may change in a 2.x minor);
        # the benchmarks pin mcp==2.3.0, which this was written against.
        self.server.middleware.append(_SebsMeta(self))
        self.request_meta_var: contextvars.ContextVar = contextvars.ContextVar(
            "_sebs_request_meta", default={}
        )
        self._loop_pid = None
        self._pid_lock = threading.Lock()
        self._start_loop()
        if hasattr(os, "register_at_fork"):
            os.register_at_fork(after_in_child=self._reset_after_fork)
        self.init_us = int((time.perf_counter() - begin) * 1e6)
        self.versions = self._loaded_versions()
        self.runtime_info = self._probe_runtime()

    def _reset_after_fork(self):
        # Gunicorn / functions-framework may import the module in a parent and fork workers;
        # background threads do not survive fork(), so recreate the event loop in the child.
        global _cold_lock, _worker_warm
        _cold_lock = threading.Lock()
        _worker_warm = False
        self._loop_pid = None
        self._pid_lock = threading.Lock()

    def _start_loop(self):
        # host="0.0.0.0": no DNS-rebinding allowlist. The SDK enables one for 127.0.0.1/localhost
        # only; behind a platform endpoint the Host header is the function's public name.
        self.app = self.server.streamable_http_app(
            stateless_http=True, json_response=True, host="0.0.0.0"
        )
        self.loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(
            target=self.loop.run_forever, name="mcp-sdk-loop", daemon=True
        )
        self._loop_thread.start()
        try:
            asyncio.run_coroutine_threadsafe(self._start(), self.loop).result()
        except Exception:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self._loop_thread.join(timeout=5)
            self.loop.close()
            raise
        self._loop_pid = os.getpid()

    @staticmethod
    def _read_first_line(path: str):
        try:
            with open(path, "r") as f:
                return f.readline().strip()
        except OSError:
            return None

    @staticmethod
    def _cgroup_paths(proc_cgroup: str = "/proc/self/cgroup") -> dict:
        """Parse `/proc/self/cgroup` into `{controller: relative_path}` entries."""
        paths = {}
        try:
            with open(proc_cgroup, "r") as f:
                for line in f:
                    parts = line.strip().split(":", 2)
                    if len(parts) != 3:
                        continue
                    hier_id, controllers, rel = parts
                    rel = rel.lstrip("/")
                    if hier_id == "0" and controllers == "":
                        paths["v2"] = rel
                    else:
                        for ctrl in controllers.split(","):
                            if ctrl:
                                paths[ctrl] = rel
        except OSError:
            pass
        return paths

    @classmethod
    def _read_cgroup_file(cls, root: str, rel: str, filename: str):
        candidates = []
        if rel:
            candidates.append(os.path.join(root, rel, filename))
        candidates.append(os.path.join(root, filename))
        for path in candidates:
            val = cls._read_first_line(path)
            if val:
                return val
        return None

    @classmethod
    def _probe_runtime(
        cls, cgroup_root: str = "/sys/fs/cgroup", proc_cgroup: str = "/proc/self/cgroup"
    ):
        """Hardware/cgroup CPU and memory limits, reported once per cold instance."""
        info = {"cpu_count": os.cpu_count()}
        cg = cls._cgroup_paths(proc_cgroup)

        v2_rel = cg.get("v2", "")
        cpu_max = cls._read_cgroup_file(cgroup_root, v2_rel, "cpu.max")
        if cpu_max:
            info["cgroup_cpu_max"] = cpu_max
        else:
            cpu_root = os.path.join(cgroup_root, "cpu")
            cpu_rel = cg.get("cpu", "")
            quota = cls._read_cgroup_file(cpu_root, cpu_rel, "cpu.cfs_quota_us")
            period = cls._read_cgroup_file(cpu_root, cpu_rel, "cpu.cfs_period_us")
            if quota and period:
                info["cgroup_cpu_max"] = f"{quota} {period}"

        mem_max = cls._read_cgroup_file(cgroup_root, v2_rel, "memory.max")
        if not mem_max:
            mem_root = os.path.join(cgroup_root, "memory")
            mem_max = cls._read_cgroup_file(mem_root, cg.get("memory", ""), "memory.limit_in_bytes")
        if mem_max:
            info["cgroup_memory_max"] = mem_max
        return info

    @staticmethod
    def _loaded_versions():
        """Versions of the SDK stack actually imported. A platform runtime may ship some of these
        packages itself (GCP's functions-framework brings starlette and anyio) ahead of ours, so
        look up the metadata next to the imported module, not the first match on sys.path."""
        import importlib.metadata
        import sys

        versions = {}
        for name in ("mcp", "starlette", "anyio", "pydantic"):
            try:
                module_file = getattr(sys.modules.get(name), "__file__", None) or ""
                if not module_file:
                    versions[name] = None
                    continue
                site_dir = os.path.dirname(os.path.dirname(module_file))
                dists = importlib.metadata.distributions(name=name, path=[site_dir])
                dist = next(iter(dists), None)
                versions[name] = dist.version if dist else importlib.metadata.version(name)
            except Exception:  # never fail a request over a diagnostic
                versions[name] = None
        return versions

    async def _start(self):
        self._lifespan_events = asyncio.Queue()
        started = self.loop.create_future()

        async def receive():
            return await self._lifespan_events.get()

        async def send(message):
            if started.done():
                return
            if message["type"] == "lifespan.startup.complete":
                started.set_result(None)
            elif message["type"] == "lifespan.startup.failed":
                msg = message.get("message", "lifespan startup failed")
                started.set_exception(RuntimeError(msg))

        def _on_lifespan_done(task):
            if started.done():
                return
            if task.cancelled():
                started.set_exception(RuntimeError("lifespan task cancelled during startup"))
                return
            exc = task.exception()
            if exc is not None:
                started.set_exception(exc)
            else:
                started.set_exception(
                    RuntimeError("ASGI app exited before completing lifespan startup")
                )

        # The lifespan task stays pending for the life of the instance: it holds the SDK's
        # session manager.
        scope = {"type": "lifespan", "asgi": {"version": "3.0"}}
        self._lifespan = self.loop.create_task(self.app(scope, receive, send))
        self._lifespan.add_done_callback(_on_lifespan_done)
        await self._lifespan_events.put({"type": "lifespan.startup"})
        await started

    def handle(
        self,
        body: bytes,
        headers: dict,
        meta: dict,
        method: str = "POST",
        query_string: bytes = b"",
    ):
        """Serve one HTTP request to the MCP endpoint. Returns (status, headers, body)."""
        reinit_us = 0
        if self._loop_pid != os.getpid():
            with self._pid_lock:
                if self._loop_pid != os.getpid():
                    # Forked worker: the app is rebuilt and started inside this request.
                    begin = time.perf_counter()
                    self._start_loop()
                    reinit_us = int((time.perf_counter() - begin) * 1e6)
        request_meta = dict(
            meta,
            init_import_us=self.init_import_us,
            init_us=self.init_us,
            reinit_us=reinit_us,
        )
        if meta.get("is_cold"):  # once per instance, to keep warm responses unchanged
            request_meta["sdk_versions"] = self.versions
            request_meta["runtime_info"] = self.runtime_info
        coro = self._request(body, headers, request_meta, method=method, query_string=query_string)
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result()

    async def _request(
        self,
        body: bytes,
        headers: dict,
        request_meta: dict,
        method: str = "POST",
        query_string: bytes = b"",
    ):
        token = self.request_meta_var.set(request_meta)
        raw_headers = [
            (str(k).lower().encode("latin-1", "replace"), str(v).encode("latin-1", "replace"))
            for k, v in headers.items()
        ]
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method.upper(),
            "scheme": "https",
            "path": "/mcp",
            "raw_path": b"/mcp",
            "query_string": query_string,
            "root_path": "",
            "headers": raw_headers,
            "client": ("0.0.0.0", 0),
            "server": ("function", 443),
        }
        done = asyncio.Event()
        body_sent = False
        status = 500
        resp_headers = {}
        chunks = bytearray()

        async def receive():
            nonlocal body_sent
            if not body_sent:
                body_sent = True
                return {"type": "http.request", "body": body, "more_body": False}
            await done.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            nonlocal status, resp_headers
            if message["type"] == "http.response.start":
                status = message["status"]
                resp_headers = {
                    k.decode("latin-1").lower(): v.decode("latin-1")
                    for k, v in message.get("headers", [])
                }
            elif message["type"] == "http.response.body":
                chunks.extend(message.get("body") or b"")
                if not message.get("more_body", False):
                    done.set()

        try:
            await self.app(scope, receive, send)
        finally:
            done.set()
            self.request_meta_var.reset(token)
        resp_headers.pop("content-length", None)  # platforms set their own
        return status, resp_headers, bytes(chunks)
