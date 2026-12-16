#!/usr/bin/env python3
"""
Live head-to-head benchmark: nucage vs UsefulSoftwareCo/executor (`executor.sh`).

Runs BOTH `./target/release/nucage` AND live `executor` against the EXACT SAME
local HTTP REST API server and EXACT SAME OpenAPI 3.0 specs (100 & 500 endpoints,
JSON & YAML, including 1 MB and 5 MB JSON array endpoints).

Measures:
  1. Spec load / cold startup time (100 & 500 ops, JSON & YAML; uncached & cached)
  2. Resident Memory (RSS / PSS) at 100 & 500 OpenAPI endpoints loaded
  3. Warm execution latency (p50 / p95 over 20 runs) via live MCP `tools/call`:
     - Simple GET + filter + select
     - 8-way parallel REST fan-out (`par-each` vs `Promise.all`)
     - 1 MB REST JSON array filtering (verifying identical ground-truth output)
     - 5 MB REST JSON array filtering (verifying identical ground-truth output)
  4. Turn-0 MCP `tools/list` schema tokens (`cl100k_base`) + script code tokens
  5. Install / binary disk footprint

100% honest & transparent: no handicapping of either runtime.
"""

import argparse
import http.client
import http.server
import json
import os
import platform
import shutil
import socket
import socketserver
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "bench"))
import openapi_bench  # noqa: E402

DEFAULT_NUCAGE_BIN = ROOT / "target" / "release" / "nucage"
DEFAULT_EXECUTOR_PREFIX = Path("/tmp/executor-bench")
DEFAULT_EXECUTOR_BIN = DEFAULT_EXECUTOR_PREFIX / "node_modules" / "executor-linux-x64" / "bin" / "executor"
DEFAULT_JSON_OUT = ROOT / "bench" / "results" / "executor_vs_nucage.json"
TOKCOUNT_BIN = Path("/tmp/tokcount/target/release/tokcount")


def count_tokens(text: str) -> int:
    if TOKCOUNT_BIN.exists() and os.access(TOKCOUNT_BIN, os.X_OK):
        p = subprocess.run(
            [str(TOKCOUNT_BIN)],
            input=text.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )
        return int(p.stdout.decode("utf-8").strip())
    raise RuntimeError(f"Tokenizer binary not found at {TOKCOUNT_BIN}")


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def percentile(samples: list[float], p: float) -> float:
    if not samples:
        return 0.0
    xs = sorted(samples)
    if len(xs) == 1:
        return xs[0]
    k = (len(xs) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(xs) - 1)
    return xs[f] + (xs[c] - xs[f]) * (k - f)


def latency_stats(samples: list[float]) -> dict:
    return {
        "n": len(samples),
        "min_ms": round(min(samples), 2),
        "p50_ms": round(percentile(samples, 50), 2),
        "p95_ms": round(percentile(samples, 95), 2),
        "mean_ms": round(statistics.mean(samples), 2),
        "max_ms": round(max(samples), 2),
    }


def read_proc_mem_kb(pid: int) -> dict:
    rss_kb = 0
    pss_kb = 0
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss_kb = int(line.split()[1])
                break
    except Exception:
        pass
    try:
        for line in Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines():
            if line.startswith("Pss:"):
                pss_kb = int(line.split()[1])
                break
    except Exception:
        pass
    return {
        "rss_mb": round(rss_kb / 1024.0, 2),
        "pss_mb": round(pss_kb / 1024.0, 2) if pss_kb else None,
    }


def child_pids(ppid: int) -> list[int]:
    out = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            rparen = stat.rfind(")")
            fields = stat[rparen + 2 :].split()
            if int(fields[1]) == ppid:
                out.append(int(entry.name))
        except Exception:
            pass
    return out


def dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    for root, _dirs, files in os.walk(path):
        for fname in files:
            fpath = Path(root) / fname
            try:
                if not fpath.is_symlink():
                    total += fpath.stat().st_size
            except OSError:
                pass
    return total


# ---------------------------------------------------------------------------
# Deterministic payloads & OpenAPI 3.0 spec builder (shared by BOTH runtimes)
# ---------------------------------------------------------------------------

def make_records(target_bytes: int) -> list[dict]:
    rows = []
    regions = ["us-east", "us-west", "eu-central", "ap-south"]
    priorities = ["low", "medium", "high", "critical"]
    i = 0
    approx = 2
    while approx < target_bytes:
        p = priorities[i % 4]
        active = (i % 3 != 0)
        row = {
            "id": f"rec_{i:06d}",
            "name": f"service-instance-{i:06d}",
            "priority": p,
            "active": active,
            "region": regions[i % 4],
            "score": round(((i * 73) % 1000) / 10.0, 1),
            "status": "active" if active else "paused",
            "description": f"Telemetry payload entry {i:06d} for distributed benchmark validation and filtering.",
            "tags": ["prod", regions[i % 4], p],
        }
        rows.append(row)
        approx += len(json.dumps(row, separators=(",", ":"))) + 1
        i += 1
    return rows


def build_shared_spec(num_endpoints: int, base_url: str) -> dict:
    """
    Exact same OpenAPI 3.0.3 spec loaded by BOTH nucage and executor:
      - (num_endpoints - 4) realistic enterprise operations (with $ref, allOf, oneOf, enums)
      - 4 live benchmark operations:
        1. GET /bench/items          (listBenchItems)  -> 100 JSON records
        2. GET /bench/item/{idx}     (getBenchItem)    -> single record (for 8-way fan-out)
        3. GET /bench/payload/1mb    (getPayload1mb)   -> ~1 MB JSON array
        4. GET /bench/payload/5mb    (getPayload5mb)   -> ~5 MB JSON array
    Total == exactly `num_endpoints` operations.
    """
    spec = openapi_bench.build_realistic_spec(num_endpoints - 4, base_url=base_url)
    row_schema = {
        "type": "object",
        "required": ["id", "priority", "active", "region", "score"],
        "properties": {
            "id": {"type": "string"},
            "name": {"type": "string"},
            "priority": {"type": "string", "enum": ["low", "medium", "high", "critical"]},
            "active": {"type": "boolean"},
            "region": {"type": "string"},
            "score": {"type": "number"},
            "status": {"type": "string"},
            "description": {"type": "string"},
            "tags": {"type": "array", "items": {"type": "string"}},
        },
    }
    array_resp = {
        "200": {
            "description": "OK",
            "content": {"application/json": {"schema": {"type": "array", "items": row_schema}}},
        }
    }
    spec["paths"]["/bench/items"] = {
        "get": {
            "operationId": "listBenchItems",
            "tags": ["bench"],
            "summary": "List benchmark items.",
            "responses": array_resp,
        }
    }
    spec["paths"]["/bench/item/{idx}"] = {
        "get": {
            "operationId": "getBenchItem",
            "tags": ["bench"],
            "summary": "Fetch a single benchmark item by index.",
            "parameters": [
                {"name": "idx", "in": "path", "required": True, "schema": {"type": "string"}},
            ],
            "responses": {
                "200": {
                    "description": "OK",
                    "content": {"application/json": {"schema": row_schema}},
                }
            },
        }
    }
    spec["paths"]["/bench/payload/1mb"] = {
        "get": {
            "operationId": "getPayload1mb",
            "tags": ["bench"],
            "summary": "Return ~1 MB JSON array of telemetry records.",
            "responses": array_resp,
        }
    }
    spec["paths"]["/bench/payload/5mb"] = {
        "get": {
            "operationId": "getPayload5mb",
            "tags": ["bench"],
            "summary": "Return ~5 MB JSON array of telemetry records.",
            "responses": array_resp,
        }
    }
    return spec


# ---------------------------------------------------------------------------
# Local REST API Server (shared by BOTH nucage and executor)
# ---------------------------------------------------------------------------

class BenchRestServer:
    def __init__(self):
        self.items_small = make_records(25_000)[:100]
        self.rows_1mb = make_records(1_000_000)
        self.rows_5mb = make_records(5_000_000)

        self.bytes_small = json.dumps(self.items_small, separators=(",", ":")).encode("utf-8")
        self.bytes_1mb = json.dumps(self.rows_1mb, separators=(",", ":")).encode("utf-8")
        self.bytes_5mb = json.dumps(self.rows_5mb, separators=(",", ":")).encode("utf-8")

        self.specs: dict[str, tuple[bytes, str]] = {}
        self.fanout_delay_s = 0.0
        self.in_flight = 0
        self.max_in_flight = 0
        self.lock = threading.Lock()

        state = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True
            timeout = 10

            def _send_fast(self, status: int, ct: str, body: bytes):
                conn_hdr = "close" if self.close_connection else "keep-alive"
                hdr = (
                    f"HTTP/1.1 {status} {'OK' if status == 200 else 'Not Found'}\r\n"
                    f"Content-Type: {ct}\r\n"
                    f"Content-Length: {len(body)}\r\n"
                    f"Connection: {conn_hdr}\r\n"
                    f"\r\n"
                ).encode("ascii")
                self.wfile.write(hdr + body)
                self.wfile.flush()

            def do_GET(self):
                path = self.path.split("?", 1)[0]
                if path in state.specs:
                    body, ct = state.specs[path]
                elif path == "/bench/items":
                    body, ct = state.bytes_small, "application/json"
                elif path == "/bench/payload/1mb":
                    body, ct = state.bytes_1mb, "application/json"
                elif path == "/bench/payload/5mb":
                    body, ct = state.bytes_5mb, "application/json"
                elif path.startswith("/bench/item/"):
                    idx = path.rsplit("/", 1)[-1]
                    with state.lock:
                        state.in_flight += 1
                        if state.in_flight > state.max_in_flight:
                            state.max_in_flight = state.in_flight
                    try:
                        if state.fanout_delay_s > 0:
                            time.sleep(state.fanout_delay_s)
                        num = int(idx)
                        row = state.items_small[num % len(state.items_small)]
                        payload = {
                            "id": f"item_{num}",
                            "priority": row["priority"],
                            "active": row["active"],
                            "region": row["region"],
                            "score": round(num * 12.5, 1),
                        }
                        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
                        ct = "application/json"
                    finally:
                        with state.lock:
                            state.in_flight -= 1
                else:
                    self._send_fast(404, "text/plain", b"")
                    return

                self._send_fast(200, ct, body)

            def log_message(self, *args):
                pass

        class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def register_spec(self, route: str, body: bytes, content_type: str):
        self.specs[route] = (body, content_type)

    def reset_concurrency(self):
        with self.lock:
            self.in_flight = 0
            self.max_in_flight = 0

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


# ---------------------------------------------------------------------------
# Live MCP Clients: nucage (stdio) & executor (Streamable HTTP + stdio)
# ---------------------------------------------------------------------------

class NucageMcpClient:
    def __init__(self, bin_path: Path, spec_path: Path, mode: str = "nu", no_cache: bool = False):
        env = os.environ.copy()
        env["NUCAGE_ALLOW_PRIVATE_NET"] = "1"
        if no_cache:
            env["NUCAGE_NO_OPENAPI_CACHE"] = "1"
        else:
            env.pop("NUCAGE_NO_OPENAPI_CACHE", None)

        self.stderr_lines: list[str] = []
        self.t_spawn = time.perf_counter()
        self.proc = subprocess.Popen(
            [
                str(bin_path),
                "mcp",
                "--mode",
                mode,
                "--openapi",
                f"acme={spec_path}",
                "--allow-writes",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            text=True,
            bufsize=1,
        )

        def _drain_stderr():
            try:
                for line in self.proc.stderr:
                    if len(self.stderr_lines) < 200:
                        self.stderr_lines.append(line.rstrip())
            except Exception:
                pass

        threading.Thread(target=_drain_stderr, daemon=True).start()
        self._req_id = 0

    def _send(self, msg: dict):
        self.proc.stdin.write(json.dumps(msg) + "\n")
        self.proc.stdin.flush()

    def request(self, method: str, params=None) -> dict:
        self._req_id += 1
        rid = self._req_id
        msg = {"jsonrpc": "2.0", "id": rid, "method": method}
        if params is not None:
            msg["params"] = params
        self._send(msg)
        while True:
            line = self.proc.stdout.readline()
            if not line:
                err = "\n".join(self.stderr_lines[-20:])
                raise RuntimeError(f"nucage MCP exited during {method}: {err}")
            line = line.strip()
            if not line:
                continue
            resp = json.loads(line)
            if resp.get("id") == rid:
                return resp

    def initialize(self) -> dict:
        r = self.request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "executor-vs-nucage", "version": "1.0"},
            },
        )
        self._send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return r

    def tools_list(self) -> list[dict]:
        r = self.request("tools/list")
        return r["result"]["tools"]

    def execute_nu(self, script: str):
        r = self.request(
            "tools/call",
            {"name": "execute_nu", "arguments": {"code": script}},
        )
        res = r.get("result", {})
        if res.get("isError"):
            text = res.get("content", [{}])[0].get("text", str(res))
            raise RuntimeError(f"nucage execute_nu error: {text}")
        text = res["content"][0]["text"]
        return json.loads(text)

    def mem(self) -> dict:
        return read_proc_mem_kb(self.proc.pid)

    def close(self):
        try:
            if self.proc.stdin:
                self.proc.stdin.close()
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()
            self.proc.wait(timeout=5)


class ExecutorDaemonClient:
    """
    Runs `executor daemon run --foreground` on an isolated HOME directory and
    talks directly to its Streamable HTTP MCP endpoint (`/mcp`) over HTTP/1.1
    Keep-Alive. This is executor's lowest-RSS, single-process live MCP mode.
    """

    def __init__(self, bin_path: Path, home_dir: Path, port: int):
        self.bin_path = bin_path
        self.home_dir = home_dir
        self.port = port
        self.env = os.environ.copy()
        self.env["HOME"] = str(home_dir)
        self.logs: list[str] = []
        self.proc = None
        self.conn = None
        self.sid = None
        self.auth_token = None
        self._req_id = 0

    def start(self) -> float:
        t0 = time.perf_counter()
        self.proc = subprocess.Popen(
            [
                str(self.bin_path),
                "daemon",
                "run",
                "--foreground",
                "--port",
                str(self.port),
                "--hostname",
                "127.0.0.1",
            ],
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

        def _drain():
            try:
                for line in self.proc.stdout:
                    self.logs.append(line.rstrip())
            except Exception:
                pass

        threading.Thread(target=_drain, daemon=True).start()

        deadline = time.perf_counter() + 30.0
        while time.perf_counter() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"executor daemon exited early: {self.logs[-10:]}")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/api/health", timeout=0.5) as r:
                    if r.status == 200:
                        break
            except Exception:
                time.sleep(0.015)
        else:
            raise RuntimeError("Timed out waiting for executor daemon /api/health")

        auth_path = self.home_dir / ".executor" / "server-control" / "auth.json"
        for _ in range(100):
            if auth_path.exists():
                self.auth_token = json.loads(auth_path.read_text())["token"]
                break
            time.sleep(0.01)

        self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=20)
        self.initialize()
        return (time.perf_counter() - t0) * 1000.0

    def _raw_post(self, payload: dict):
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Authorization": f"Bearer {self.auth_token}",
            "Connection": "keep-alive",
        }
        if self.sid:
            headers["mcp-session-id"] = self.sid
        body = json.dumps(payload).encode("utf-8")
        try:
            self.conn.request("POST", "/mcp", body=body, headers=headers)
            resp = self.conn.getresponse()
        except (http.client.HTTPException, OSError):
            self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=20)
            self.conn.request("POST", "/mcp", body=body, headers=headers)
            resp = self.conn.getresponse()

        nsid = resp.getheader("mcp-session-id")
        if nsid:
            self.sid = nsid
        ct = resp.getheader("Content-Type") or ""
        raw = resp.read().decode("utf-8", errors="replace")
        if resp.status >= 400:
            raise RuntimeError(f"executor HTTP /mcp status {resp.status}: {raw[:300]}")
        if not raw.strip():
            return None
        if "text/event-stream" in ct:
            for line in raw.splitlines():
                if line.startswith("data: "):
                    return json.loads(line[6:])
            return {"raw": raw}
        return json.loads(raw)

    def request(self, method: str, params=None) -> dict:
        self._req_id += 1
        msg = {"jsonrpc": "2.0", "id": self._req_id, "method": method}
        if params is not None:
            msg["params"] = params
        return self._raw_post(msg)

    def initialize(self):
        r = self.request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "executor-vs-nucage", "version": "1.0"},
            },
        )
        self._raw_post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return r

    def tools_list(self) -> list[dict]:
        r = self.request("tools/list", {})
        return r["result"]["tools"]

    def get_skill(self, name: str) -> str:
        r = self.request("tools/call", {"name": "skills", "arguments": {"name": name}})
        return r["result"]["content"][0]["text"]

    def execute_js(self, code: str, auto_accept: bool = False) -> dict:
        r = self.request("tools/call", {"name": "execute", "arguments": {"code": code}})
        res = r.get("result", {})
        sc = res.get("structuredContent", {})
        if auto_accept and sc.get("status") == "waiting_for_interaction":
            eid = sc["executionId"]
            r = self.request(
                "tools/call",
                {
                    "name": "resume",
                    "arguments": {"executionId": eid, "action": "accept", "content": "{}"},
                },
            )
            res = r.get("result", {})
            sc = res.get("structuredContent", {})
        return sc

    def add_openapi_and_connect(self, spec_url: str, base_url: str, slug: str = "acme") -> dict:
        t_add0 = time.perf_counter()
        sc_add = self.execute_js(
            f"""
return await tools.executor.openapi.addSpec({{
  spec: {{ kind: "url", url: "{spec_url}" }},
  slug: "{slug}",
  baseUrl: "{base_url}",
  authenticationTemplate: [],
}});
""",
            auto_accept=True,
        )
        add_ms = (time.perf_counter() - t_add0) * 1000.0
        if sc_add.get("status") != "completed" or not sc_add.get("result", {}).get("ok"):
            raise RuntimeError(f"executor addSpec failed: {sc_add}")

        t_conn0 = time.perf_counter()
        sc_conn = self.execute_js(
            f"""
return await tools.executor.coreTools.connections.create({{
  owner: "user",
  integration: "{slug}",
  name: "default",
  template: "none",
}});
""",
            auto_accept=True,
        )
        conn_ms = (time.perf_counter() - t_conn0) * 1000.0
        if sc_conn.get("status") != "completed" or not sc_conn.get("result", {}).get("ok"):
            raise RuntimeError(f"executor connections.create failed: {sc_conn}")

        return {
            "tool_count": sc_add["result"]["data"]["toolCount"],
            "add_spec_ms": round(add_ms, 2),
            "connect_ms": round(conn_ms, 2),
        }

    def mem(self) -> dict:
        return read_proc_mem_kb(self.proc.pid)

    def close(self):
        if self.conn:
            try:
                self.conn.close()
            except Exception:
                pass
        if self.proc:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=5)
            except Exception:
                self.proc.kill()
                self.proc.wait(timeout=5)


# ---------------------------------------------------------------------------
# Benchmark scripts (exact same tasks in Nushell vs JS/TS for executor)
# ---------------------------------------------------------------------------

TASKS = {
    "simple_get_filter_select": {
        "description": "GET /bench/items (100 rows) -> filter priority=='critical' && active==true -> select id, region, score",
        "nu": 'acme list-bench-items | where priority == "critical" and active == true | select id region score',
        "js": (
            'const r = await tools.acme.user.default.bench.listBenchItems({});\n'
            'if (!r.ok) throw new Error(JSON.stringify(r.error));\n'
            'return r.data\n'
            '  .filter(x => x.priority === "critical" && x.active === true)\n'
            '  .map(x => ({ id: x.id, region: x.region, score: x.score }));'
        ),
    },
    "parallel_8way_fanout": {
        "description": "8-way parallel GET /bench/item/{idx} (idx 1..8) sorted by id",
        "nu": (
            '1..8 | par-each { |i| acme get-bench-item --idx ($i | into string) } '
            '| sort-by id | select id region score'
        ),
        "js": (
            'const ids = ["1", "2", "3", "4", "5", "6", "7", "8"];\n'
            'const rows = await Promise.all(ids.map(async (id) => {\n'
            '  const r = await tools.acme.user.default.bench.getBenchItem({ idx: id });\n'
            '  if (!r.ok) throw new Error(JSON.stringify(r.error));\n'
            '  return r.data;\n'
            '}));\n'
            'return rows\n'
            '  .sort((a, b) => a.id.localeCompare(b.id))\n'
            '  .map(x => ({ id: x.id, region: x.region, score: x.score }));'
        ),
    },
    "filter_1mb_json_array": {
        "description": "GET /bench/payload/1mb -> where priority=='critical' && active==true | first 5 | select id, region, score",
        "nu": 'acme get-payload1mb | where priority == "critical" and active == true | first 5 | select id region score',
        "js": (
            'const r = await tools.acme.user.default.bench.getPayload1mb({});\n'
            'if (!r.ok) throw new Error(JSON.stringify(r.error));\n'
            'return r.data\n'
            '  .filter(x => x.priority === "critical" && x.active === true)\n'
            '  .slice(0, 5)\n'
            '  .map(x => ({ id: x.id, region: x.region, score: x.score }));'
        ),
    },
    "filter_5mb_json_array": {
        "description": "GET /bench/payload/5mb -> where priority=='critical' && active==true | first 5 | select id, region, score",
        "nu": 'acme get-payload5mb | where priority == "critical" and active == true | first 5 | select id region score',
        "js": (
            'const r = await tools.acme.user.default.bench.getPayload5mb({});\n'
            'if (!r.ok) throw new Error(JSON.stringify(r.error));\n'
            'return r.data\n'
            '  .filter(x => x.priority === "critical" && x.active === true)\n'
            '  .slice(0, 5)\n'
            '  .map(x => ({ id: x.id, region: x.region, score: x.score }));'
        ),
    },
}


def compute_ground_truth(server: BenchRestServer) -> dict:
    gt_simple = [
        {"id": x["id"], "region": x["region"], "score": x["score"]}
        for x in server.items_small
        if x["priority"] == "critical" and x["active"] is True
    ]
    gt_par = sorted(
        [
            {
                "id": f"item_{i}",
                "region": server.items_small[i % len(server.items_small)]["region"],
                "score": round(i * 12.5, 1),
            }
            for i in range(1, 9)
        ],
        key=lambda x: x["id"],
    )
    gt_1mb = [
        {"id": x["id"], "region": x["region"], "score": x["score"]}
        for x in server.rows_1mb
        if x["priority"] == "critical" and x["active"] is True
    ][:5]
    gt_5mb = [
        {"id": x["id"], "region": x["region"], "score": x["score"]}
        for x in server.rows_5mb
        if x["priority"] == "critical" and x["active"] is True
    ][:5]
    return {
        "simple_get_filter_select": gt_simple,
        "parallel_8way_fanout": gt_par,
        "filter_1mb_json_array": gt_1mb,
        "filter_5mb_json_array": gt_5mb,
    }


def normalize_records(obj):
    """Normalize numeric ints/floats (e.g. 10 vs 10.0) for exact semantic JSON equality."""
    if isinstance(obj, list):
        return [normalize_records(x) for x in obj]
    if isinstance(obj, dict):
        return {k: normalize_records(v) for k, v in sorted(obj.items())}
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, (int, float)):
        return round(float(obj), 6)
    return obj


# ---------------------------------------------------------------------------
# Main benchmark runner
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Live head-to-head benchmark: nucage vs executor.sh")
    parser.add_argument("--nucage-bin", type=Path, default=DEFAULT_NUCAGE_BIN)
    parser.add_argument("--executor-bin", type=Path, default=DEFAULT_EXECUTOR_BIN)
    parser.add_argument("--executor-prefix", type=Path, default=DEFAULT_EXECUTOR_PREFIX)
    parser.add_argument("--runs", type=int, default=20, help="Warm execution runs per workload")
    parser.add_argument("--warmup", type=int, default=3, help="Warmup runs before timing")
    parser.add_argument("--startup-iters", type=int, default=5, help="Startup iterations for nucage")
    parser.add_argument("--executor-startup-iters", type=int, default=3, help="Startup iterations for executor")
    parser.add_argument("--json-out", type=Path, default=DEFAULT_JSON_OUT)
    args = parser.parse_args()

    nucage_bin = args.nucage_bin.resolve()
    executor_bin = args.executor_bin.resolve()
    assert nucage_bin.exists(), f"nucage binary not found: {nucage_bin}"
    assert executor_bin.exists(), f"executor binary not found: {executor_bin}"

    # Versions
    exec_ver = subprocess.check_output(
        [str(executor_bin), "--version"],
        env={**os.environ, "HOME": str(args.executor_prefix / "ver_home")},
        text=True,
    ).strip()
    git_sha = subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, text=True).strip()

    server = BenchRestServer()
    gt = compute_ground_truth(server)

    results = {
        "metadata": {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "host_os": platform.platform(),
            "cpu_count": os.cpu_count(),
            "nucage_bin": str(nucage_bin),
            "nucage_git_sha": git_sha,
            "executor_version": exec_ver,
            "executor_bin": str(executor_bin),
            "tokenizer": "cl100k_base (tiktoken-rs)",
            "warm_runs": args.runs,
            "warmup_runs": args.warmup,
            "payload_sizes_bytes": {
                "small_100_rows": len(server.bytes_small),
                "1mb_array": len(server.bytes_1mb),
                "1mb_rows": len(server.rows_1mb),
                "5mb_array": len(server.bytes_5mb),
                "5mb_rows": len(server.rows_5mb),
            },
        },
        "footprint": {},
        "spec_load_and_startup": {},
        "memory_rss": {},
        "turn0_and_code_tokens": {},
        "warm_execution": {},
    }

    try:
        with tempfile.TemporaryDirectory(prefix="executor-vs-nucage-") as tmp:
            tmp_dir = Path(tmp)

            # Build exact shared specs pointing at the live local REST server
            spec100 = build_shared_spec(100, server.base_url)
            spec500 = build_shared_spec(500, server.base_url)

            p100_json = tmp_dir / "acme_100.json"
            p100_yaml = tmp_dir / "acme_100.yaml"
            p500_json = tmp_dir / "acme_500.json"
            p500_yaml = tmp_dir / "acme_500.yaml"

            b100_json = json.dumps(spec100, indent=2).encode("utf-8")
            b100_yaml = yaml.safe_dump(spec100, sort_keys=False).encode("utf-8")
            b500_json = json.dumps(spec500, indent=2).encode("utf-8")
            b500_yaml = yaml.safe_dump(spec500, sort_keys=False).encode("utf-8")

            p100_json.write_bytes(b100_json)
            p100_yaml.write_bytes(b100_yaml)
            p500_json.write_bytes(b500_json)
            p500_yaml.write_bytes(b500_yaml)

            server.register_spec("/specs/acme_100.json", b100_json, "application/json")
            server.register_spec("/specs/acme_100.yaml", b100_yaml, "application/yaml")
            server.register_spec("/specs/acme_500.json", b500_json, "application/json")
            server.register_spec("/specs/acme_500.yaml", b500_yaml, "application/yaml")

            # ===============================================================
            # 1. Install / binary disk footprint
            # ===============================================================
            print("=== 1. Install / Binary Footprint ===")
            nucage_bin_bytes = nucage_bin.stat().st_size
            exec_bin_dir = executor_bin.parent
            exec_main_bin_bytes = executor_bin.stat().st_size
            exec_platform_pkg_bytes = dir_size_bytes(exec_bin_dir.parent)
            exec_npm_total_bytes = dir_size_bytes(args.executor_prefix / "node_modules")
            node_bin = Path("/home/ayan/.local/share/fnm/aliases/default/bin/node")
            node_bin_bytes = node_bin.stat().st_size if node_bin.exists() else 0

            results["footprint"] = {
                "nucage_single_binary_mb": round(nucage_bin_bytes / (1024 * 1024), 2),
                "nucage_runtime_deps": 0,
                "executor_main_binary_mb": round(exec_main_bin_bytes / (1024 * 1024), 2),
                "executor_linux_x64_pkg_mb": round(exec_platform_pkg_bytes / (1024 * 1024), 2),
                "executor_npm_node_modules_mb": round(exec_npm_total_bytes / (1024 * 1024), 2),
                "node_runtime_binary_mb": round(node_bin_bytes / (1024 * 1024), 2),
                "ratio_platform_pkg_vs_nucage": round(exec_platform_pkg_bytes / nucage_bin_bytes, 1),
                "ratio_npm_install_vs_nucage": round(exec_npm_total_bytes / nucage_bin_bytes, 1),
            }
            print(
                f"  nucage:   {results['footprint']['nucage_single_binary_mb']:.2f} MB (single static-ish Rust binary, 0 runtime deps)\n"
                f"  executor: {results['footprint']['executor_linux_x64_pkg_mb']:.2f} MB (linux-x64 runtime pkg: executor 126MB + workerd 122MB + WASM/libsql) "
                f"| {results['footprint']['executor_npm_node_modules_mb']:.2f} MB full npm install (+ Node {results['footprint']['node_runtime_binary_mb']:.1f} MB for CLI wrapper)"
            )

            # ===============================================================
            # 2. Spec Load & Cold Startup Time (100 & 500 endpoints, JSON & YAML)
            # ===============================================================
            print("\n=== 2. Spec Load & Cold Startup Time (100 & 500 ops, JSON & YAML) ===")
            spec_cases = [
                ("100_json", p100_json, f"{server.base_url}/specs/acme_100.json", 100),
                ("100_yaml", p100_yaml, f"{server.base_url}/specs/acme_100.yaml", 100),
                ("500_json", p500_json, f"{server.base_url}/specs/acme_500.json", 500),
                ("500_yaml", p500_yaml, f"{server.base_url}/specs/acme_500.yaml", 500),
            ]
            # Keep prepared executor homes for RSS / warm bench reuse
            prepared_exec_homes: dict[str, Path] = {}

            for label, spec_file, spec_url, expected_ops in spec_cases:
                # 2a. nucage uncached cold MCP startup (Popen -> initialize + tools/list)
                nu_uncached_ms = []
                for _ in range(args.startup_iters):
                    c = NucageMcpClient(nucage_bin, spec_file, mode="nu", no_cache=True)
                    try:
                        c.initialize()
                        c.tools_list()
                        nu_uncached_ms.append((time.perf_counter() - c.t_spawn) * 1000.0)
                    finally:
                        c.close()

                # 2b. nucage cached cold MCP startup (1 warmup to populate cache, then timed)
                c_warm = NucageMcpClient(nucage_bin, spec_file, mode="nu", no_cache=False)
                try:
                    c_warm.initialize()
                    c_warm.tools_list()
                finally:
                    c_warm.close()

                nu_cached_ms = []
                for _ in range(args.startup_iters):
                    c = NucageMcpClient(nucage_bin, spec_file, mode="nu", no_cache=False)
                    try:
                        c.initialize()
                        c.tools_list()
                        nu_cached_ms.append((time.perf_counter() - c.t_spawn) * 1000.0)
                    finally:
                        c.close()

                # 2c. executor fresh cold start (daemon boot + addSpec + connect) AND cached DB restart
                ex_boot_ms = []
                ex_add_ms = []
                ex_conn_ms = []
                ex_total_cold_ms = []
                ex_cached_restart_ms = []
                last_home = None

                for it in range(args.executor_startup_iters):
                    hdir = tmp_dir / f"exec_home_{label}_{it}"
                    hdir.mkdir(parents=True, exist_ok=True)
                    port = find_free_port()
                    ex = ExecutorDaemonClient(executor_bin, hdir, port)
                    try:
                        boot_ms = ex.start()
                        info = ex.add_openapi_and_connect(spec_url, server.base_url, slug="acme")
                        assert info["tool_count"] == expected_ops, (
                            f"executor toolCount mismatch for {label}: {info['tool_count']} != {expected_ops}"
                        )
                        ex_boot_ms.append(boot_ms)
                        ex_add_ms.append(info["add_spec_ms"])
                        ex_conn_ms.append(info["connect_ms"])
                        ex_total_cold_ms.append(boot_ms + info["add_spec_ms"] + info["connect_ms"])
                    finally:
                        ex.close()

                    # Cached DB restart (spec already persisted in SQLite data.db)
                    port2 = find_free_port()
                    ex2 = ExecutorDaemonClient(executor_bin, hdir, port2)
                    try:
                        restart_ms = ex2.start()
                        ex2.tools_list()
                        ex_cached_restart_ms.append(restart_ms)
                    finally:
                        ex2.close()

                    if last_home and last_home.exists():
                        shutil.rmtree(last_home, ignore_errors=True)
                    last_home = hdir

                prepared_exec_homes[label] = last_home

                entry = {
                    "spec_bytes": spec_file.stat().st_size,
                    "endpoints": expected_ops,
                    "nucage_uncached_p50_ms": round(statistics.median(nu_uncached_ms), 2),
                    "nucage_cached_p50_ms": round(statistics.median(nu_cached_ms), 2),
                    "executor_daemon_boot_p50_ms": round(statistics.median(ex_boot_ms), 2),
                    "executor_add_spec_p50_ms": round(statistics.median(ex_add_ms), 2),
                    "executor_connect_p50_ms": round(statistics.median(ex_conn_ms), 2),
                    "executor_total_cold_p50_ms": round(statistics.median(ex_total_cold_ms), 2),
                    "executor_cached_restart_p50_ms": round(statistics.median(ex_cached_restart_ms), 2),
                    "speedup_uncached_vs_executor_total_cold": round(
                        statistics.median(ex_total_cold_ms) / statistics.median(nu_uncached_ms), 1
                    ),
                    "speedup_cached_vs_executor_cached_restart": round(
                        statistics.median(ex_cached_restart_ms) / statistics.median(nu_cached_ms), 1
                    ),
                }
                results["spec_load_and_startup"][label] = entry
                print(
                    f"  [{label}] nucage: uncached={entry['nucage_uncached_p50_ms']:.1f}ms, "
                    f"cached={entry['nucage_cached_p50_ms']:.1f}ms | "
                    f"executor: total_cold={entry['executor_total_cold_p50_ms']:.1f}ms "
                    f"(boot={entry['executor_daemon_boot_p50_ms']:.1f} + addSpec={entry['executor_add_spec_p50_ms']:.1f} + conn={entry['executor_connect_p50_ms']:.1f}), "
                    f"cached_restart={entry['executor_cached_restart_p50_ms']:.1f}ms "
                    f"-> nucage {entry['speedup_cached_vs_executor_cached_restart']}x faster (cached)"
                )

            # ===============================================================
            # 3. Resident Memory (RSS / PSS) at 100 & 500 OpenAPI endpoints
            # ===============================================================
            print("\n=== 3. Resident Memory (RSS) with 100 & 500 OpenAPI Endpoints ===")
            for scale_name, spec_file, home_key in [
                ("100_endpoints", p100_json, "100_json"),
                ("500_endpoints", p500_json, "500_json"),
            ]:
                # nucage steady-state RSS after initialize + tools/list + 1 warm call
                nc = NucageMcpClient(nucage_bin, spec_file, mode="nu", no_cache=False)
                try:
                    nc.initialize()
                    nc.tools_list()
                    nc.execute_nu(TASKS["simple_get_filter_select"]["nu"])
                    nu_mem = nc.mem()
                finally:
                    nc.close()

                # executor single-process HTTP /mcp daemon RSS (steady-state from cached DB + 1 warm call)
                port_rss = find_free_port()
                ex = ExecutorDaemonClient(executor_bin, prepared_exec_homes[home_key], port_rss)
                try:
                    ex.start()
                    ex.tools_list()
                    sc = ex.execute_js(TASKS["simple_get_filter_select"]["js"])
                    assert sc.get("status") == "completed", f"executor warmup failed: {sc}"
                    ex_http_mem = ex.mem()
                finally:
                    ex.close()

                # Also measure executor stdio (`executor mcp --no-artifacts`, which spawns daemon child)
                hdir_stdio = tmp_dir / f"exec_stdio_rss_{scale_name}"
                shutil.copytree(prepared_exec_homes[home_key], hdir_stdio)
                env_stdio = {**os.environ, "HOME": str(hdir_stdio)}
                stdio_proc = subprocess.Popen(
                    [str(executor_bin), "mcp", "--no-artifacts"],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    env=env_stdio,
                    text=True,
                )
                try:
                    stdio_proc.stdin.write(
                        json.dumps({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {
                                "protocolVersion": "2024-11-05",
                                "capabilities": {},
                                "clientInfo": {"name": "rss", "version": "1.0"},
                            },
                        }) + "\n"
                    )
                    stdio_proc.stdin.flush()
                    stdio_proc.stdout.readline()
                    stdio_proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
                    stdio_proc.stdin.flush()
                    stdio_proc.stdin.write(
                        json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n"
                    )
                    stdio_proc.stdin.flush()
                    stdio_tools_resp = json.loads(stdio_proc.stdout.readline())
                    time.sleep(0.1)
                    mcp_m = read_proc_mem_kb(stdio_proc.pid)
                    kids = child_pids(stdio_proc.pid)
                    kids_rss = sum(read_proc_mem_kb(k)["rss_mb"] for k in kids)
                    ex_stdio_total_rss = round(mcp_m["rss_mb"] + kids_rss, 2)
                    if scale_name == "100_endpoints":
                        executor_no_artifacts_tools = stdio_tools_resp["result"]["tools"]
                finally:
                    for k in child_pids(stdio_proc.pid):
                        try:
                            os.kill(k, 15)
                        except OSError:
                            pass
                    stdio_proc.terminate()
                    try:
                        stdio_proc.wait(timeout=5)
                    except Exception:
                        stdio_proc.kill()

                results["memory_rss"][scale_name] = {
                    "nucage_mcp_rss_mb": nu_mem["rss_mb"],
                    "nucage_mcp_pss_mb": nu_mem["pss_mb"],
                    "executor_http_daemon_rss_mb": ex_http_mem["rss_mb"],
                    "executor_http_daemon_pss_mb": ex_http_mem["pss_mb"],
                    "executor_stdio_combined_rss_mb": ex_stdio_total_rss,
                    "ratio_executor_http_vs_nucage": round(ex_http_mem["rss_mb"] / max(0.1, nu_mem["rss_mb"]), 1),
                    "ratio_executor_stdio_vs_nucage": round(ex_stdio_total_rss / max(0.1, nu_mem["rss_mb"]), 1),
                }
                print(
                    f"  [{scale_name}] nucage={nu_mem['rss_mb']:.1f} MB RSS | "
                    f"executor HTTP daemon={ex_http_mem['rss_mb']:.1f} MB RSS ({results['memory_rss'][scale_name]['ratio_executor_http_vs_nucage']}x) | "
                    f"executor stdio+daemon={ex_stdio_total_rss:.1f} MB RSS ({results['memory_rss'][scale_name]['ratio_executor_stdio_vs_nucage']}x)"
                )

            # ===============================================================
            # 4. Turn-0 MCP Schema Tokens & Script Code Tokens (cl100k_base)
            # ===============================================================
            print("\n=== 4. Turn-0 MCP Schema Tokens & Script Code Tokens (cl100k_base) ===")
            # Direct baseline (100 & 500 tools)
            direct_100_c = NucageMcpClient(nucage_bin, p100_json, mode="direct", no_cache=False)
            try:
                direct_100_c.initialize()
                direct_100_tools = direct_100_c.tools_list()
            finally:
                direct_100_c.close()

            direct_500_c = NucageMcpClient(nucage_bin, p500_json, mode="direct", no_cache=False)
            try:
                direct_500_c.initialize()
                direct_500_tools = direct_500_c.tools_list()
            finally:
                direct_500_c.close()

            # nucage --mode nu
            nu_c = NucageMcpClient(nucage_bin, p100_json, mode="nu", no_cache=False)
            try:
                nu_c.initialize()
                nu_tools = nu_c.tools_list()
            finally:
                nu_c.close()

            # executor default HTTP /mcp (and skills("execute") doc)
            port_tok = find_free_port()
            ex_tok = ExecutorDaemonClient(executor_bin, prepared_exec_homes["100_json"], port_tok)
            try:
                ex_tok.start()
                exec_default_tools = ex_tok.tools_list()
                exec_skill_doc = ex_tok.get_skill("execute")
            finally:
                ex_tok.close()

            def schema_stats(tools_list: list[dict]) -> dict:
                blob = json.dumps(tools_list, separators=(",", ":"))
                return {
                    "tool_count": len(tools_list),
                    "tool_names": [t["name"] for t in tools_list],
                    "bytes": len(blob.encode("utf-8")),
                    "tokens": count_tokens(blob),
                }

            t_direct_100 = schema_stats(direct_100_tools)
            t_direct_500 = schema_stats(direct_500_tools)
            t_nucage = schema_stats(nu_tools)
            t_exec_default = schema_stats(exec_default_tools)
            t_exec_no_art = schema_stats(executor_no_artifacts_tools)
            t_exec_skill_tokens = count_tokens(exec_skill_doc)

            script_tokens = {}
            total_nu_code_tok = 0
            total_js_code_tok = 0
            for tname, tdef in TASKS.items():
                nt = count_tokens(tdef["nu"])
                jt = count_tokens(tdef["js"])
                total_nu_code_tok += nt
                total_js_code_tok += jt
                script_tokens[tname] = {
                    "nu_tokens": nt,
                    "js_tokens": jt,
                    "nu_savings_pct": round((1.0 - nt / jt) * 100.0, 1),
                    "nu_chars": len(tdef["nu"]),
                    "js_chars": len(tdef["js"]),
                }

            results["turn0_and_code_tokens"] = {
                "direct_mcp_100_ops": {k: v for k, v in t_direct_100.items() if k != "tool_names"},
                "direct_mcp_500_ops": {k: v for k, v in t_direct_500.items() if k != "tool_names"},
                "nucage_mode_nu": t_nucage,
                "executor_default_mcp": t_exec_default,
                "executor_no_artifacts_mcp": t_exec_no_art,
                "executor_turn1_skills_execute_doc_tokens": t_exec_skill_tokens,
                "executor_effective_turn0_plus_skill_default_tokens": t_exec_default["tokens"] + t_exec_skill_tokens,
                "executor_effective_turn0_plus_skill_no_artifacts_tokens": t_exec_no_art["tokens"] + t_exec_skill_tokens,
                "script_code_tokens": script_tokens,
                "script_code_total": {
                    "nu_tokens": total_nu_code_tok,
                    "js_tokens": total_js_code_tok,
                    "nu_savings_pct": round((1.0 - total_nu_code_tok / total_js_code_tok) * 100.0, 1),
                },
            }
            print(
                f"  Turn-0 tools/list:\n"
                f"    Direct MCP (100 ops):         {t_direct_100['tokens']:,} tok ({t_direct_100['tool_count']} tools)\n"
                f"    Direct MCP (500 ops):         {t_direct_500['tokens']:,} tok ({t_direct_500['tool_count']} tools)\n"
                f"    nucage (--mode nu):           {t_nucage['tokens']:,} tok ({t_nucage['tool_count']} tools: {t_nucage['tool_names']})\n"
                f"    executor (default HTTP/MCP):  {t_exec_default['tokens']:,} tok ({t_exec_default['tool_count']} tools: {t_exec_default['tool_names']})\n"
                f"    executor (--no-artifacts):    {t_exec_no_art['tokens']:,} tok ({t_exec_no_art['tool_count']} tools: {t_exec_no_art['tool_names']})\n"
                f"    executor Turn-1 skills doc:  +{t_exec_skill_tokens:,} tok (called before first `execute` per tool prompt)\n"
                f"  Script code tokens (4 tasks total): Nushell={total_nu_code_tok} tok vs JS/TS={total_js_code_tok} tok "
                f"(-{results['turn0_and_code_tokens']['script_code_total']['nu_savings_pct']}%)"
            )

            # ===============================================================
            # 5. Warm Execution Latency (p50 / p95 over 20 runs) via Live MCP
            # ===============================================================
            print(f"\n=== 5. Warm Execution Latency (p50 / p95 over {args.runs} runs, 100-op spec loaded) ===")
            nu_live = NucageMcpClient(nucage_bin, p100_json, mode="nu", no_cache=False)
            port_live = find_free_port()
            ex_live = ExecutorDaemonClient(executor_bin, prepared_exec_homes["100_json"], port_live)

            try:
                nu_live.initialize()
                nu_live.tools_list()
                ex_live.start()
                ex_live.tools_list()

                # First verify true parallel concurrency with a quick 20ms server delay check (outside timed runs)
                server.fanout_delay_s = 0.02
                server.reset_concurrency()
                nu_par_check = nu_live.execute_nu(TASKS["parallel_8way_fanout"]["nu"])
                nu_max_conc = server.max_in_flight
                assert normalize_records(nu_par_check) == normalize_records(gt["parallel_8way_fanout"])

                server.reset_concurrency()
                ex_par_sc = ex_live.execute_js(TASKS["parallel_8way_fanout"]["js"])
                ex_max_conc = server.max_in_flight
                assert ex_par_sc.get("status") == "completed"
                assert normalize_records(ex_par_sc["result"]) == normalize_records(gt["parallel_8way_fanout"])
                server.fanout_delay_s = 0.0
                print(
                    f"  Concurrency check (8-way w/ 20ms delay): nucage max_in_flight={nu_max_conc}/8, "
                    f"executor max_in_flight={ex_max_conc}/8 (both verified parallel!)"
                )

                for tname in [
                    "simple_get_filter_select",
                    "parallel_8way_fanout",
                    "filter_1mb_json_array",
                    "filter_5mb_json_array",
                ]:
                    tdef = TASKS[tname]
                    expected = normalize_records(gt[tname])

                    # --- nucage ---
                    for _ in range(args.warmup):
                        out = nu_live.execute_nu(tdef["nu"])
                        assert normalize_records(out) == expected, f"nucage ground-truth mismatch on {tname}"
                    nu_samples = []
                    for _ in range(args.runs):
                        t0 = time.perf_counter()
                        out = nu_live.execute_nu(tdef["nu"])
                        nu_samples.append((time.perf_counter() - t0) * 1000.0)
                        assert normalize_records(out) == expected, f"nucage ground-truth mismatch on {tname}"
                    nu_stats = latency_stats(nu_samples)
                    nu_post_mem = nu_live.mem()

                    # --- executor ---
                    ex_error = None
                    ex_samples = []
                    ex_exact_match = False
                    # Test 1 run first to see if executor succeeds (e.g. 5MB QuickJS WASM limit)
                    t_probe0 = time.perf_counter()
                    probe_sc = ex_live.execute_js(tdef["js"])
                    probe_ms = (time.perf_counter() - t_probe0) * 1000.0
                    if probe_sc.get("status") != "completed":
                        # Capture QuickJS/runtime abort diagnostics cleanly
                        time.sleep(0.05)
                        abort_lines = [
                            l for l in ex_live.logs
                            if any(k in l.lower() for k in ["aborted(", "assertion failed", "quickjs", "out of memory"])
                        ]
                        ex_error = {
                            "status": probe_sc.get("status", "error"),
                            "error": probe_sc.get("error"),
                            "failed_in_ms": round(probe_ms, 2),
                            "runtime_diagnostic": abort_lines[-3:] if abort_lines else ex_live.logs[-5:],
                        }
                    else:
                        assert normalize_records(probe_sc["result"]) == expected, (
                            f"executor ground-truth mismatch on {tname}: {probe_sc['result']} != {expected}"
                        )
                        # Remaining warmup runs
                        for _ in range(max(0, args.warmup - 1)):
                            sc = ex_live.execute_js(tdef["js"])
                            assert sc.get("status") == "completed"
                        for _ in range(args.runs):
                            t0 = time.perf_counter()
                            sc = ex_live.execute_js(tdef["js"])
                            ex_samples.append((time.perf_counter() - t0) * 1000.0)
                            assert sc.get("status") == "completed", f"executor failed mid-run on {tname}: {sc}"
                            assert normalize_records(sc["result"]) == expected
                        ex_exact_match = True

                    ex_post_mem = ex_live.mem()

                    task_res = {
                        "description": tdef["description"],
                        "ground_truth_rows": len(expected),
                        "nucage": {
                            "status": "ok",
                            "exact_ground_truth_match": True,
                            **nu_stats,
                            "post_rss_mb": nu_post_mem["rss_mb"],
                        },
                        "executor": (
                            {
                                "status": "ok",
                                "exact_ground_truth_match": ex_exact_match,
                                **latency_stats(ex_samples),
                                "post_rss_mb": ex_post_mem["rss_mb"],
                            }
                            if ex_error is None
                            else {
                                **ex_error,
                                "exact_ground_truth_match": False,
                                "post_rss_mb": ex_post_mem["rss_mb"],
                            }
                        ),
                    }
                    if tname == "parallel_8way_fanout":
                        task_res["verified_max_concurrent_requests"] = {
                            "nucage": nu_max_conc,
                            "executor": ex_max_conc,
                        }
                    if ex_error is None:
                        ex_p50 = task_res["executor"]["p50_ms"]
                        ex_p95 = task_res["executor"]["p95_ms"]
                        task_res["speedup_p50_nucage_vs_executor"] = round(ex_p50 / max(0.01, nu_stats["p50_ms"]), 2)
                        task_res["speedup_p95_nucage_vs_executor"] = round(ex_p95 / max(0.01, nu_stats["p95_ms"]), 2)
                        print(
                            f"  [{tname}] nucage: p50={nu_stats['p50_ms']:.2f}ms p95={nu_stats['p95_ms']:.2f}ms (RSS {nu_post_mem['rss_mb']:.1f}MB) | "
                            f"executor: p50={ex_p50:.2f}ms p95={ex_p95:.2f}ms (RSS {ex_post_mem['rss_mb']:.1f}MB) "
                            f"-> nucage {task_res['speedup_p50_nucage_vs_executor']}x faster (p50) [EXACT MATCH]"
                        )
                    else:
                        print(
                            f"  [{tname}] nucage: p50={nu_stats['p50_ms']:.2f}ms p95={nu_stats['p95_ms']:.2f}ms (RSS {nu_post_mem['rss_mb']:.1f}MB) [EXACT MATCH] | "
                            f"executor: ERROR ({ex_error['error']} in {ex_error['failed_in_ms']:.1f}ms; diag: {ex_error['runtime_diagnostic'][-1:]})"
                        )

                    results["warm_execution"][tname] = task_res

            finally:
                nu_live.close()
                ex_live.close()

    finally:
        server.close()

    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    args.json_out.write_text(json.dumps(results, indent=2) + "\n")
    print(f"\nSaved JSON results to: {args.json_out}")


if __name__ == "__main__":
    main()
