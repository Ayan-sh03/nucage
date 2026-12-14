# nucage

`nucage` runs a sandboxed Nushell engine inside Rust and bridges upstream MCP servers.
Instead of sending 100 tool schemas to an LLM, it exposes two tools: `search_tools` and `execute_nu`.
The agent runs one Nushell pipeline, and `nucage` returns only the final JSON.

## Benchmarks

Run `./target/release/nucage bench` to measure tokens (`cl100k_base`), speed, and RSS against Node.js `v22.14.0`.
Both `nucage` and JS Code Mode (`node:vm`) use the same tool index and a 10-second sandbox.

### 6-task GitHub API benchmark

| Metric | Direct MCP | `nucage` (Nu) | JS (`node:vm`) | Nu vs others |
|---|---:|---:|---:|---|
| Schema tokens (6× turn-0) | 5,418 | 2,874 | 2,766 | 47.0% less vs Direct |
| Script / arg tokens | 200 | **211** | 419 | **49.6% less vs JS** |
| Tool output tokens | 7,602 | **149** | 149 | **98.0% less vs Direct** |
| **Total context tokens** | **13,220** | **3,234** | **3,334** | **75.5% vs Direct, 3.0% vs JS** |
| Agent turns (pass rate) | 12 (6/6) | **6 (6/6)** | 6 (6/6) | 2× fewer turns |
| Warm p50 (6-task avg) | — | **168 µs** | 737 µs (537 µs in-V8) | **4.4× faster** |
| Cold start — `1 + 1` p50 | — | **3.71 ms** | 21.54 ms | **5.8× faster** |
| Cold start — `pr_triage` p50 | — | **3.45 ms** | 31.90 ms | **9.2× faster** |
| Resident memory (RSS) | — | **9.6 MB** | 79.9 MB | **8.3× smaller** |

### Scale: 10–250 tools and 1–5 MB payloads

Above 30 tools, `nucage` replaces inline signatures with short namespace summaries.

| Tools (namespaces) | Direct tok | `nucage` tok | JS tok | Nu savings vs Direct |
|---|---:|---:|---:|---:|
| 10 (1) | 903 | 479 | 461 | 47.0% |
| 50 (5) | 4,591 | 405 | 354 | 91.2% |
| 100 (10) | 9,228 | 597 | 551 | **93.5%** |
| 250 (25) | 23,298 | 1,185 | 1,155 | **94.9%** |

| Payload (rows) | Direct tok | `nucage` tok | JS tok | Nu savings | Nu p50 | JS p50 (in-V8) |
|---|---:|---:|---:|---:|---:|---:|
| 1 MB (2,147) | 257,260 | **619** | 650 | **99.76%** | 7.80 ms (128 MB/s) | 1.48 ms (0.89 ms) |
| 5 MB (10,726) | 1,281,593 | **619** | 650 | **99.95%** | 48.50 ms (103 MB/s) | 2.14 ms (1.81 ms) |

JS runs faster on 1–5 MB payloads because V8 filters pre-parsed objects.
`nucage` converts each JSON row into typed Nushell values on every call.

## Quick start

Install Rust 1.90 or newer, then build the release binary:

```bash
cargo build --release
```

Run a Nushell pipeline from a string, a file, or stdin:

```bash
./target/release/nucage exec --script 'github list-prs --repo "acme/api" --state open | where not draft | first 5 | select number title author'
./target/release/nucage exec --file script.nu
echo '1 + 2' | ./target/release/nucage exec
```

List or search the tool catalog:

```bash
./target/release/nucage tools
./target/release/nucage tools pr
```

Start the MCP server over stdio:

```bash
./target/release/nucage mcp --mode nu      # Exposes search_tools and execute_nu
./target/release/nucage mcp --mode direct  # Exposes every upstream tool directly
```

Run the benchmark suite:

```bash
./target/release/nucage bench              # Runs 6-task and scale benchmarks
./target/release/nucage bench --scale      # Runs only the scale benchmark
./target/release/nucage bench --no-scale   # Runs only the 6-task benchmark
```

## Upstream MCP servers

Define `stdio` or Streamable `http` servers in a JSON file:

```json
{
  "servers": {
    "everything": {
      "type": "stdio",
      "command": ["npx", "-y", "@modelcontextprotocol/server-everything"]
    },
    "remote": {
      "type": "http",
      "url": "https://example.com/mcp",
      "headers": {
        "Authorization": "Bearer YOUR_TOKEN"
      }
    }
  }
}
```

Pass the config file with `--upstreams`:

```bash
./target/release/nucage tools --upstreams examples/upstreams.json
./target/release/nucage exec --upstreams examples/upstreams.json --script 'everything echo --message "hello"'
./target/release/nucage mcp --mode nu --upstreams examples/upstreams.json
```

`nucage` reads `tools/list` from each server and registers tools under that server name.
Each upstream tool call times out after 15 seconds by default.
Set `NUCAGE_UPSTREAM_TIMEOUT_SECS` to change the upstream timeout.

## Sandbox rules

`nucage` runs Nushell in-process and never spawns a `nu` subprocess.

- **Pure allowlist**: The engine adds only pure data commands (`where`, `select`, `sort-by`, `group-by`, `par-each`, `join`, `math *`, `str *`). It excludes file, process, network, and plugin commands.
- **Pre-parse and AST blocks**: A pre-parse check rejects `use`, `source`, `source-env`, `overlay`, and `export`. An AST walker rejects external calls (`^cmd`) and file redirections (`o>`, `e>`, `o+e>`).
- **Hard timeout**: Nushell `Signals` stop any script after 10 seconds with zero leftover CPU use.
- **Output cap**: `nucage` truncates output past 32 KiB on UTF-8 boundaries and returns valid JSON.
- **Clean state**: Every call runs on a fresh `Stack` and returns structured `miette` error diagnostics.

## Repo map

```text
src/sandbox.rs     Embedded Nushell engine, allowlist, AST checks, Signals timeout, miette errors
src/value.rs       JSON and Nushell value conversion
src/data.rs        Tool catalog, search ranking, compact tool index, Nu and JS meta-tool schemas
src/mcp.rs         stdio MCP server (--mode nu and --mode direct)
src/upstream.rs    Upstream MCP client bridge (stdio, Streamable HTTP, call timeouts)
src/bench.rs       6-task and scale benchmark harness
src/agent_bench.rs OpenCode end-to-end LLM benchmark
src/main.rs        CLI commands and logging setup
bench/             Mock GitHub data, tasks, Node.js node:vm runner, saved results
examples/          Sample upstream MCP server config
```
