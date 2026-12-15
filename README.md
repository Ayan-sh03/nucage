# nucage

`nucage` runs a sandboxed Nushell engine inside Rust and bridges upstream MCP servers.
Instead of sending 100 tool schemas to an LLM, it exposes two tools: `search_tools` and `execute_nu`.
The agent runs one Nushell pipeline, and `nucage` returns only the final JSON.

## Benchmarks

### Real-world live LLM benchmark (60 tools, 5 services)

Run `./target/release/nucage agent-bench --suite real` to test real OpenCode sessions (`opencode-go/deepseek-v4.1-flash`) on 60 MCP tools across 5 namespaces (`github`, `linear`, `ci`, `incidents`, `cloud`), 686 KB of noisy enterprise JSON, and 8 cross-service tasks.
Above 30 tools, both `nucage` and OpenCode JS must search for tools before running code.

| Mode | Pass | Prompt tok | Turns | Calls | Errs | Savings |
|---|---:|---:|---:|---:|---:|---|
| Direct MCP | 8/8 | 374,089 | 19 | 38 | 0 | — |
| OpenCode JS Code Mode | 8/8 | 308,756 | 33 | 25 | 2 | 17.5% vs Direct |
| **`nucage` (Nu)** | **8/8** | **75,855** | **32** | **29** | **4** | **79.7% vs Direct, 75.4% vs JS** |

```mermaid
xychart-beta
    title "60-tool live LLM prompt tokens (thousands)"
    x-axis ["Direct MCP", "OpenCode JS", "nucage (Nu)"]
    y-axis "Prompt tokens (k)" 0 --> 400
    bar [374.1, 308.8, 75.9]
```

| Task | Direct tok | OpenCode JS tok | `nucage` tok | Nu vs Direct |
|---|---:|---:|---:|---:|
| `flaky_ci_prs` | 46,955 | 40,661 | **7,072** | -84.9% |
| `incident_hotspots` | 75,494 | 42,664 | **14,762** | -80.4% |
| `platform_urgent_tickets` | 32,715 | 49,139 | **9,703** | -70.3% |
| `deploy_regressions` | 27,358 | 18,633 | **6,733** | -75.4% |
| `heavy_contributors` | 30,103 | 39,579 | **10,800** | -64.1% |
| `slow_ci_workflows` | 32,355 | 48,453 | **6,282** | -80.6% |
| `stale_security_issues` | 19,510 | 10,669 | **8,913** | -54.3% |
| `team_ops_summary` | 109,599 | 58,958 | **11,590** | **-89.4%** |

```mermaid
xychart-beta
    title "Per-task prompt tokens - Direct MCP (bar) vs nucage (line)"
    x-axis ["flaky_ci", "incidents", "urgent_tix", "deploys", "heavy_dev", "slow_ci", "stale_sec", "team_ops"]
    y-axis "Prompt tokens (k)" 0 --> 120
    bar [47.0, 75.5, 32.7, 27.4, 30.1, 32.4, 19.5, 109.6]
    line [7.1, 14.8, 9.7, 6.7, 10.8, 6.3, 8.9, 11.6]
```

On the hardest 3-service join (`team_ops_summary`), `nucage` drops prompt tokens from 109,599 to 11,590 (-89.4%).
On the 10-tool live LLM suite (`agent-bench`), `nucage` passes 6/6 with 0 errors in 31,572 prompt tokens (20.6% less vs Direct 39,765; 31.7% less vs OpenCode JS 46,231).

### 6-task GitHub API benchmark

Run `./target/release/nucage bench` to measure tokens (`cl100k_base`), speed, and RSS against Node.js `v22.14.0`.
Both `nucage` and JS Code Mode (`node:vm`) use the same tool index and a 10-second sandbox.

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

```mermaid
xychart-beta
    title "Turn-0 schema tokens - Direct MCP (bar) vs nucage (line)"
    x-axis ["10 tools", "50 tools", "100 tools", "250 tools"]
    y-axis "Schema tokens" 0 --> 25000
    bar [903, 4591, 9228, 23298]
    line [479, 405, 597, 1185]
```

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
./target/release/nucage bench                      # Runs 6-task and scale benchmarks
./target/release/nucage bench --scale              # Runs only the scale benchmark
./target/release/nucage bench --no-scale           # Runs only the 6-task benchmark
./target/release/nucage agent-bench                # Runs 10-tool live LLM benchmark
./target/release/nucage agent-bench --suite real   # Runs 60-tool live LLM benchmark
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
