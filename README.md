# nucage

`nucage` runs a sandboxed Nushell engine inside Rust and bridges MCP servers, OpenAPI specs, and REST APIs.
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

### Live head-to-head vs `executor.sh` (`v1.6.11`, QuickJS/WASM)

Run `python3 bench/executor_vs_nucage.py` to test both runtimes live against the same local HTTP/1.1 REST API and 100/500-endpoint OpenAPI 3.0.3 specs.

| Metric | `nucage` | `executor v1.6.11` | `nucage` advantage |
|---|---:|---:|---|
| 100-op YAML startup (cold / cached) | **6.9 ms / 4.7 ms** | 968.1 ms / 582.8 ms | **140× / 124× faster** |
| 500-op JSON startup (cold / cached) | **14.6 ms / 9.7 ms** | 1,334.3 ms / 563.2 ms | **91.6× / 58.0× faster** |
| Warm MCP GET + filter (p50) | **0.80 ms** | 19.08 ms | **23.9× faster** |
| Warm MCP 8-way parallel fan-out (p50) | **2.62 ms** | 41.86 ms | **16.0× faster** |
| Warm MCP 1 MB array → `first 5` (p50) | **1.08 ms** | 38.75 ms | **35.9× faster** |
| Warm MCP 5 MB array → `first 5` (p50) | **2.77 ms** (39 MB RSS) | crashed (194 ms, QuickJS GC abort) | **~70× faster, 0 crashes** |
| Steady-state RSS (100 / 500 ops) | **19.3 / 27.5 MB** | 220.6 / 222.3 MB (daemon) | **8.1× – 11.4× smaller** |
| Turn-0 schema tokens (100 / 500 ops) | **423 tok** (2 tools) | 2,330 tok (7 tools) | **5.5× fewer** |
| Script code tokens (4 tasks) | **111 tok** (Nu) | 356 tok (JS/TS) | **-68.8% code tokens** |

### Micro-runtime, scale, and chaos (`nucage bench` & `nucage chaos`)

Run `./target/release/nucage bench` against Node.js `v22.14.0` (`node:vm`) and `./target/release/nucage chaos` for the 8-scenario resilience battery (134/134 checks).

| Metric | `nucage` (Nu) | Node.js `v22.14.0` (`node:vm`) | `nucage` vs Node |
|---|---:|---:|---|
| 6-task total context tokens | **3,234** (211 code tok) | 3,334 (419 code tok) | **-49.6% code tok** (-75.5% vs Direct) |
| Warm execution p50 (cached / uncached) | **20 µs** / **49 µs** | 740 µs (528 µs in-V8) | **37× / 15× faster** |
| 250-tool catalog exec p50 (cached) | **14 µs** | 691 µs (498 µs in-V8) | **49× faster** |
| 20 MB short-circuit (`first 5`, preloaded) | **10 µs** | 1.86 ms | **186× faster** |
| 50 MB runaway output → 32 KiB cap | **137 µs** (0 MB RSS delta) | — | valid UTF-8 JSON |
| 16-thread concurrent throughput | **87,155 QPS** (p50 31 µs) | — | 2,000/2,000 pass |
| Cold start (`pr_triage`) / RSS | **3.89 ms** / **11.0 MB** | 32.24 ms / 81.0 MB | **8.3× faster / 7.4× smaller** |

```mermaid
xychart-beta
    title "Turn-0 schema tokens - Direct MCP (bar) vs nucage (line)"
    x-axis ["10 tools", "50 tools", "100 tools", "250 tools"]
    y-axis "Schema tokens" 0 --> 25000
    bar [903, 4591, 9228, 23298]
    line [479, 405, 597, 1185]
```

On full-DOM `JSON.parse` + full sort over 5–20 MB payloads, V8 JIT remains faster than full-table Nu sorting (`nucage bench --scale` reports both honestly).
On lazy `first N` pipelines, `nucage` deserializes JSON array elements one-by-one straight into Nushell values (`NuValueSeed`) and stops immediately.

## Quick start

Install Rust 1.90 or newer, then build the release binary:

```bash
cargo build --release
```

### 1. Zero-config live REST queries (`--allow-host`, no spec needed)

Grant read-only `http get` access to exact domains without writing an OpenAPI file:

```bash
./target/release/nucage exec \
  --allow-host api.openalex.org \
  --timeout-secs 20 \
  --audit \
  --script 'http get "https://api.openalex.org/works?per-page=3" | get results | select title cited_by_count'
```

`--allow-host` uses HTTP/2 + bomb-safe `gzip`, enforces SSRF checks, and blocks every unlisted host.
`--audit` prints compact JSON metrics (`upstream_calls`, `hosts`, `response_bytes`, `output_bytes`, `elapsed_ms`) to stderr while stdout stays pure JSON.

### 2. Read-only local files (`--input`, keeps `open` blocked)

Preload host files (JSON, YAML, CSV, or text, up to 16 MiB) into immutable `$inputs.<name>`:

```bash
./target/release/nucage exec \
  --input report=@report.json \
  --input rows=@metrics.csv \
  --input tag=v1 \
  --script '{tag: $inputs.tag, total: ($inputs.rows | length), first_row: ($inputs.report | first)}'
```

### 3. OpenAPI specs (`--openapi`) and lightweight `"type": "rest"` configs

Load any OpenAPI 3.0/3.1 JSON or YAML file or URL directly (defaults to `read_only: true`, GET/HEAD only; pass `--allow-writes` to enable mutations):

```bash
./target/release/nucage tools --openapi petstore.yaml --validate
./target/release/nucage tools --openapi petstore.yaml --example
./target/release/nucage exec --openapi gh=github-openapi.json --timeout-secs 20 --file query.nu
./target/release/nucage mcp --mode nu --openapi petstore.yaml
```

Or mix MCP (`stdio`, `http`), OpenAPI (`openapi`), and 5-line REST shorthand (`rest`) in one `upstreams.json`:

```json
{
  "servers": {
    "hn": {
      "type": "rest",
      "base_url": "https://hn.algolia.com/api/v1",
      "timeout_ms": 15000,
      "max_concurrency": 6,
      "endpoints": {
        "search": "GET /search?query&tags&numericFilters&hitsPerPage:int"
      }
    },
    "github": {
      "type": "openapi",
      "spec": "https://example.com/openapi.json",
      "headers": { "Authorization": "Bearer ${GITHUB_TOKEN}" },
      "read_only": true,
      "max_concurrency": 4,
      "max_retries": 1
    },
    "everything": {
      "type": "stdio",
      "command": ["npx", "-y", "@modelcontextprotocol/server-everything"]
    },
    "remote_mcp": {
      "type": "http",
      "url": "https://example.com/mcp",
      "headers": { "Authorization": "Bearer ${MCP_TOKEN}" }
    }
  }
}
```

Pass `--upstreams upstreams.json` to `tools`, `exec`, or `mcp`.
`${ENV_VAR}` values resolve on the host, never enter `$env`, and are `[REDACTED]` in error responses.
HTTP 429 and rate-limit 403 responses retry short (`<= 3s`) `GET`/`HEAD` backoffs or return structured `{"kind":"rate_limited","reset_in_secs":...,"hint":...}`.

### 4. MCP server and benchmarks

```bash
./target/release/nucage mcp --mode nu --upstreams examples/upstreams.json --timeout-secs 20
./target/release/nucage bench                      # 6-task + scale benchmarks
./target/release/nucage chaos                      # 8-scenario security & DoS battery
./target/release/nucage agent-bench --suite real   # 60-tool live LLM benchmark
```

## Nushell quick tips

- **`first` vs `first N`**: `first` returns one record; `first 1` returns a 1-element list.
- **Parallel I/O**: `par-each` defaults to 16 threads (capped `1..=32`) — flatten independent API calls into one `par-each` wave.
- **Empty-list math & missing fields**: guard empty lists (`if ($x | is-empty) { 0 } else { $x | math sum }`) and use optional access (`$row.field? | default 0`).
- **Flag names**: camelCase OpenAPI/REST params map to `--kebab-case` (for example, `numericFilters` becomes `--numeric-filters`).

## Sandbox rules

`nucage` runs Nushell in-process and never spawns a `nu` subprocess.

- **Pure allowlist**: registers only audited data commands (`where`, `select`, `sort-by`, `group-by`, `par-each`, `join`, `math *`, `str *`). No filesystem, process, plugin, or default network commands exist in `EngineState`.
- **Pre-parse and AST blocks**: rejects `use`, `source`, `source-env`, `overlay`, `export`, external calls (`^cmd`), and file redirections (`o>`, `e>`, `o+e>`).
- **Hard limits**: Nushell `Signals` stop scripts after `--timeout-secs` / `NUCAGE_TIMEOUT_SECS` (default 10s) with structured `kind: "timeout"` JSON and zero CPU leak; `AllocGuard`/`AllocDebugger` cap memory bombs across Rayon threads (`4 MiB` strings / `250k` items); recursion depth caps at 64; output caps at 32 KiB valid UTF-8 JSON.
- **SSRF and path guards**: HTTP/OpenAPI calls block loopback, RFC1918, and cloud metadata IPs (`169.254/16`, including via 302 redirects) unless `--allow-private-net` / `NUCAGE_ALLOW_PRIVATE_NET=1` is set, and reject path-traversal dot segments (`..`, `.`).
