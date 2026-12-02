Sandboxed Nushell Code Mode — Status

Every item below is prefixed with DONE or NOT DONE.

## Scope

- DONE: Build the runtime in Rust with an embedded Nushell engine.
- DONE: Expose 2 tools to the agent: `search_tools` and `execute_nu`.
- DONE: Register 0 OS, filesystem, process, or network commands in the sandbox.
- DONE: Measure 3 metrics: input tokens, agent turns, and task pass rate.

## How the system works

- DONE: Load upstream MCP schemas at startup by connecting to one or more real MCP servers over stdio.
- DONE: Register upstream-style tools as typed Nushell commands with flags and help text.
- DONE: Expose only `search_tools` and `execute_nu` over MCP.
- DONE: Run one Nushell script in the sandbox and return only the final value.
- DONE: Serialize the final Nushell value to compact JSON.
- DONE: Compare direct tool calls, OpenCode Code Mode, and nucage with OpenCode as the agent.

Example pipeline supported today:

```nu
github list-prs --repo acme/api --state open
| where draft == false
| sort-by updated_at --reverse
| first 5
| select number title author
```

## Technical requirements

| Layer | Crate / component | Status |
|---|---|---|
| Embedded engine | `nu-engine`, `nu-parser`, `nu-protocol` | DONE |
| Safe builtins | `nu-cmd-lang` + explicit `nu-command` allowlist | DONE |
| MCP protocol server | `rmcp` stdio server | DONE |
| Upstream MCP client | `rmcp` client + real stdio server bridge | DONE |
| Remote HTTP upstream | `rmcp` Streamable HTTP client | NOT DONE |
| Async runtime | `tokio` | DONE |
| JSON conversion | `serde_json` | DONE |
| Structured errors | `miette` | NOT DONE |
| Tracing | `tracing` metrics and logs | NOT DONE |

## Sandbox rules

- DONE: Omit all filesystem, process, and network commands from `EngineState`.
- DONE: Block external command calls (`^cmd`) by walking the parsed AST.
- DONE: Reject file-loading commands such as `source`, `use`, `open`, `save`, and `cd`.
- DONE: Create a fresh `Stack` for every `execute_nu` call.
- DONE: Return a timeout error after 10 seconds. The worker thread is not cancelled.
- DONE: Cap output at 32 KiB and tell the agent to filter.
- NOT DONE: Cancel the Nushell evaluation task on timeout.
- NOT DONE: Verify the full command allowlist in an automated test.

## Functional requirements

- DONE: Implement `search_tools(query)` to return matching command names, flags, and examples.
- DONE: Improve `search_tools` matching. Tokenized weighted scoring handles multi-word queries.
- DONE: `search_tools` never returns an empty list. Unknown queries fall back to the compact catalog.
- DONE: `search_tools` returns compact one-line matches. Full schemas only for a single match or `detail: true`.
- DONE: Inline a command index in `execute_nu` for catalogs up to 30 tools, and namespace summaries above that.
- DONE: Add the Nushell cheat sheet to the `execute_nu` description, including “do not pipe into `to json`”.
- DONE: Name the offending token on blocked external calls and suggest quoting it.
- DONE: Convert upstream JSON objects into Nushell records and tables.
- DONE: Connect to real stdio upstream MCP servers and compile their JSON Schemas into typed Nushell commands.
- DONE: Return structured tool results and upstream errors through the Nushell bridge.
- NOT DONE: Return structured `miette` parse errors so the agent can fix syntax in one retry.
- NOT DONE: Log every tool call, execution time, and output byte count with `tracing`.
- NOT DONE: Test that an agent fixes a syntax error on retry.
- NOT DONE: Test a 5 MB upstream payload.
- NOT DONE: Support remote Streamable HTTP upstreams.
- DONE: Add pure commands: `math sum/avg/min/max`, `str trim/contains/downcase/replace`, `split row`, `into int/float/string`, `compact`, `reverse`, and related filters.

## Milestones

### Sandboxed engine MVP

- DONE: Rust crate with `nu-engine`, `nu-parser`, and `nu-cmd-lang`.
- DONE: One or more mock tool commands with typed flags.
- DONE: 10-second timeout.
- DONE: Unit tests pass for valid pipelines.
- DONE: Tests confirm `rm`, `open`, `ls`, `cd`, and `^ls` fail.

### Dynamic MCP bridge

- DONE: `rmcp` server over stdio.
- DONE: Map catalog JSON schemas into Nushell `Signature` definitions.
- DONE: Expose `search_tools` and `execute_nu`.
- DONE: `rmcp` client for real upstream MCP servers over stdio.
- DONE: Load real upstream schemas at startup and compile them into Nushell commands.
- DONE: Integration test starts a real stdio upstream, lists its tools, and calls one.
- DONE: Verified against `@modelcontextprotocol/server-everything` (13 tools).
- NOT DONE: Remote Streamable HTTP upstreams.
- NOT DONE: Test the adaptive catalog path with a real server that has more than 30 tools.
- DONE: Connect OpenCode to the server and run real agent sessions.
- NOT DONE: Run the agent benchmark against a real upstream API.

### Hardening and DX

- DONE: Output size cap.
- NOT DONE: `miette` error formatting.
- NOT DONE: `tracing` metrics.
- DONE: Nushell cheat sheet inside `execute_nu`.
- NOT DONE: Syntax-error retry test.
- NOT DONE: 5 MB payload test.
- NOT DONE: Timeout cancellation.

### Eval harness and report

- DONE: Three-way harness: direct MCP, OpenCode Code Mode, and nucage.
- DONE: JS Code Mode baseline.
- DONE: Real OpenCode agent runs with real token usage.
- NOT DONE: Starlark baseline.
- NOT DONE: 15 to 20 multi-step tasks.
- NOT DONE: Two APIs, with at least one real upstream server.
- DONE: Token, turn, pass-rate, and latency data for 6 tasks.
- NOT DONE: Syntax failure rate.
- NOT DONE: README token table and demo GIF.

## Current benchmark state

- DONE: 6 multi-step tasks over one mock GitHub API.
- DONE: Fixed-script benchmark.
- DONE: OpenCode agent benchmark with 3 conditions.
- DONE: Results saved as `bench/results/latest.md` and `bench/results/agent-latest.md`.
- DONE: The nucage agent run beats direct MCP on total prompt tokens (4.8% less in the latest run).
- NOT DONE: A benchmark large enough to show Code Mode's expected advantage.

## Reference benchmark target

In Blacksmith's Linear agent benchmark, Code Mode reduced turn-0 context from 52.8k tokens to 44.2k tokens. It also cut mid-run context growth from +48.0k tokens to +16.0k tokens (67% less growth).

In Bifrost's Starlark benchmark, Code Mode cut input tokens by 58.2% at 96 tools and 92.8% at 508 tools.

The current nucage benchmark has 10 tools and 6 tasks, so it does not reach this regime yet.

## Risks and fixes

| Risk | Status | Fix |
|---|---|---|
| LLM syntax errors | NOT DONE | Cheat sheet added; structured `miette` errors and retry data are still missing. |
| Async runtime deadlocks | DONE | `rmcp` runs on Tokio; blocking Nushell execution uses `spawn_blocking`. |
| Accidental unsafe commands | DONE | Explicit allowlist, AST external-call block, and sandbox tests. |

## Sources

- Cloudflare Blog — Code Mode: give agents an entire API in 1000 tokens
- Blacksmith — Code mode lost its first race. Then we gave it muscle memory
- Maxim AI — Code Execution with MCP (Bifrost Benchmark)
- Model Context Protocol — Official Rust SDK (rmcp)
- crates.io — nu-mcp dependencies
- crates.io — nu-command dependencies
- Nushell Contributor Book — Plugins and typed command signatures
- GitHub — Trivernis/embed-nu
- GitHub — ck3mp3r/nu-mcp
