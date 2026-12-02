Sandboxed Nushell Code Mode Plan

You can build a sandboxed Code Mode runtime in Rust in four weeks. The host embeds Nushell without OS commands, exposes two Model Context Protocol (MCP) tools, and measures token savings against standard tool calls.

Scope Summary

Build time: 4 weeks

Tools exposed to the agent: 2 (search_tools and execute_nu)

OS commands in the sandbox: 0 (no shell, file, or network builtins)

Benchmark metrics: 3 (input tokens, agent turns, and task pass rate)

How the System Works

Standard MCP loops send every raw tool response back to the agent. This runtime replaces that loop with one structured Nushell pipeline.

Load upstream schemas at startup. The Rust host connects to one or more upstream MCP servers and reads their JSON tool definitions.

Register typed Nushell commands. The host converts each upstream MCP tool into a custom Nushell Command with typed flags and help text.

Expose two meta-tools to the agent. The host advertises only search_tools and execute_nu over MCP, following the two-tool pattern from Cloudflare Code Mode.

Run one script in the sandbox. The agent writes a Nushell pipeline that calls multiple tools, filters tables with where or select, and computes the final answer.

Return compact JSON. The host serializes only the final Nushell Value to JSON and sends that small output back to the agent.

Example Pipeline

# One agent script replaces four separate tool turns
github list-prs --state open
| where draft == false
| sort-by updated_at --reverse
| first 5
| select number title author


Technical Requirements and Rust Crates

Build the runtime in Rust so you can embed the Nushell evaluator in process. Do not spawn a full system nu shell unless you add an OS sandbox such as Landlock or Seatbelt (as used by ck3mp3r/nu-mcp).

Layer

Crate or Component

Role in the Project

Embedded Engine

nu-engine, nu-parser, nu-protocol

Parse and run Nushell scripts in memory without a subprocess (nu-mcp dependencies).

Safe Builtins

nu-cmd-lang

Add pure language commands (let, if, for) and safe table filters without OS access (nu-command dependencies).

MCP Protocol

rmcp

Run the MCP server for the agent and connect to upstream MCP servers (Official Rust MCP SDK).

Async and Data

tokio, serde_json, miette

Run async MCP I/O, convert JSON to Nushell Value, and format clear syntax errors.

Mandatory Sandbox Rules

Omit all filesystem, process, and network commands from EngineState.

Block external command calls (^cmd) during parsing or evaluation.

Create a fresh Stack for every execute_nu call so runs cannot leak state.

If a script runs longer than 10 seconds, cancel the task and return a timeout error.

If output exceeds 32 KB, truncate the JSON and tell the agent to filter the result.

Functional Requirements

Implement search_tools(query) to return matching command names, flags, and examples.

Convert upstream JSON objects into Nushell Record and Table values automatically.

Return structured miette parse errors so the agent can fix syntax mistakes in one retry.

Log every tool call, execution time, and output byte count with tracing.

Verify the command allowlist in automated tests so unsafe commands never enter the engine.

Reference Benchmark Target

In Blacksmith's Linear agent benchmark, Code Mode reduced Turn-0 context from 52.8k tokens to 44.2k tokens. It also cut mid-run context growth from +48.0k tokens to +16.0k tokens (67% less growth). In Bifrost's Starlark benchmark, Code Mode cut input tokens by 58.2% at 96 tools and 92.8% at 508 tools. Use a similar test harness in Week 4 to measure your own Nushell runtime.

Four-Week Implementation Plan

Follow these four milestones in order. Do not skip Week 4, because real numbers separate a strong systems project from a toy demo.

Week

Milestone

What You Build

Done Check

Week 1

Sandboxed Engine MVP

Create a Rust crate with nu-engine, nu-parser, and nu-cmd-lang. Add one mock tool command and a 10-second timeout.

Unit tests pass for valid pipelines. Tests confirm rm, open, and ^ls fail.

Week 2

Dynamic MCP Bridge

Add rmcp server and client support. Map upstream MCP JSON schemas into Nushell Signature definitions. Expose search_tools and execute_nu.

Connect Claude Code or an MCP Inspector to your server and query a real upstream MCP server.

Week 3

Hardening and DX

Add output size caps, miette error formatting, tracing metrics, and a 12-line Nushell syntax guide inside the execute_nu description.

An agent fixes a syntax error on retry and handles a 5 MB upstream payload cleanly.

Week 4

Eval Harness and Report

Build 15 to 20 multi-step tasks across two mock or real APIs. Compare Direct MCP, Nushell Code Mode, and a JS or Starlark baseline.

Publish a README with a token table, latency numbers, syntax failure rate, and a 60-second demo GIF.

Resume Scope

AI-platform and developer-tools teams look for three signals: safe execution, clean protocol design, and honest benchmarks.

What Hiring Teams Will Notice

Capability sandboxing: You embedded a real language engine in Rust and removed ambient OS authority instead of wrapping a raw shell.

Dynamic schema compilation: You translated MCP JSON schemas into typed Nushell command signatures at runtime.

Empirical evaluation: You measured token reduction, turn count, latency, and LLM syntax error rates across real multi-step tasks.

Clear engineering tradeoffs: You compared Nushell against TypeScript or Starlark Code Mode and documented where each runtime wins.

Draft Resume Bullets

Replace the bracketed values with your Week 4 benchmark results:

Built a sandboxed Code Mode MCP server in Rust by embedding nu-engine and nu-cmd-lang with zero OS, file, or network builtins.

Designed a dynamic MCP-to-Nushell bridge with rmcp that compiles upstream JSON schemas into typed pipeline commands behind two meta-tools.

Created a 20-task agent benchmark comparing direct MCP tool calls against Nushell pipelines, cutting token usage by [your measured %] and agent turns by [your measured %].

Three Risks and Simple Fixes

Risk

Why It Happens

Simple Fix

LLM syntax errors

Models train more on TypeScript and Python than on Nushell syntax.

Put a 12-line Nushell cheat sheet in the execute_nu description and return clear miette parse errors.

Async runtime deadlocks

Nushell command execution is synchronous, while rmcp network calls are async.

Run the Nushell engine inside tokio::task::spawn_blocking and bridge tool calls with Handle::current().block_on.

Accidental unsafe commands

Pulling in nu-command adds filesystem and shell commands by default.

Depend only on nu-cmd-lang plus an explicit allowlist of pure filter commands, and enforce that list in CI tests.

Sources

Cloudflare Blog — Code Mode: give agents an entire API in 1000 tokens

Blacksmith — Code mode lost its first race. Then we gave it muscle memory

Maxim AI — Code Execution with MCP (Bifrost Benchmark)

Model Context Protocol — Official Rust SDK (rmcp)

crates.io — nu-mcp dependencies

crates.io — nu-command dependencies

Nushell Contributor Book — Plugins and typed command signatures

GitHub — Trivernis/embed-nu

GitHub — ck3mp3r/nu-mcp
