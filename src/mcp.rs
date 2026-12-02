use crate::data::{Catalog, ToolRegistry};
use crate::sandbox::Sandbox;
use anyhow::{Context, Result};
use serde_json::{json, Map, Value};
use std::io::{self, BufRead, Write};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpMode {
    /// Expose all upstream tools directly (baseline).
    Direct,
    /// Expose only search_tools + execute_nu (nucage Code Mode).
    Nu,
}

impl McpMode {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "direct" => Ok(Self::Direct),
            "nu" => Ok(Self::Nu),
            other => anyhow::bail!("unknown MCP mode `{other}` (use direct or nu)"),
        }
    }
}

/// Minimal MCP stdio server. It implements the legacy JSON-RPC handshake,
/// tools/list and tools/call. stdout carries protocol messages only.
pub fn serve(mode: McpMode) -> Result<()> {
    let registry = Arc::new(ToolRegistry::load(ToolRegistry::default_path())?);
    let catalog = Catalog::load(Catalog::default_path())?;
    let sandbox = Sandbox::new(registry.clone(), catalog.clone())?;

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line.context("reading stdin")?;
        if line.trim().is_empty() {
            continue;
        }
        let request: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": Value::Null,
                        "error": { "code": -32700, "message": format!("parse error: {e}") }
                    }),
                )?;
                continue;
            }
        };

        let id = request.get("id").cloned();
        let method = request
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let params = request.get("params").cloned().unwrap_or(Value::Null);

        // Notifications have no id and must not receive a response.
        let Some(id) = id else {
            continue;
        };

        let response = match handle(&method, &params, mode, &catalog, &sandbox, &registry) {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(e) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32603, "message": e.to_string() }
            }),
        };
        write_msg(&mut stdout, &response)?;
    }
    Ok(())
}

fn write_msg(stdout: &mut io::Stdout, value: &Value) -> Result<()> {
    serde_json::to_writer(&mut *stdout, value)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}

fn handle(
    method: &str,
    params: &Value,
    mode: McpMode,
    catalog: &Catalog,
    sandbox: &Sandbox,
    registry: &ToolRegistry,
) -> Result<Value> {
    match method {
        "initialize" => {
            let requested = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or("2025-06-18");
            Ok(json!({
                "protocolVersion": requested,
                "capabilities": { "tools": { "listChanged": false } },
                "serverInfo": {
                    "name": if mode == McpMode::Nu { "nucage-nu" } else { "nucage-direct" },
                    "version": env!("CARGO_PKG_VERSION")
                },
                "instructions": match mode {
                    McpMode::Direct => "Mock GitHub API. Call the tools to answer the user's question.",
                    McpMode::Nu => "Nushell Code Mode. Use search_tools to discover commands, then execute_nu with one pipeline. The final value is returned as compact JSON."
                }
            }))
        }
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": list_tools(mode, catalog) })),
        "tools/call" => {
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .context("tools/call missing name")?;
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            call_tool(name, &args, mode, catalog, sandbox, registry)
        }
        "resources/list" => Ok(json!({ "resources": [] })),
        "prompts/list" => Ok(json!({ "prompts": [] })),
        other => anyhow::bail!("method not supported: {other}"),
    }
}

fn list_tools(mode: McpMode, catalog: &Catalog) -> Vec<Value> {
    if mode == McpMode::Nu {
        return vec![
            json!({
                "name": "search_tools",
                "description": "Search the upstream tool catalog by keyword. Returns tool names, flags and examples.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "query": { "type": "string", "description": "Keyword to search for" } },
                    "required": ["query"]
                }
            }),
            json!({
                "name": "execute_nu",
                "description": "Run one Nushell program that calls tools and returns only the final value as JSON. Do not use OS commands. Example: github list-prs --repo acme/api --state open | where draft == false | sort-by updated_at --reverse | first 5 | select number title author",
                "inputSchema": {
                    "type": "object",
                    "properties": { "code": { "type": "string", "description": "Nushell pipeline" } },
                    "required": ["code"]
                }
            }),
        ];
    }

    catalog
        .tools
        .iter()
        .map(|t| {
            let mut properties = Map::new();
            let mut required = Vec::new();
            for p in &t.params {
                let kind = match p.kind.as_str() {
                    "int" | "integer" => "integer",
                    "bool" | "boolean" => "boolean",
                    _ => "string",
                };
                properties.insert(
                    p.name.clone(),
                    json!({ "type": kind, "description": p.desc }),
                );
                if p.required {
                    required.push(Value::String(p.name.clone()));
                }
            }
            json!({
                "name": t.op,
                "description": format!("{} Example: {}", t.description, t.example),
                "inputSchema": {
                    "type": "object",
                    "properties": properties,
                    "required": required
                }
            })
        })
        .collect()
}

fn call_tool(
    name: &str,
    args: &Value,
    mode: McpMode,
    catalog: &Catalog,
    sandbox: &Sandbox,
    registry: &ToolRegistry,
) -> Result<Value> {
    let text = if mode == McpMode::Nu {
        match name {
            "search_tools" => {
                let query = args.get("query").and_then(Value::as_str).unwrap_or("");
                serde_json::to_string(&crate::data::search_catalog(catalog, query))?
            }
            "execute_nu" => {
                let code = args
                    .get("code")
                    .and_then(Value::as_str)
                    .context("execute_nu missing code")?;
                match sandbox.execute(code) {
                    Ok(out) => out.json,
                    Err(e) => {
                        return Ok(tool_error(format!("{e}")));
                    }
                }
            }
            other => anyhow::bail!("unknown tool: {other}"),
        }
    } else {
        let map = args.as_object().cloned().unwrap_or_default();
        match registry.call(name, &map) {
            Ok(v) => serde_json::to_string(&v)?,
            Err(e) => return Ok(tool_error(e)),
        }
    };

    Ok(json!({
        "content": [ { "type": "text", "text": text } ],
        "isError": false
    }))
}

fn tool_error(message: String) -> Value {
    json!({
        "content": [ { "type": "text", "text": message } ],
        "isError": true
    })
}
