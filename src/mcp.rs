use crate::data::{Catalog, Suite, ToolRegistry};
use crate::sandbox::{ExecOptions, Sandbox};
use anyhow::{Context, Result};
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ContentBlock, Implementation, ListToolsResult,
    PaginatedRequestParams, ProtocolVersion, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::{ErrorData as McpError, ServerHandler, ServiceExt};
use serde_json::{json, Map, Value};
use std::sync::Arc;
use std::time::Duration;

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

#[derive(Debug, Clone, Default)]
pub struct McpOptions {
    pub timeout: Option<Duration>,
    pub allow_hosts: Vec<String>,
    pub allow_private_net: bool,
    pub presets: Vec<String>,
    pub cache_ttl_secs: Option<u64>,
}

/// Start the rmcp server on stdio and run until the client closes the pipe.
pub fn serve(mode: McpMode, upstreams: Option<&std::path::Path>) -> Result<()> {
    serve_suite(mode, Suite::Default, upstreams)
}

/// Start the rmcp server on stdio for a specific benchmark suite.
pub fn serve_suite(mode: McpMode, suite: Suite, upstreams: Option<&std::path::Path>) -> Result<()> {
    serve_with_sources(mode, suite, upstreams, &[], true)
}

/// Start the rmcp server on stdio from optional upstreams config, optional OpenAPI
/// spec paths/URLs, or a named mock benchmark suite.
pub fn serve_with_sources(
    mode: McpMode,
    suite: Suite,
    upstreams: Option<&std::path::Path>,
    openapi_specs: &[String],
    read_only: bool,
) -> Result<()> {
    serve_with_options(
        mode,
        suite,
        upstreams,
        openapi_specs,
        read_only,
        McpOptions::default(),
    )
}

/// Start the rmcp server on stdio with explicit timeout and host-allowlist options.
pub fn serve_with_options(
    mode: McpMode,
    suite: Suite,
    upstreams: Option<&std::path::Path>,
    openapi_specs: &[String],
    read_only: bool,
    options: McpOptions,
) -> Result<()> {
    let (registry, catalog) = ToolRegistry::load_with_all_sources(
        upstreams,
        openapi_specs,
        &options.presets,
        read_only,
        options.cache_ttl_secs,
        suite,
    )?;
    let timeout = options.timeout.unwrap_or_else(Sandbox::default_timeout);
    let http_client = if options.allow_hosts.is_empty() {
        None
    } else {
        Some(Arc::new(
            crate::openapi::HostHttpClient::new(
                options.allow_hosts.clone(),
                options.allow_private_net,
                timeout,
                crate::upstream::MAX_UPSTREAM_BYTES,
                crate::openapi::DEFAULT_MAX_CONCURRENCY,
            )?
            .with_cache_ttl(options.cache_ttl_secs.map(Duration::from_secs)),
        ))
    };
    let sandbox = Arc::new(Sandbox::with_host_http(
        Arc::new(registry),
        catalog.clone(),
        http_client,
        timeout,
    )?);
    let cached_tools = Arc::new(tool_defs(mode, &catalog, &options.allow_hosts));
    let handler = NucageServer {
        mode,
        catalog: Arc::new(catalog),
        cached_tools,
        sandbox: sandbox.clone(),
        timeout,
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?;
    let serve_result = runtime.block_on(async move {
        let service = handler
            .serve(rmcp::transport::stdio())
            .await
            .context("starting rmcp stdio server")?;
        service.waiting().await.context("rmcp server task")?;
        Ok::<(), anyhow::Error>(())
    });
    // Explicitly drop the runtime before the final Arc<Sandbox> drops so any
    // upstream child processes are reaped synchronously outside Tokio.
    drop(runtime);
    drop(sandbox);
    serve_result
}

#[derive(Clone)]
struct NucageServer {
    mode: McpMode,
    catalog: Arc<Catalog>,
    cached_tools: Arc<Vec<Tool>>,
    sandbox: Arc<Sandbox>,
    timeout: Duration,
}

impl ServerHandler for NucageServer {
    fn get_info(&self) -> ServerConfig {
        let name = if self.mode == McpMode::Nu {
            "nucage-nu"
        } else {
            "nucage-direct"
        };
        let instructions = match self.mode {
            McpMode::Direct => {
                "Mock API tools. Call the tools to answer the user's question.".to_string()
            }
            McpMode::Nu => {
                "Nushell Code Mode. Call search_tools first when tool flags are not inlined, then execute_nu with one pipeline that filters, aggregates, and selects only needed fields inside Nushell.".to_string()
            }
        };
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
            .with_server_info(Implementation::new(name, env!("CARGO_PKG_VERSION")))
            .with_instructions(instructions)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(
            self.cached_tools.as_ref().clone(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, McpError> {
        let mut args = request.arguments.unwrap_or_default();

        match self.mode {
            McpMode::Nu => match request.name.as_ref() {
                "search_tools" => {
                    let query = args.get("query").and_then(Value::as_str).unwrap_or("");
                    let detail = args.get("detail").and_then(Value::as_bool).unwrap_or(false);
                    let result = crate::data::search_catalog(&self.catalog, query, detail);
                    Ok(text_result(serde_json::to_string(&result).unwrap_or_default()).into())
                }
                "execute_nu" => {
                    let Some(Value::String(code)) = args.remove("code") else {
                        return Ok(CallToolResult::error(vec![ContentBlock::text(
                            "execute_nu requires a `code` string",
                        )])
                        .into());
                    };
                    let sandbox = self.sandbox.clone();
                    let timeout = self.timeout;
                    match tokio::task::spawn_blocking(move || {
                        sandbox.execute_with_options(
                            &code,
                            ExecOptions {
                                timeout: Some(timeout),
                                inputs: None,
                            },
                        )
                    })
                    .await
                    {
                        Ok(Ok(out)) => {
                            tracing::info!(
                                upstream_calls = out.audit.upstream_calls,
                                cache_hits = out.audit.cache_hits,
                                hosts = ?out.audit.hosts,
                                response_bytes = out.audit.response_bytes,
                                output_bytes = out.audit.output_bytes,
                                elapsed_ms = out.audit.elapsed_ms as u64,
                                cpu_time_us = out.audit.cpu_time_us,
                                session_keys = out.audit.session_keys,
                                truncated = out.audit.truncated,
                                "execute_nu audit"
                            );
                            Ok(text_result(out.json).into())
                        }
                        Ok(Err(e)) => {
                            Ok(CallToolResult::error(vec![ContentBlock::text(e.to_string())])
                                .into())
                        }
                        Err(e) => Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                            "execution task failed: {e}"
                        ))])
                        .into()),
                    }
                }
                other => Err(McpError::invalid_params(
                    format!("unknown tool: {other}"),
                    None,
                )),
            },
            McpMode::Direct => {
                let registry = self.sandbox.registry().clone();
                let name = request.name.into_owned();
                // Upstream calls run on their own runtime; keep the async server runtime free.
                let result = tokio::task::spawn_blocking(move || registry.call(&name, &args)).await;
                match result {
                    Ok(Ok(value)) => {
                        Ok(text_result(serde_json::to_string(&value).unwrap_or_default()).into())
                    }
                    Ok(Err(e)) => Ok(CallToolResult::error(vec![ContentBlock::text(e)]).into()),
                    Err(e) => Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                        "upstream call task failed: {e}"
                    ))])
                    .into()),
                }
            }
        }
    }
}

fn text_result(text: String) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(text)])
}

fn tool_defs(mode: McpMode, catalog: &Catalog, allow_hosts: &[String]) -> Vec<Tool> {
    if mode == McpMode::Nu {
        let mut execute_desc = crate::data::execute_nu_description(catalog);
        if !allow_hosts.is_empty() {
            execute_desc.push_str(&format!(
                "\nAllowed HTTP hosts via `http get <url>`: {}.",
                allow_hosts.join(", ")
            ));
        }
        return vec![
            Tool::new(
                "search_tools",
                crate::data::SEARCH_TOOLS_DESCRIPTION,
                json!({
                    "type": "object",
                    "properties": {
                        "query": { "type": "string", "description": "Keyword to search for" },
                        "detail": { "type": "boolean", "description": "Return full JSON schemas for top 3 matches" }
                    },
                    "required": ["query"]
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ),
            Tool::new(
                "execute_nu",
                execute_desc,
                json!({
                    "type": "object",
                    "properties": { "code": { "type": "string", "description": "Nushell pipeline" } },
                    "required": ["code"]
                })
                .as_object()
                .cloned()
                .unwrap_or_default(),
            ),
        ];
    }

    catalog
        .tools
        .iter()
        .map(|t| Tool::new(t.op.clone(), tool_description(t), input_schema(t)))
        .collect()
}

fn tool_description(tool: &crate::data::ToolDef) -> String {
    if tool.example.is_empty() {
        tool.description.clone()
    } else {
        format!("{} Example: {}", tool.description, tool.example)
    }
}

fn input_schema(tool: &crate::data::ToolDef) -> Map<String, Value> {
    let mut properties = Map::new();
    let mut required = Vec::new();
    for p in &tool.params {
        let key = p.argument_name().to_string();
        let prop_schema = if let Some(raw) = &p.raw_schema {
            let mut schema = raw.clone();
            if let Some(obj) = schema.as_object_mut() {
                if !p.desc.is_empty() && !obj.contains_key("description") {
                    obj.insert("description".to_string(), Value::String(p.desc.clone()));
                }
            }
            schema
        } else {
            let mut obj = Map::new();
            match p.kind.as_str() {
                "int" | "integer" => {
                    obj.insert("type".to_string(), Value::String("integer".to_string()));
                }
                "float" | "number" => {
                    obj.insert("type".to_string(), Value::String("number".to_string()));
                }
                "bool" | "boolean" => {
                    obj.insert("type".to_string(), Value::String("boolean".to_string()));
                }
                "array" => {
                    obj.insert("type".to_string(), Value::String("array".to_string()));
                }
                "object" => {
                    obj.insert("type".to_string(), Value::String("object".to_string()));
                }
                "any" => {
                    // Unconstrained JSON schema: accepts objects, arrays, numbers, strings, booleans, null.
                }
                _ => {
                    obj.insert("type".to_string(), Value::String("string".to_string()));
                }
            }
            if !p.desc.is_empty() {
                obj.insert("description".to_string(), Value::String(p.desc.clone()));
            }
            Value::Object(obj)
        };
        properties.insert(key.clone(), prop_schema);
        if p.required {
            required.push(Value::String(key));
        }
    }
    json!({
        "type": "object",
        "properties": properties,
        "required": required
    })
    .as_object()
    .cloned()
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_nu_tool_defs_mention_cache_and_pagination() {
        let catalog = Catalog::load(Catalog::default_path()).unwrap();
        let tools = tool_defs(McpMode::Nu, &catalog, &["api.example.com".to_string()]);
        assert_eq!(tools.len(), 2);
        let exec_tool = tools.iter().find(|t| t.name == "execute_nu").unwrap();
        let desc = exec_tool.description.as_deref().unwrap_or("");
        assert!(desc.contains("cache set"), "{desc}");
        assert!(desc.contains("$cache"), "{desc}");
        assert!(desc.contains("--paginate"), "{desc}");
        assert!(desc.contains("api.example.com"), "{desc}");
    }

    #[test]
    fn mcp_server_sandbox_persists_session_cache_across_turns() {
        let registry = Arc::new(ToolRegistry::load(ToolRegistry::default_path()).unwrap());
        let catalog = Catalog::load(Catalog::default_path()).unwrap();
        let sandbox = Arc::new(Sandbox::new(registry, catalog.clone()).unwrap());
        let server = NucageServer {
            mode: McpMode::Nu,
            catalog: Arc::new(catalog.clone()),
            cached_tools: Arc::new(tool_defs(McpMode::Nu, &catalog, &[])),
            sandbox: sandbox.clone(),
            timeout: Sandbox::default_timeout(),
        };

        // Turn 1: stash rows in session cache via the shared Arc<Sandbox>.
        let turn1 = server
            .sandbox
            .execute_with_options(
                "github list-prs --repo \"acme/api\" --state open | cache set open_prs",
                ExecOptions::default(),
            )
            .unwrap();
        assert_eq!(turn1.value["key"], "open_prs");
        assert!(turn1.value["rows"].as_u64().unwrap() > 0);
        assert_eq!(turn1.audit.session_keys, 1);

        // Turn 2: query `$cache.open_prs` on the same MCP server Sandbox with zero re-fetch.
        let calls_before = server.sandbox.registry().call_count();
        let turn2 = server
            .sandbox
            .execute_with_options("$cache.open_prs | length", ExecOptions::default())
            .unwrap();
        assert_eq!(server.sandbox.registry().call_count(), calls_before);
        assert_eq!(turn2.value.as_u64(), turn1.value["rows"].as_u64());
        assert_eq!(turn2.audit.session_keys, 1);
    }
}
