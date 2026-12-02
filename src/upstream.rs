use crate::data::{Catalog, ToolDef, ToolParam};
use anyhow::{Context, Result};
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock, Tool};
use rmcp::service::RunningService;
use rmcp::{RoleClient, ServiceExt};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use tokio::process::Child;
use tokio::runtime::Runtime;

type Client = RunningService<RoleClient, ()>;

#[derive(Debug, Deserialize)]
pub struct UpstreamConfig {
    pub servers: BTreeMap<String, ServerConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ServerConfig {
    Stdio {
        command: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
        #[serde(default)]
        cwd: Option<String>,
    },
}

pub struct Upstreams {
    runtime: Option<Runtime>,
    servers: Vec<UpstreamServer>,
    routes: HashMap<String, Route>,
    catalog: Catalog,
}

struct UpstreamServer {
    name: String,
    client: Client,
    _child: Option<Child>,
}

struct Route {
    server: usize,
    tool: String,
}

impl Upstreams {
    pub fn connect(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("reading upstream config {}", path.display()))?;
        let config: UpstreamConfig = serde_json::from_str(&text)
            .with_context(|| format!("parsing upstream config {}", path.display()))?;
        if config.servers.is_empty() {
            anyhow::bail!("upstream config has no servers");
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .context("building upstream tokio runtime")?;

        let mut servers = Vec::new();
        let mut routes = HashMap::new();
        let mut tools = Vec::new();

        for (name, server_config) in config.servers {
            eprintln!("[nucage] connecting upstream `{name}`");
            let client = runtime
                .block_on(connect_one(&name, &server_config))
                .with_context(|| format!("connecting upstream `{name}`"))?;
            let (client, child) = client;
            let listed = runtime
                .block_on(client.list_all_tools())
                .with_context(|| format!("listing tools from `{name}`"))?;
            let listed_count = listed.len();
            let server_index = servers.len();
            for tool in listed {
                let original = tool.name.to_string();
                let op = format!("{}_{}", sanitize(&name), sanitize(&original));
                routes.insert(
                    op.clone(),
                    Route {
                        server: server_index,
                        tool: original.clone(),
                    },
                );
                tools.push(to_tool_def(&name, &op, &tool));
            }
            eprintln!("[nucage] upstream `{name}` connected ({listed_count} tools)");
            servers.push(UpstreamServer {
                name,
                client,
                _child: child,
            });
        }

        Ok(Self {
            runtime: Some(runtime),
            servers,
            routes,
            catalog: Catalog { tools },
        })
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn call(&self, op: &str, args: &Map<String, Value>) -> Result<Value, String> {
        let route = self
            .routes
            .get(op)
            .ok_or_else(|| format!("unknown upstream tool `{op}`"))?;
        let server = self
            .servers
            .get(route.server)
            .ok_or_else(|| format!("missing upstream server for `{op}`"))?;
        let params = CallToolRequestParams::new(route.tool.clone()).with_arguments(args.clone());
        let result = self
            .runtime
            .as_ref()
            .ok_or_else(|| "upstream runtime is shut down".to_string())?
            .block_on(server.client.call_tool(params))
            .map_err(|e| format!("upstream `{}` call failed: {e}", server.name))?;
        mcp_result_to_json(result)
    }
}

impl Drop for Upstreams {
    fn drop(&mut self) {
        // Initiate child shutdown synchronously; the OS reaps it when the
        // transport task notices EOF or when the child handle is dropped.
        for server in &mut self.servers {
            if let Some(child) = &mut server._child {
                let _ = child.start_kill();
            }
        }
        let runtime = self.runtime.take();
        let servers = std::mem::take(&mut self.servers);
        if runtime.is_some() || !servers.is_empty() {
            // A tokio Runtime cannot be dropped inside an async context. The
            // MCP server owns this value, so hand teardown to a plain thread.
            std::thread::spawn(move || {
                drop(servers);
                drop(runtime);
            });
        }
    }
}

async fn connect_one(name: &str, config: &ServerConfig) -> Result<(Client, Option<Child>)> {
    let _ = name;
    match config {
        ServerConfig::Stdio { command, env, cwd } => {
            let Some(program) = command.first() else {
                anyhow::bail!("stdio command is empty");
            };
            let mut cmd = tokio::process::Command::new(program);
            cmd.args(&command[1..]);
            cmd.stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);
            if let Some(cwd) = cwd {
                cmd.current_dir(cwd);
            }
            for (key, value) in env {
                cmd.env(key, value);
            }
            let mut child = cmd.spawn()?;
            let stdout = child
                .stdout
                .take()
                .context("upstream child has no stdout")?;
            let stdin = child.stdin.take().context("upstream child has no stdin")?;
            let client = ().serve((stdout, stdin)).await?;
            Ok((client, Some(child)))
        }
    }
}

fn to_tool_def(server: &str, op: &str, tool: &Tool) -> ToolDef {
    let tool_name = sanitize(&tool.name);
    let command_name = tool_name.replace('_', "-");
    let description = tool
        .description
        .as_ref()
        .map(ToString::to_string)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("Upstream tool {}.", tool.name));

    let params = input_schema_params(&tool.input_schema);
    ToolDef {
        op: op.to_string(),
        command: format!("{server} {command_name}"),
        description,
        params,
        example: String::new(),
        aliases: vec![server.to_string(), tool_name],
    }
}

fn input_schema_params(schema: &Arc<Map<String, Value>>) -> Vec<ToolParam> {
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return Vec::new();
    };
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();

    properties
        .iter()
        .map(|(name, prop)| {
            let kind = json_schema_kind(prop);
            let desc = prop
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            ToolParam {
                name: sanitize(name).replace('_', "-"),
                kind,
                required: required.contains(&name.as_str()),
                desc,
                arg_name: name.clone(),
            }
        })
        .collect()
}

fn json_schema_kind(prop: &Value) -> String {
    let mut kind = match prop.get("type") {
        Some(Value::String(kind)) => kind.clone(),
        Some(Value::Array(kinds)) => kinds
            .iter()
            .find_map(Value::as_str)
            .unwrap_or("string")
            .to_string(),
        _ => "string".to_string(),
    };
    if kind == "null" {
        kind = "string".to_string();
    }
    match kind.as_str() {
        "integer" => "int".to_string(),
        "number" => "float".to_string(),
        "boolean" => "bool".to_string(),
        "array" | "object" => "any".to_string(),
        _ => "string".to_string(),
    }
}

fn sanitize(value: &str) -> String {
    let mut out: String = value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() {
        out.push_str("tool");
    }
    out
}

fn mcp_result_to_json(result: CallToolResult) -> Result<Value, String> {
    let text = result
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");

    if result.is_error == Some(true) {
        return Err(if text.is_empty() {
            "upstream tool returned an error".to_string()
        } else {
            text
        });
    }

    if let Some(structured) = result.structured_content {
        return Ok(structured);
    }

    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::String(text)))
}
