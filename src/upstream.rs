use crate::data::{Catalog, ToolDef, ToolParam};
use anyhow::{Context, Result};
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock, Tool};
use rmcp::service::{RunningService, RxJsonRpcMessage, TxJsonRpcMessage};
use rmcp::transport::Transport;
use rmcp::{RoleClient, ServiceExt};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Child;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, RwLock};

type Client = RunningService<RoleClient, ()>;

pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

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
    Http {
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
}

pub struct Upstreams {
    runtime: Option<Runtime>,
    servers: Vec<UpstreamServer>,
    routes: HashMap<String, Route>,
    catalog: Catalog,
    call_timeout: Duration,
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

        let call_timeout = configured_call_timeout();

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .context("building upstream tokio runtime")?;

        let mut servers = Vec::new();
        let mut routes = HashMap::new();
        let mut tools = Vec::new();

        for (name, server_config) in config.servers {
            eprintln!("[nucage] connecting upstream `{name}`");
            let (client, child) = runtime
                .block_on(async {
                    tokio::time::timeout(CONNECT_TIMEOUT, connect_one(&name, &server_config))
                        .await
                        .map_err(|_| {
                            anyhow::anyhow!(
                                "connecting upstream `{name}` timed out after {}s",
                                CONNECT_TIMEOUT.as_secs()
                            )
                        })?
                })
                .with_context(|| format!("connecting upstream `{name}`"))?;
            let listed = runtime
                .block_on(async {
                    tokio::time::timeout(CONNECT_TIMEOUT, client.list_all_tools())
                        .await
                        .map_err(|_| {
                            anyhow::anyhow!(
                                "listing tools from `{name}` timed out after {}s",
                                CONNECT_TIMEOUT.as_secs()
                            )
                        })?
                        .map_err(anyhow::Error::from)
                })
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
            call_timeout,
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
        let timeout = self.call_timeout;
        let result = self
            .runtime
            .as_ref()
            .ok_or_else(|| "upstream runtime is shut down".to_string())?
            .block_on(async { tokio::time::timeout(timeout, server.client.call_tool(params)).await })
            .map_err(|_| {
                format!(
                    "upstream `{}` tool `{}` timed out after {}s",
                    server.name,
                    route.tool,
                    timeout.as_secs()
                )
            })?
            .map_err(|e| format!("upstream `{}` call failed: {e}", server.name))?;
        mcp_result_to_json(result)
    }
}

fn configured_call_timeout() -> Duration {
    std::env::var("NUCAGE_UPSTREAM_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&secs| secs > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_CALL_TIMEOUT)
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
        ServerConfig::Http { url, headers } => {
            if url.trim().is_empty() {
                anyhow::bail!("http upstream url is empty");
            }
            let transport = StreamableHttpTransport::new(url.clone(), headers.clone())?;
            let client = ().serve(transport).await?;
            Ok((client, None))
        }
    }
}

#[derive(Debug)]
struct HttpTransportError(String);

impl fmt::Display for HttpTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for HttpTransportError {}

/// Streamable HTTP MCP client transport (POST JSON-RPC -> JSON or SSE response,
/// with `Mcp-Session-Id` tracking, custom headers, and `DELETE` on close).
struct StreamableHttpTransport {
    client: reqwest::Client,
    url: String,
    headers: Arc<BTreeMap<String, String>>,
    session_id: Arc<RwLock<Option<String>>>,
    protocol_version: Arc<RwLock<Option<String>>>,
    tx: Option<mpsc::UnboundedSender<RxJsonRpcMessage<RoleClient>>>,
    rx: mpsc::UnboundedReceiver<RxJsonRpcMessage<RoleClient>>,
}

impl StreamableHttpTransport {
    fn new(url: String, headers: BTreeMap<String, String>) -> Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .context("building HTTP client for Streamable HTTP upstream")?;
        let (tx, rx) = mpsc::unbounded_channel();
        Ok(Self {
            client,
            url,
            headers: Arc::new(headers),
            session_id: Arc::new(RwLock::new(None)),
            protocol_version: Arc::new(RwLock::new(None)),
            tx: Some(tx),
            rx,
        })
    }
}

impl Transport<RoleClient> for StreamableHttpTransport {
    type Error = HttpTransportError;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let client = self.client.clone();
        let url = self.url.clone();
        let headers = self.headers.clone();
        let session_id = self.session_id.clone();
        let protocol_version = self.protocol_version.clone();
        let tx = self.tx.clone();

        async move {
            let body = serde_json::to_vec(&item)
                .map_err(|e| HttpTransportError(format!("serializing JSON-RPC message: {e}")))?;

            let mut req = client
                .post(&url)
                .header("Accept", "application/json, text/event-stream")
                .header("Content-Type", "application/json");
            for (k, v) in headers.iter() {
                req = req.header(k.as_str(), v.as_str());
            }
            if let Some(sid) = session_id.read().await.as_ref() {
                req = req.header("Mcp-Session-Id", sid.as_str());
            }
            if let Some(ver) = protocol_version.read().await.as_ref() {
                req = req.header("MCP-Protocol-Version", ver.as_str());
            }

            let resp = req
                .body(body)
                .send()
                .await
                .map_err(|e| HttpTransportError(format!("HTTP POST to {url} failed: {e}")))?;

            let status = resp.status();
            if let Some(sid) = resp
                .headers()
                .get("mcp-session-id")
                .and_then(|v| v.to_str().ok())
                .filter(|s| !s.is_empty())
            {
                *session_id.write().await = Some(sid.to_string());
            }

            let content_type = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_ascii_lowercase();

            if !status.is_success() {
                let err_body = resp.text().await.unwrap_or_default();
                let snippet: String = err_body.chars().take(512).collect();
                return Err(HttpTransportError(format!(
                    "HTTP {status} from {url}: {snippet}"
                )));
            }

            if status == reqwest::StatusCode::ACCEPTED || status == reqwest::StatusCode::NO_CONTENT
            {
                return Ok(());
            }

            let text = resp
                .text()
                .await
                .map_err(|e| HttpTransportError(format!("reading HTTP response body: {e}")))?;
            if text.trim().is_empty() {
                return Ok(());
            }

            let Some(tx) = tx else {
                return Err(HttpTransportError("HTTP transport is closed".to_string()));
            };

            let payloads = if content_type.contains("text/event-stream") {
                parse_sse_data_events(&text)
            } else {
                vec![text]
            };

            for payload in payloads {
                let trimmed = payload.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let raw: Value = serde_json::from_str(trimmed).map_err(|e| {
                    HttpTransportError(format!("invalid JSON-RPC response from {url}: {e}"))
                })?;
                if let Some(ver) = raw
                    .get("result")
                    .and_then(|r| r.get("protocolVersion"))
                    .and_then(Value::as_str)
                {
                    *protocol_version.write().await = Some(ver.to_string());
                }
                if let Some(batch) = raw.as_array() {
                    for entry in batch {
                        let msg: RxJsonRpcMessage<RoleClient> =
                            serde_json::from_value(entry.clone()).map_err(|e| {
                                HttpTransportError(format!("decoding JSON-RPC batch entry: {e}"))
                            })?;
                        tx.send(msg).map_err(|_| {
                            HttpTransportError("HTTP transport receiver dropped".to_string())
                        })?;
                    }
                } else {
                    let msg: RxJsonRpcMessage<RoleClient> =
                        serde_json::from_value(raw).map_err(|e| {
                            HttpTransportError(format!("decoding JSON-RPC message: {e}"))
                        })?;
                    tx.send(msg).map_err(|_| {
                        HttpTransportError("HTTP transport receiver dropped".to_string())
                    })?;
                }
            }

            Ok(())
        }
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        self.rx.recv().await
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.tx.take();
        if let Some(sid) = self.session_id.read().await.clone() {
            let mut req = self
                .client
                .delete(&self.url)
                .header("Mcp-Session-Id", sid)
                .timeout(Duration::from_secs(2));
            for (k, v) in self.headers.iter() {
                req = req.header(k.as_str(), v.as_str());
            }
            let _ = req.send().await;
        }
        Ok(())
    }
}

/// Extract joined `data:` payloads from an SSE response body.
fn parse_sse_data_events(body: &str) -> Vec<String> {
    let mut events = Vec::new();
    let mut current: Vec<&str> = Vec::new();
    for raw_line in body.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() {
            if !current.is_empty() {
                events.push(current.join("\n"));
                current.clear();
            }
            continue;
        }
        if line.starts_with(':') {
            continue;
        }
        if let Some(data) = line.strip_prefix("data:") {
            current.push(data.strip_prefix(' ').unwrap_or(data));
        }
    }
    if !current.is_empty() {
        events.push(current.join("\n"));
    }
    events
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

    let command = format!("{server} {command_name}");
    let params = input_schema_params(&tool.input_schema);
    let example = build_example(&command, &params);
    ToolDef {
        op: op.to_string(),
        command,
        description,
        params,
        example,
        aliases: vec![server.to_string(), tool_name],
    }
}

fn build_example(command: &str, params: &[ToolParam]) -> String {
    let mut selected: Vec<&ToolParam> = params.iter().filter(|p| p.required).collect();
    if selected.is_empty() {
        selected = params.iter().take(2).collect();
    }
    let mut out = command.to_string();
    for p in selected {
        let val = example_value_for_param(p);
        out.push_str(&format!(" --{} {}", p.name, val));
    }
    out
}

fn example_value_for_param(param: &ToolParam) -> String {
    if let Some(schema) = &param.raw_schema {
        if let Some(default) = schema.get("default") {
            if let Some(lit) = json_value_as_nu_literal(default) {
                return lit;
            }
        }
        if let Some(first_enum) = schema
            .get("enum")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
        {
            if let Some(lit) = json_value_as_nu_literal(first_enum) {
                return lit;
            }
        }
        if param.kind == "any" {
            let schema_type = schema.get("type").and_then(Value::as_str);
            if schema_type == Some("array") || schema.get("items").is_some() {
                return "[]".to_string();
            }
            return "{}".to_string();
        }
    }
    match param.kind.as_str() {
        "int" | "integer" => {
            if param.name.contains("limit") {
                "10".to_string()
            } else {
                "1".to_string()
            }
        }
        "float" | "number" => "1.0".to_string(),
        "bool" | "boolean" => "true".to_string(),
        "any" => "{}".to_string(),
        _ => format!("\"<{}>\"", param.name),
    }
}

fn json_value_as_nu_literal(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\""))),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Array(items) if items.is_empty() => Some("[]".to_string()),
        Value::Object(map) if map.is_empty() => Some("{}".to_string()),
        _ => None,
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
                raw_schema: Some(prop.clone()),
            }
        })
        .collect()
}

fn json_schema_kind(prop: &Value) -> String {
    let kind = match prop.get("type") {
        Some(Value::String(kind)) if kind != "null" => Some(kind.as_str()),
        Some(Value::Array(kinds)) => kinds.iter().filter_map(Value::as_str).find(|k| *k != "null"),
        _ => None,
    };
    match kind {
        Some("integer") => "int".to_string(),
        Some("number") => "float".to_string(),
        Some("boolean") => "bool".to_string(),
        Some("array") | Some("object") => "any".to_string(),
        Some("string") => "string".to_string(),
        None if prop.get("properties").is_some() || prop.get("items").is_some() => {
            "any".to_string()
        }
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
