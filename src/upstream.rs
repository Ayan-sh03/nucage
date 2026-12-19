use crate::data::{Catalog, ToolDef, ToolParam};
use crate::openapi::{OpenApiResponse, SpecValidationReport, UpstreamAuditMeta};
use anyhow::{Context, Result};
use nu_protocol::{ListStream, PipelineData, Signals, Span, Value as NuValue};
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
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::process::Child;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, RwLock};

type Client = RunningService<RoleClient, ()>;

pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(15);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default maximum response size (16 MiB) for upstream MCP HTTP and stdio messages.
pub const MAX_UPSTREAM_BYTES: usize = 16 * 1024 * 1024;
const MAX_HTTP_ERROR_BODY_BYTES: usize = 4096;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct UpstreamConfig {
    pub servers: BTreeMap<String, ServerConfig>,
}

impl UpstreamConfig {
    /// Merge `--openapi` CLI specs into this config, deriving clean namespaces
    /// (or honoring `name=spec` prefixes) and deduplicating collisions.
    pub fn merge_openapi_specs(&mut self, specs: &[String], read_only: bool) {
        for raw in specs {
            let (base_name, spec) = parse_openapi_spec_arg(raw);
            let mut name = base_name.clone();
            let mut suffix = 2usize;
            while self.servers.contains_key(&name) {
                name = format!("{base_name}_{suffix}");
                suffix += 1;
            }
            self.servers.insert(
                name,
                ServerConfig::OpenApi(crate::openapi::OpenApiConfig::from_spec(spec, read_only)),
            );
        }
    }

    /// Merge built-in zero-config REST API presets (`--preset github,hn,...`).
    pub fn merge_presets(&mut self, presets: &[String], cache_ttl_secs: Option<u64>) -> Result<()> {
        for raw_name in crate::presets::parse_preset_names(presets) {
            let (base_name, cfg) = crate::presets::build_preset(&raw_name, cache_ttl_secs)?;
            let mut name = base_name.clone();
            let mut suffix = 2usize;
            while self.servers.contains_key(&name) {
                name = format!("{base_name}_{suffix}");
                suffix += 1;
            }
            self.servers.insert(name, ServerConfig::Rest(cfg));
        }
        Ok(())
    }

    /// Apply a default HTTP response cache TTL to OpenAPI/REST servers that did not specify one.
    pub fn apply_default_cache_ttl(&mut self, cache_ttl_secs: Option<u64>) {
        let Some(ttl) = cache_ttl_secs else {
            return;
        };
        for server in self.servers.values_mut() {
            match server {
                ServerConfig::OpenApi(cfg) if cfg.cache_ttl_secs.is_none() => {
                    cfg.cache_ttl_secs = Some(ttl);
                }
                ServerConfig::Rest(cfg) if cfg.cache_ttl_secs.is_none() => {
                    cfg.cache_ttl_secs = Some(ttl);
                }
                _ => {}
            }
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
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
    OpenApi(crate::openapi::OpenApiConfig),
    Rest(crate::openapi::RestConfig),
}

pub struct Upstreams {
    runtime: OnceLock<Runtime>,
    servers: Vec<UpstreamServer>,
    routes: HashMap<String, Route>,
    catalog: Catalog,
    call_timeout: Duration,
    max_bytes: usize,
}

enum UpstreamBackend {
    Mcp {
        client: Client,
        child: Option<Child>,
    },
    OpenApi(Arc<crate::openapi::CompiledOpenApi>),
}

struct UpstreamServer {
    name: String,
    audit_host: Option<String>,
    backend: UpstreamBackend,
}

struct Route {
    server: usize,
    tool: String,
}

impl Upstreams {
    pub fn connect(path: &Path) -> Result<Self> {
        Self::connect_with_timeout(path, configured_call_timeout())
    }

    pub fn connect_with_timeout(path: &Path, call_timeout: Duration) -> Result<Self> {
        let config = read_config(path)?;
        Self::connect_config_with_timeout(config, call_timeout)
    }

    /// Connect all servers from an in-memory config. Fails if the config has no
    /// servers or if any server fails to connect / list tools.
    pub fn connect_config(config: UpstreamConfig) -> Result<Self> {
        Self::connect_config_with_timeout(config, configured_call_timeout())
    }

    pub fn connect_config_with_timeout(
        config: UpstreamConfig,
        call_timeout: Duration,
    ) -> Result<Self> {
        if config.servers.is_empty() {
            anyhow::bail!("upstream config has no servers");
        }
        let (upstreams, _) = Self::connect_inner(config, call_timeout, false)?;
        Ok(upstreams)
    }

    /// Connect a single OpenAPI spec (file path or URL; supports `name=spec` when `name` is `None`).
    pub fn connect_openapi(spec: &str, name: Option<&str>, read_only: bool) -> Result<Self> {
        let (server_name, resolved_spec) = match name.map(str::trim).filter(|n| !n.is_empty()) {
            Some(explicit) => (sanitize_namespace(explicit), spec.to_string()),
            None => parse_openapi_spec_arg(spec),
        };
        let mut config = UpstreamConfig::default();
        config.servers.insert(
            server_name,
            ServerConfig::OpenApi(crate::openapi::OpenApiConfig::from_spec(
                resolved_spec,
                read_only,
            )),
        );
        Self::connect_config(config)
    }

    /// Connect each server independently. Servers that fail to spawn, handshake
    /// or list tools are skipped and reported as `"{name}: {err:#}"` strings.
    /// An empty config (or all servers failing) yields an empty `Upstreams`.
    pub fn connect_config_resilient(config: UpstreamConfig) -> Result<(Self, Vec<String>)> {
        Self::connect_config_resilient_with_timeout(config, configured_call_timeout())
    }

    pub fn connect_config_resilient_with_timeout(
        config: UpstreamConfig,
        call_timeout: Duration,
    ) -> Result<(Self, Vec<String>)> {
        Self::connect_inner(config, call_timeout, true)
    }

    /// Validate all servers in an `UpstreamConfig` (OpenAPI, REST, HTTP, Stdio)
    /// and return a structured report for `nucage tools --validate`.
    pub fn validate_config(config: &UpstreamConfig) -> SpecValidationReport {
        let max_bytes = configured_max_upstream_bytes();
        let mut combined = SpecValidationReport::empty();
        if config.servers.is_empty() {
            combined.push_issue(
                "warning",
                "",
                "servers",
                "Upstream config defines no servers",
                Some("Add at least one `openapi`, `rest`, `http`, or `stdio` server.".to_string()),
            );
            return combined;
        }
        for (name, server_config) in &config.servers {
            match server_config {
                ServerConfig::OpenApi(cfg) => {
                    combined.merge(crate::openapi::validate_openapi_spec(name, cfg, max_bytes));
                }
                ServerConfig::Rest(cfg) => {
                    combined.merge(crate::openapi::validate_rest_config(name, cfg));
                }
                ServerConfig::Stdio { command, .. } => {
                    combined.servers_checked += 1;
                    if command.is_empty() {
                        combined.push_issue(
                            "error",
                            name,
                            "command",
                            "Stdio upstream `command` array is empty",
                            Some("Provide the executable and arguments in `command`.".to_string()),
                        );
                    }
                }
                ServerConfig::Http { url, .. } => {
                    combined.servers_checked += 1;
                    let trimmed = url.trim();
                    if trimmed.is_empty() {
                        combined.push_issue(
                            "error",
                            name,
                            "url",
                            "HTTP MCP upstream `url` is empty",
                            None,
                        );
                    } else if let Ok(parsed) = reqwest::Url::parse(trimmed) {
                        if !matches!(parsed.scheme(), "http" | "https") {
                            combined.push_issue(
                                "error",
                                name,
                                "url",
                                format!(
                                    "Unsupported HTTP MCP scheme `{}` (expected http or https)",
                                    parsed.scheme()
                                ),
                                None,
                            );
                        }
                    } else {
                        combined.push_issue(
                            "error",
                            name,
                            "url",
                            format!("Invalid HTTP MCP URL `{trimmed}`"),
                            None,
                        );
                    }
                }
            }
        }
        combined
    }

    fn ensure_runtime(&self) -> Result<&Runtime> {
        if let Some(rt) = self.runtime.get() {
            return Ok(rt);
        }
        let built = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .context("building upstream tokio runtime")?;
        let _ = self.runtime.set(built);
        Ok(self.runtime.get().expect("runtime initialized"))
    }

    fn connect_inner(
        config: UpstreamConfig,
        call_timeout: Duration,
        resilient: bool,
    ) -> Result<(Self, Vec<String>)> {
        let max_bytes = configured_max_upstream_bytes();
        let connect_timeout = configured_connect_timeout();

        let mut upstreams = Self {
            runtime: OnceLock::new(),
            servers: Vec::new(),
            routes: HashMap::new(),
            catalog: Catalog { tools: Vec::new() },
            call_timeout,
            max_bytes,
        };
        let mut errors = Vec::new();

        for (name, server_config) in config.servers {
            eprintln!("[nucage] connecting upstream `{name}`");

            match &server_config {
                ServerConfig::OpenApi(openapi_cfg) => {
                    let compiled_res = if !crate::openapi::is_remote_spec(&openapi_cfg.spec) {
                        // Local OpenAPI specs compile synchronously without spawning a Tokio runtime.
                        crate::openapi::CompiledOpenApi::compile_local(
                            &name,
                            openapi_cfg,
                            call_timeout,
                            max_bytes,
                        )
                    } else {
                        let runtime = upstreams.ensure_runtime()?;
                        runtime.block_on(async {
                            tokio::time::timeout(
                                connect_timeout,
                                crate::openapi::CompiledOpenApi::compile(
                                    &name,
                                    openapi_cfg,
                                    call_timeout,
                                    max_bytes,
                                ),
                            )
                            .await
                            .map_err(|_| {
                                anyhow::anyhow!(
                                    "compiling OpenAPI upstream `{name}` timed out after {}",
                                    format_duration(connect_timeout)
                                )
                            })?
                        })
                    };
                    let compiled = match compiled_res {
                        Ok(ok) => Arc::new(ok),
                        Err(err) => {
                            if resilient {
                                eprintln!("[nucage] upstream `{name}` failed: {err:#}");
                                errors.push(format!("{name}: {err:#}"));
                                continue;
                            }
                            return Err(err)
                                .with_context(|| format!("compiling OpenAPI upstream `{name}`"));
                        }
                    };

                    let listed_count = compiled.tools().len();
                    let server_index = upstreams.servers.len();
                    upstreams.routes.reserve(listed_count);
                    upstreams.catalog.tools.reserve(listed_count);
                    for tool in compiled.tools() {
                        upstreams.routes.insert(
                            tool.op.clone(),
                            Route {
                                server: server_index,
                                tool: tool.op.clone(),
                            },
                        );
                        upstreams.catalog.tools.push(tool.clone());
                    }
                    eprintln!("[nucage] upstream `{name}` connected ({listed_count} tools)");
                    upstreams.servers.push(UpstreamServer {
                        name,
                        audit_host: None,
                        backend: UpstreamBackend::OpenApi(compiled),
                    });
                }
                ServerConfig::Rest(rest_cfg) => {
                    let compiled_res = crate::openapi::CompiledOpenApi::compile_rest(
                        &name,
                        rest_cfg,
                        call_timeout,
                        max_bytes,
                    );
                    let compiled = match compiled_res {
                        Ok(ok) => Arc::new(ok),
                        Err(err) => {
                            if resilient {
                                eprintln!("[nucage] upstream `{name}` failed: {err:#}");
                                errors.push(format!("{name}: {err:#}"));
                                continue;
                            }
                            return Err(err)
                                .with_context(|| format!("compiling REST upstream `{name}`"));
                        }
                    };

                    let listed_count = compiled.tools().len();
                    let server_index = upstreams.servers.len();
                    upstreams.routes.reserve(listed_count);
                    upstreams.catalog.tools.reserve(listed_count);
                    for tool in compiled.tools() {
                        upstreams.routes.insert(
                            tool.op.clone(),
                            Route {
                                server: server_index,
                                tool: tool.op.clone(),
                            },
                        );
                        upstreams.catalog.tools.push(tool.clone());
                    }
                    eprintln!("[nucage] upstream `{name}` connected ({listed_count} tools)");
                    upstreams.servers.push(UpstreamServer {
                        name,
                        audit_host: None,
                        backend: UpstreamBackend::OpenApi(compiled),
                    });
                }
                ServerConfig::Stdio { .. } | ServerConfig::Http { .. } => {
                    let audit_host = match &server_config {
                        ServerConfig::Http { url, .. } => reqwest::Url::parse(url.trim())
                            .ok()
                            .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase())),
                        _ => None,
                    };
                    let runtime = upstreams.ensure_runtime()?;
                    let result = connect_and_list(
                        runtime,
                        &name,
                        &server_config,
                        call_timeout,
                        connect_timeout,
                        max_bytes,
                    );
                    let (client, child, listed) = match result {
                        Ok(ok) => ok,
                        Err(err) => {
                            if resilient {
                                eprintln!("[nucage] upstream `{name}` failed: {err:#}");
                                errors.push(format!("{name}: {err:#}"));
                                continue;
                            }
                            // `upstreams` drops here, reaping already-connected children.
                            return Err(err);
                        }
                    };

                    let listed_count = listed.len();
                    let server_index = upstreams.servers.len();
                    for tool in listed {
                        let original = tool.name.to_string();
                        let op = format!("{}_{}", sanitize(&name), sanitize(&original));
                        upstreams.routes.insert(
                            op.clone(),
                            Route {
                                server: server_index,
                                tool: original.clone(),
                            },
                        );
                        upstreams.catalog.tools.push(to_tool_def(&name, &op, &tool));
                    }
                    eprintln!("[nucage] upstream `{name}` connected ({listed_count} tools)");
                    upstreams.servers.push(UpstreamServer {
                        name,
                        audit_host,
                        backend: UpstreamBackend::Mcp { client, child },
                    });
                }
            }
        }

        Ok((upstreams, errors))
    }

    /// Number of successfully connected upstream servers.
    pub fn server_count(&self) -> usize {
        self.servers.len()
    }

    /// Names of successfully connected upstream servers, in connection order.
    pub fn server_names(&self) -> Vec<String> {
        self.servers.iter().map(|s| s.name.clone()).collect()
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn call(&self, op: &str, args: &Map<String, Value>) -> Result<Value, String> {
        self.call_owned(op, args.clone())
    }

    /// Execute an upstream tool call taking owned arguments and returning an owned
    /// `serde_json::Value`. Safe under arbitrary concurrent `par-each` fan-out and
    /// safe even if invoked from within another Tokio runtime thread.
    pub fn call_owned(&self, op: &str, args: Map<String, Value>) -> Result<Value, String> {
        let route = self
            .routes
            .get(op)
            .ok_or_else(|| format!("unknown upstream tool `{op}`"))?;
        let server = self
            .servers
            .get(route.server)
            .ok_or_else(|| format!("missing upstream server for `{op}`"))?;
        let runtime = self
            .ensure_runtime()
            .map_err(|e| format!("{e:#}"))?;

        let server_name = server.name.clone();
        let tool_name = route.tool.clone();
        let max_bytes = self.max_bytes;
        let timeout = match &server.backend {
            UpstreamBackend::OpenApi(compiled) => compiled.call_timeout(),
            UpstreamBackend::Mcp { .. } => self.call_timeout,
        };

        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let handle = match &server.backend {
            UpstreamBackend::Mcp { client, .. } => {
                let params = CallToolRequestParams::new(tool_name.clone()).with_arguments(args);
                let peer = client.peer().clone();
                let audit_host = server.audit_host.clone();
                runtime.spawn(async move {
                    let outcome =
                        match tokio::time::timeout(timeout, peer.call_tool(params)).await {
                            Ok(Ok(result)) => {
                                let res = mcp_result_to_json(result, max_bytes);
                                let bytes = res
                                    .as_ref()
                                    .ok()
                                    .and_then(|v| serde_json::to_vec(v).ok())
                                    .map(|b| b.len())
                                    .unwrap_or(0);
                                (
                                    res,
                                    Some(UpstreamAuditMeta {
                                        host: audit_host,
                                        response_bytes: bytes,
                                    }),
                                    0usize,
                                )
                            }
                            Ok(Err(e)) => (
                                Err(format!(
                                    "upstream `{server_name}` tool `{tool_name}` failed: {e}"
                                )),
                                Some(UpstreamAuditMeta {
                                    host: audit_host,
                                    response_bytes: 0,
                                }),
                                0usize,
                            ),
                            Err(_) => (
                                Err(format!(
                                    "upstream `{server_name}` tool `{tool_name}` timed out after {}",
                                    format_duration(timeout)
                                )),
                                None,
                                0usize,
                            ),
                        };
                    let _ = tx.send(outcome);
                })
            }
            UpstreamBackend::OpenApi(compiled) => {
                let compiled = Arc::clone(compiled);
                runtime.spawn(async move {
                    let outcome = match tokio::time::timeout(
                        timeout,
                        compiled.call_owned_audited(&tool_name, args),
                    )
                    .await
                    {
                        Ok(res) => res,
                        Err(_) => (
                            Err(format!(
                                "upstream `{server_name}` tool `{tool_name}` timed out after {}",
                                format_duration(timeout)
                            )),
                            None,
                            0usize,
                        ),
                    };
                    let _ = tx.send(outcome);
                })
            }
        };

        let outer_timeout = timeout.saturating_add(Duration::from_millis(500));
        match rx.recv_timeout(outer_timeout) {
            Ok((outcome, audit, cache_hits)) => {
                if let Some(meta) = audit {
                    crate::sandbox::record_upstream_audit(
                        meta.host.as_deref(),
                        meta.response_bytes,
                    );
                }
                for _ in 0..cache_hits {
                    crate::sandbox::record_cache_hit();
                }
                outcome
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                handle.abort();
                Err(format!(
                    "upstream `{}` tool `{}` timed out after {}",
                    server.name,
                    route.tool,
                    format_duration(timeout)
                ))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(format!(
                "upstream `{}` tool `{}` task terminated unexpectedly",
                server.name, route.tool
            )),
        }
    }

    /// Zero-DOM streaming Nushell fast path for upstream OpenAPI and MCP calls.
    ///
    /// - OpenAPI responses bypass `serde_json::Value` completely via `call_raw` ->
    ///   `crate::value::json_bytes_to_pipeline`.
    /// - MCP `ContentBlock::Text` responses move `String::into_bytes()` straight into
    ///   `json_bytes_to_pipeline` without intermediate DOM allocation.
    pub fn call_nu(
        &self,
        op: &str,
        args: Map<String, Value>,
        span: Span,
        signals: Signals,
    ) -> Result<PipelineData, String> {
        let route = self
            .routes
            .get(op)
            .ok_or_else(|| format!("unknown upstream tool `{op}`"))?;
        let server = self
            .servers
            .get(route.server)
            .ok_or_else(|| format!("missing upstream server for `{op}`"))?;
        let runtime = self
            .ensure_runtime()
            .map_err(|e| format!("{e:#}"))?;

        let server_name = server.name.clone();
        let tool_name = route.tool.clone();
        let max_bytes = self.max_bytes;
        let timeout = match &server.backend {
            UpstreamBackend::OpenApi(compiled) => compiled.call_timeout(),
            UpstreamBackend::Mcp { .. } => self.call_timeout,
        };

        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let handle = match &server.backend {
            UpstreamBackend::Mcp { client, .. } => {
                let params = CallToolRequestParams::new(tool_name.clone()).with_arguments(args);
                let peer = client.peer().clone();
                let audit_host = server.audit_host.clone();
                runtime.spawn(async move {
                    let outcome =
                        match tokio::time::timeout(timeout, peer.call_tool(params)).await {
                            Ok(Ok(result)) => {
                                let res = mcp_result_to_raw(result, max_bytes);
                                let bytes = match &res {
                                    Ok(RawUpstreamOutcome::Empty) => 0,
                                    Ok(RawUpstreamOutcome::JsonBytes(b)) => b.len(),
                                    Ok(RawUpstreamOutcome::Text(s)) => s.len(),
                                    Ok(RawUpstreamOutcome::JsonValue(v)) => {
                                        serde_json::to_vec(v).map(|b| b.len()).unwrap_or(0)
                                    }
                                    Err(_) => 0,
                                };
                                (
                                    res,
                                    Some(UpstreamAuditMeta {
                                        host: audit_host,
                                        response_bytes: bytes,
                                    }),
                                    0usize,
                                )
                            }
                            Ok(Err(e)) => (
                                Err(format!(
                                    "upstream `{server_name}` tool `{tool_name}` failed: {e}"
                                )),
                                Some(UpstreamAuditMeta {
                                    host: audit_host,
                                    response_bytes: 0,
                                }),
                                0usize,
                            ),
                            Err(_) => (
                                Err(format!(
                                    "upstream `{server_name}` tool `{tool_name}` timed out after {}",
                                    format_duration(timeout)
                                )),
                                None,
                                0usize,
                            ),
                        };
                    let _ = tx.send(outcome);
                })
            }
            UpstreamBackend::OpenApi(compiled) => {
                let compiled = Arc::clone(compiled);
                runtime.spawn(async move {
                    let outcome = match tokio::time::timeout(
                        timeout,
                        compiled.call_raw_audited(&tool_name, args),
                    )
                    .await
                    {
                        Ok((Ok(OpenApiResponse::Empty), audit, cache_hits)) => {
                            (Ok(RawUpstreamOutcome::Empty), audit, cache_hits)
                        }
                        Ok((Ok(OpenApiResponse::JsonBytes(bytes)), audit, cache_hits)) => {
                            (Ok(RawUpstreamOutcome::JsonBytes(bytes)), audit, cache_hits)
                        }
                        Ok((Ok(OpenApiResponse::Text(text)), audit, cache_hits)) => {
                            (Ok(RawUpstreamOutcome::Text(text)), audit, cache_hits)
                        }
                        Ok((Err(err), audit, cache_hits)) => (Err(err), audit, cache_hits),
                        Err(_) => (
                            Err(format!(
                                "upstream `{server_name}` tool `{tool_name}` timed out after {}",
                                format_duration(timeout)
                            )),
                            None,
                            0usize,
                        ),
                    };
                    let _ = tx.send(outcome);
                })
            }
        };

        let outer_timeout = timeout.saturating_add(Duration::from_millis(500));
        let (raw_res, audit, cache_hits) = match rx.recv_timeout(outer_timeout) {
            Ok(triple) => triple,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                handle.abort();
                return Err(format!(
                    "upstream `{}` tool `{}` timed out after {}",
                    server.name,
                    route.tool,
                    format_duration(timeout)
                ));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err(format!(
                    "upstream `{}` tool `{}` task terminated unexpectedly",
                    server.name, route.tool
                ));
            }
        };

        if let Some(meta) = audit {
            crate::sandbox::record_upstream_audit(meta.host.as_deref(), meta.response_bytes);
        }
        for _ in 0..cache_hits {
            crate::sandbox::record_cache_hit();
        }
        let raw_outcome = raw_res?;

        match raw_outcome {
            RawUpstreamOutcome::Empty => Ok(PipelineData::value(NuValue::nothing(span), None)),
            RawUpstreamOutcome::Text(s) => Ok(PipelineData::value(NuValue::string(s, span), None)),
            RawUpstreamOutcome::JsonBytes(bytes) => {
                crate::value::json_bytes_to_pipeline(bytes, span, signals)
            }
            RawUpstreamOutcome::JsonValue(Value::Array(items)) => {
                let iter = items
                    .into_iter()
                    .map(move |item| crate::value::json_to_nu_owned(item, span));
                Ok(PipelineData::list_stream(
                    ListStream::new(iter, span, signals),
                    None,
                ))
            }
            RawUpstreamOutcome::JsonValue(other) => Ok(PipelineData::value(
                crate::value::json_to_nu_owned(other, span),
                None,
            )),
        }
    }
}

enum RawUpstreamOutcome {
    Empty,
    JsonBytes(Vec<u8>),
    Text(String),
    JsonValue(Value),
}

pub fn read_config(path: &Path) -> Result<UpstreamConfig> {
    let text = fs::read_to_string(path)
        .with_context(|| format!("reading upstream config {}", path.display()))?;
    serde_json::from_str(&text)
        .with_context(|| format!("parsing upstream config {}", path.display()))
}

/// Parse a CLI `--openapi` argument (`SPEC` or `name=SPEC`) into `(namespace, spec)`.
pub fn parse_openapi_spec_arg(raw: &str) -> (String, String) {
    if let Some(eq_idx) = raw.find('=') {
        let prefix = &raw[..eq_idx];
        let rest = &raw[eq_idx + 1..];
        let looks_like_name = !prefix.is_empty()
            && !rest.is_empty()
            && prefix
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        if looks_like_name {
            return (sanitize_namespace(prefix), rest.to_string());
        }
    }
    (derive_openapi_namespace(raw), raw.to_string())
}

fn derive_openapi_namespace(spec: &str) -> String {
    const GENERIC_STEMS: &[&str] = &[
        "openapi",
        "swagger",
        "spec",
        "schema",
        "api",
        "v1",
        "v2",
        "v3",
        "v4",
        "index",
        "docs",
    ];

    let trimmed = spec.trim();
    if let Some(after_scheme) = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
    {
        let without_frag = after_scheme.split('#').next().unwrap_or(after_scheme);
        let without_query = without_frag.split('?').next().unwrap_or(without_frag);
        let mut parts = without_query.splitn(2, '/');
        let authority = parts.next().unwrap_or("");
        let path_part = parts.next().unwrap_or("");

        if let Some(last_seg) = path_part.rsplit('/').find(|s| !s.is_empty()) {
            let stem = strip_spec_extension(last_seg);
            let stem_clean = sanitize_namespace(stem);
            if !stem_clean.is_empty() && !GENERIC_STEMS.contains(&stem_clean.as_str()) {
                return stem_clean;
            }
        }

        let host = authority
            .rsplit('@')
            .next()
            .unwrap_or(authority)
            .split(':')
            .next()
            .unwrap_or("")
            .trim_matches(|c| c == '[' || c == ']');
        let is_ip_or_local = host.is_empty()
            || host.eq_ignore_ascii_case("localhost")
            || host.parse::<std::net::IpAddr>().is_ok();
        if !is_ip_or_local {
            let stripped = host
                .strip_prefix("api.")
                .or_else(|| host.strip_prefix("www."))
                .or_else(|| host.strip_prefix("docs."))
                .unwrap_or(host);
            if let Some(label) = stripped.split('.').next().filter(|s| !s.is_empty()) {
                return sanitize_namespace(label);
            }
        }

        if let Some(last_seg) = path_part.rsplit('/').find(|s| !s.is_empty()) {
            let stem = sanitize_namespace(strip_spec_extension(last_seg));
            if !stem.is_empty() {
                return stem;
            }
        }
        return "api".to_string();
    }

    if let Some(stem) = Path::new(trimmed)
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
    {
        return sanitize_namespace(stem);
    }
    "api".to_string()
}

fn strip_spec_extension(segment: &str) -> &str {
    for ext in [".json", ".yaml", ".yml", ".JSON", ".YAML", ".YML"] {
        if let Some(stripped) = segment.strip_suffix(ext) {
            if !stripped.is_empty() {
                return stripped;
            }
        }
    }
    segment
}

fn sanitize_namespace(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_sep = false;
    for c in raw.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
            prev_sep = false;
        } else if (c == '-' || c == '_') && !out.is_empty() && !prev_sep {
            out.push(c);
            prev_sep = true;
        } else if !out.is_empty() && !prev_sep {
            out.push('-');
            prev_sep = true;
        }
    }
    while out.ends_with('-') || out.ends_with('_') {
        out.pop();
    }
    if out.is_empty() {
        "api".to_string()
    } else {
        out
    }
}

/// Connect one server and list its tools, bounded by `connect_timeout` for each
/// phase. On listing failure the spawned child (if any) is killed and reaped.
fn connect_and_list(
    runtime: &Runtime,
    name: &str,
    server_config: &ServerConfig,
    call_timeout: Duration,
    connect_timeout: Duration,
    max_bytes: usize,
) -> Result<(Client, Option<Child>, Vec<Tool>)> {
    let (client, mut child) = runtime
        .block_on(async {
            tokio::time::timeout(
                connect_timeout,
                connect_one(name, server_config, call_timeout, max_bytes),
            )
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "connecting upstream `{name}` timed out after {}",
                    format_duration(connect_timeout)
                )
            })?
        })
        .with_context(|| format!("connecting upstream `{name}`"))?;

    let listed_res = runtime.block_on(async {
        tokio::time::timeout(connect_timeout, client.list_all_tools())
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "listing tools from `{name}` timed out after {}",
                    format_duration(connect_timeout)
                )
            })?
            .map_err(anyhow::Error::from)
    });

    match listed_res {
        Ok(listed) => Ok((client, child, listed)),
        Err(err) => {
            if let Some(ch) = child.as_mut() {
                runtime.block_on(kill_and_reap(ch));
            }
            drop(client);
            Err(err).with_context(|| format!("listing tools from `{name}`"))
        }
    }
}

pub fn configured_max_upstream_bytes() -> usize {
    std::env::var("NUCAGE_MAX_UPSTREAM_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(MAX_UPSTREAM_BYTES)
}

fn configured_call_timeout() -> Duration {
    if let Some(ms) = std::env::var("NUCAGE_UPSTREAM_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&ms| ms > 0)
    {
        return Duration::from_millis(ms);
    }
    std::env::var("NUCAGE_UPSTREAM_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&secs| secs > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_CALL_TIMEOUT)
}

fn configured_connect_timeout() -> Duration {
    if let Some(ms) = std::env::var("NUCAGE_UPSTREAM_CONNECT_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&ms| ms > 0)
    {
        return Duration::from_millis(ms);
    }
    CONNECT_TIMEOUT
}

fn format_duration(d: Duration) -> String {
    let ms = d.as_millis();
    if ms >= 1000 && ms % 1000 == 0 {
        format!("{}s", ms / 1000)
    } else {
        format!("{ms}ms")
    }
}

async fn kill_and_reap(child: &mut Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_millis(500), child.wait()).await;
}

impl Drop for Upstreams {
    fn drop(&mut self) {
        for server in &mut self.servers {
            if let UpstreamBackend::Mcp {
                child: Some(child), ..
            } = &mut server.backend
            {
                let _ = child.start_kill();
            }
        }
        let runtime = self.runtime.take();
        let mut servers = std::mem::take(&mut self.servers);
        if runtime.is_none() && servers.is_empty() {
            return;
        }

        let teardown = move || {
            if let Some(rt) = runtime {
                rt.block_on(async {
                    for server in &mut servers {
                        if let UpstreamBackend::Mcp {
                            child: Some(child), ..
                        } = &mut server.backend
                        {
                            kill_and_reap(child).await;
                        }
                    }
                });
                drop(servers);
                rt.shutdown_timeout(Duration::from_millis(500));
            } else {
                drop(servers);
            }
        };

        if tokio::runtime::Handle::try_current().is_ok() {
            // Cannot drop a Tokio Runtime inside another Tokio runtime thread.
            std::thread::spawn(teardown);
        } else {
            // Reap child processes synchronously so zero zombies/orphans survive drop.
            teardown();
        }
    }
}

/// `AsyncRead` wrapper for stdio upstream stdout that enforces a strict per-line
/// (per JSON-RPC message) byte cap, preventing unbounded line-buffer OOMs from
/// malicious or malfunctioning child processes.
struct CappedLineReader<R> {
    inner: R,
    max_line_bytes: usize,
    current_line_bytes: usize,
}

impl<R> CappedLineReader<R> {
    fn new(inner: R, max_line_bytes: usize) -> Self {
        Self {
            inner,
            max_line_bytes,
            current_line_bytes: 0,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for CappedLineReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let newly_read = &buf.filled()[before..];
                for &byte in newly_read {
                    if byte == b'\n' {
                        this.current_line_bytes = 0;
                    } else {
                        this.current_line_bytes = this.current_line_bytes.saturating_add(1);
                        if this.current_line_bytes > this.max_line_bytes {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!(
                                    "upstream stdio message exceeded max size ({} bytes)",
                                    this.max_line_bytes
                                ),
                            )));
                        }
                    }
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

async fn connect_one(
    name: &str,
    config: &ServerConfig,
    call_timeout: Duration,
    max_bytes: usize,
) -> Result<(Client, Option<Child>)> {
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
            let capped_stdout = CappedLineReader::new(stdout, max_bytes);
            match ().serve((capped_stdout, stdin)).await {
                Ok(client) => Ok((client, Some(child))),
                Err(err) => {
                    kill_and_reap(&mut child).await;
                    Err(err.into())
                }
            }
        }
        ServerConfig::Http { url, headers } => {
            if url.trim().is_empty() {
                anyhow::bail!("http upstream url is empty");
            }
            let transport =
                StreamableHttpTransport::new(url.clone(), headers.clone(), call_timeout, max_bytes)?;
            let client = ().serve(transport).await?;
            Ok((client, None))
        }
        ServerConfig::OpenApi(_) | ServerConfig::Rest(_) => {
            anyhow::bail!("internal error: OpenAPI/REST upstream dispatched through MCP connector")
        }
    }
}

#[derive(Debug)]
struct HttpTransportError(String);

impl HttpTransportError {
    fn redacted(msg: String, secrets: &[String]) -> Self {
        Self(crate::openapi::redact_secrets(&msg, secrets))
    }
}

impl fmt::Display for HttpTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for HttpTransportError {}

/// Streamable HTTP MCP client transport (POST JSON-RPC -> JSON or SSE response,
/// with `Mcp-Session-Id` tracking, custom `${ENV_VAR}` headers + secret redaction,
/// bounded streaming reads, concurrent post-handshake fan-out, and `DELETE` on close).
struct StreamableHttpTransport {
    client: reqwest::Client,
    url: String,
    headers: Arc<Vec<(String, String)>>,
    secrets: Arc<Vec<String>>,
    session_id: Arc<RwLock<Option<String>>>,
    protocol_version: Arc<RwLock<Option<String>>>,
    initialized: Arc<AtomicBool>,
    request_timeout: Duration,
    max_bytes: usize,
    tx: Option<mpsc::UnboundedSender<RxJsonRpcMessage<RoleClient>>>,
    rx: mpsc::UnboundedReceiver<RxJsonRpcMessage<RoleClient>>,
}

impl StreamableHttpTransport {
    fn new(
        url: String,
        headers: BTreeMap<String, String>,
        request_timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self> {
        let (resolved_headers, secrets) = crate::openapi::interpolate_env_headers(&headers);
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .context("building HTTP client for Streamable HTTP upstream")?;
        let (tx, rx) = mpsc::unbounded_channel();
        Ok(Self {
            client,
            url,
            headers: Arc::new(resolved_headers),
            secrets: Arc::new(secrets),
            session_id: Arc::new(RwLock::new(None)),
            protocol_version: Arc::new(RwLock::new(None)),
            initialized: Arc::new(AtomicBool::new(false)),
            request_timeout,
            max_bytes,
            tx: Some(tx),
            rx,
        })
    }
}

/// Read an HTTP response body in chunks up to `max_bytes`, aborting immediately on overflow.
async fn read_response_bounded(
    resp: &mut reqwest::Response,
    max_bytes: usize,
    url: &str,
    secrets: &[String],
) -> Result<Vec<u8>, HttpTransportError> {
    if let Some(content_len) = resp.content_length() {
        if content_len > max_bytes as u64 {
            return Err(HttpTransportError::redacted(
                format!(
                    "HTTP response from {url} declared Content-Length {content_len} exceeding max size ({max_bytes} bytes)"
                ),
                secrets,
            ));
        }
    }
    let initial_cap = resp
        .content_length()
        .map(|n| (n as usize).min(max_bytes).min(64 * 1024))
        .unwrap_or(0);
    let mut buf = Vec::with_capacity(initial_cap);
    while let Some(chunk) = resp.chunk().await.map_err(|e| {
        HttpTransportError::redacted(
            format!("reading HTTP response body from {url}: {e}"),
            secrets,
        )
    })? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(HttpTransportError::redacted(
                format!("HTTP response from {url} exceeded max size ({max_bytes} bytes)"),
                secrets,
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// Read at most `limit` bytes of an HTTP error body for diagnostics without risking OOM.
async fn read_error_snippet(resp: &mut reqwest::Response, limit: usize) -> String {
    let mut buf = Vec::new();
    while buf.len() < limit {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = limit - buf.len();
                let take = chunk.len().min(remaining);
                buf.extend_from_slice(&chunk[..take]);
            }
            _ => break,
        }
    }
    String::from_utf8_lossy(&buf).chars().take(512).collect()
}

#[allow(clippy::too_many_arguments)]
async fn execute_http_post(
    client: reqwest::Client,
    url: String,
    headers: Arc<Vec<(String, String)>>,
    secrets: Arc<Vec<String>>,
    session_id: Arc<RwLock<Option<String>>>,
    protocol_version: Arc<RwLock<Option<String>>>,
    initialized: Arc<AtomicBool>,
    tx: mpsc::UnboundedSender<RxJsonRpcMessage<RoleClient>>,
    body: Vec<u8>,
    expect_response: bool,
    max_bytes: usize,
) -> Result<(), HttpTransportError> {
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

    let mut resp = req.body(body).send().await.map_err(|e| {
        HttpTransportError::redacted(format!("HTTP POST to {url} failed: {e}"), &secrets)
    })?;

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
        let snippet = read_error_snippet(&mut resp, MAX_HTTP_ERROR_BODY_BYTES).await;
        return Err(HttpTransportError::redacted(
            format!("HTTP {status} from {url}: {snippet}"),
            &secrets,
        ));
    }

    if status == reqwest::StatusCode::ACCEPTED || status == reqwest::StatusCode::NO_CONTENT {
        if expect_response {
            return Err(HttpTransportError::redacted(
                format!("HTTP {status} empty response from {url} for JSON-RPC request"),
                &secrets,
            ));
        }
        return Ok(());
    }

    let raw_bytes = read_response_bounded(&mut resp, max_bytes, &url, &secrets).await?;
    let text = String::from_utf8(raw_bytes).map_err(|e| {
        HttpTransportError::redacted(
            format!("invalid UTF-8 in HTTP response from {url}: {e}"),
            &secrets,
        )
    })?;
    if text.trim().is_empty() {
        if expect_response {
            return Err(HttpTransportError::redacted(
                format!("empty HTTP response body from {url} for JSON-RPC request"),
                &secrets,
            ));
        }
        return Ok(());
    }

    let payloads = if content_type.contains("text/event-stream") {
        parse_sse_data_events(&text)
    } else {
        vec![text]
    };

    let mut delivered = 0usize;
    for payload in payloads {
        let trimmed = payload.trim();
        if trimmed.is_empty() {
            continue;
        }
        let raw: Value = serde_json::from_str(trimmed).map_err(|e| {
            HttpTransportError::redacted(
                format!("invalid JSON-RPC response from {url}: {e}"),
                &secrets,
            )
        })?;
        if let Some(ver) = raw
            .get("result")
            .and_then(|r| r.get("protocolVersion"))
            .and_then(Value::as_str)
        {
            *protocol_version.write().await = Some(ver.to_string());
            initialized.store(true, Ordering::Release);
        }
        if let Value::Array(batch) = raw {
            for entry in batch {
                let msg: RxJsonRpcMessage<RoleClient> =
                    serde_json::from_value(entry).map_err(|e| {
                        HttpTransportError::redacted(
                            format!("decoding JSON-RPC batch entry: {e}"),
                            &secrets,
                        )
                    })?;
                tx.send(msg).map_err(|_| {
                    HttpTransportError("HTTP transport receiver dropped".to_string())
                })?;
                delivered += 1;
            }
        } else {
            let msg: RxJsonRpcMessage<RoleClient> = serde_json::from_value(raw).map_err(|e| {
                HttpTransportError::redacted(
                    format!("decoding JSON-RPC message: {e}"),
                    &secrets,
                )
            })?;
            tx.send(msg).map_err(|_| {
                HttpTransportError("HTTP transport receiver dropped".to_string())
            })?;
            delivered += 1;
        }
    }

    if expect_response && delivered == 0 {
        return Err(HttpTransportError::redacted(
            format!("HTTP response from {url} contained no JSON-RPC payloads"),
            &secrets,
        ));
    }

    Ok(())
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
        let secrets = self.secrets.clone();
        let session_id = self.session_id.clone();
        let protocol_version = self.protocol_version.clone();
        let initialized = self.initialized.clone();
        let request_timeout = self.request_timeout;
        let max_bytes = self.max_bytes;
        let tx = self.tx.clone();

        async move {
            let Some(tx) = tx else {
                return Err(HttpTransportError("HTTP transport is closed".to_string()));
            };

            let item_json = serde_json::to_value(&item)
                .map_err(|e| HttpTransportError(format!("serializing JSON-RPC message: {e}")))?;
            let req_id = item_json.get("id").cloned();
            let expect_response = req_id.is_some();
            let body = serde_json::to_vec(&item_json)
                .map_err(|e| HttpTransportError(format!("serializing JSON-RPC message: {e}")))?;

            // Keep initial handshake inline so connection/auth errors surface immediately,
            // then dispatch post-handshake requests concurrently so `par-each` fan-outs
            // never head-of-line block behind a single slow HTTP call.
            if !initialized.load(Ordering::Acquire) {
                let secrets_timeout = secrets.clone();
                return tokio::time::timeout(
                    request_timeout,
                    execute_http_post(
                        client,
                        url.clone(),
                        headers,
                        secrets,
                        session_id,
                        protocol_version,
                        initialized,
                        tx,
                        body,
                        expect_response,
                        max_bytes,
                    ),
                )
                .await
                .map_err(|_| {
                    HttpTransportError::redacted(
                        format!(
                            "HTTP request to {url} timed out after {}",
                            format_duration(request_timeout)
                        ),
                        &secrets_timeout,
                    )
                })?;
            }

            let tx_err = tx.clone();
            tokio::spawn(async move {
                let secrets_timeout = secrets.clone();
                let res = tokio::time::timeout(
                    request_timeout,
                    execute_http_post(
                        client,
                        url.clone(),
                        headers,
                        secrets,
                        session_id,
                        protocol_version,
                        initialized,
                        tx,
                        body,
                        expect_response,
                        max_bytes,
                    ),
                )
                .await;

                let err_msg = match res {
                    Ok(Ok(())) => return,
                    Ok(Err(e)) => e.to_string(),
                    Err(_) => crate::openapi::redact_secrets(
                        &format!(
                            "HTTP request to {url} timed out after {}",
                            format_duration(request_timeout)
                        ),
                        &secrets_timeout,
                    ),
                };

                if let Some(id) = req_id {
                    let synthetic = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32000,
                            "message": err_msg,
                        }
                    });
                    if let Ok(msg) =
                        serde_json::from_value::<RxJsonRpcMessage<RoleClient>>(synthetic)
                    {
                        let _ = tx_err.send(msg);
                    }
                }
            });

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
        mutating: false,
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

fn extract_mcp_text_and_check(
    result: CallToolResult,
    max_bytes: usize,
) -> Result<(Option<Value>, String), String> {
    let mut total_text_bytes = 0usize;
    let mut text_blocks = 0usize;
    for block in &result.content {
        if let ContentBlock::Text(t) = block {
            total_text_bytes = total_text_bytes.saturating_add(t.text.len());
            if text_blocks > 0 {
                total_text_bytes = total_text_bytes.saturating_add(1);
            }
            text_blocks += 1;
            if total_text_bytes > max_bytes {
                return Err(format!(
                    "upstream tool response exceeded max size ({max_bytes} bytes)"
                ));
            }
        }
    }

    let text = if text_blocks == 0 {
        String::new()
    } else if text_blocks == 1 {
        // Move the single text block without an extra allocation/clone.
        result
            .content
            .into_iter()
            .find_map(|block| match block {
                ContentBlock::Text(t) => Some(t.text),
                _ => None,
            })
            .unwrap_or_default()
    } else {
        let mut joined = String::with_capacity(total_text_bytes);
        let mut first = true;
        for block in result.content {
            if let ContentBlock::Text(t) = block {
                if !first {
                    joined.push('\n');
                }
                first = false;
                joined.push_str(&t.text);
            }
        }
        joined
    };

    if result.is_error == Some(true) {
        return Err(if text.is_empty() {
            "upstream tool returned an error".to_string()
        } else {
            text
        });
    }

    Ok((result.structured_content, text))
}

fn mcp_result_to_json(result: CallToolResult, max_bytes: usize) -> Result<Value, String> {
    let (structured, text) = extract_mcp_text_and_check(result, max_bytes)?;
    if let Some(structured) = structured {
        return Ok(structured);
    }
    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::String(text)))
}

fn mcp_result_to_raw(
    result: CallToolResult,
    max_bytes: usize,
) -> Result<RawUpstreamOutcome, String> {
    let (structured, text) = extract_mcp_text_and_check(result, max_bytes)?;
    if let Some(structured) = structured {
        return Ok(RawUpstreamOutcome::JsonValue(structured));
    }
    if text.trim().is_empty() {
        return Ok(RawUpstreamOutcome::Empty);
    }
    Ok(RawUpstreamOutcome::JsonBytes(text.into_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_openapi_spec_arg_names_and_urls() {
        assert_eq!(
            parse_openapi_spec_arg("petstore.yaml"),
            ("petstore".to_string(), "petstore.yaml".to_string())
        );
        assert_eq!(
            parse_openapi_spec_arg("/tmp/specs/github.json"),
            ("github".to_string(), "/tmp/specs/github.json".to_string())
        );
        assert_eq!(
            parse_openapi_spec_arg("gh=https://api.github.com/openapi.json"),
            (
                "gh".to_string(),
                "https://api.github.com/openapi.json".to_string()
            )
        );
        assert_eq!(
            parse_openapi_spec_arg("https://api.github.com/openapi.json"),
            (
                "github".to_string(),
                "https://api.github.com/openapi.json".to_string()
            )
        );
        assert_eq!(
            parse_openapi_spec_arg("https://petstore3.swagger.io/api/v3/openapi.json"),
            (
                "petstore3".to_string(),
                "https://petstore3.swagger.io/api/v3/openapi.json".to_string()
            )
        );
        assert_eq!(
            parse_openapi_spec_arg("https://example.com/spec?v=3"),
            (
                "example".to_string(),
                "https://example.com/spec?v=3".to_string()
            )
        );
        assert_eq!(
            parse_openapi_spec_arg("http://127.0.0.1:8080/openapi.json"),
            (
                "openapi".to_string(),
                "http://127.0.0.1:8080/openapi.json".to_string()
            )
        );
    }

    #[test]
    fn deserialize_openapi_server_config_and_merge() {
        let json_cfg = r#"{
            "servers": {
                "petstore": {
                    "type": "openapi",
                    "spec": "petstore.yaml"
                },
                "writable": {
                    "type": "openapi",
                    "spec": "https://api.example.com/openapi.json",
                    "read_only": false,
                    "headers": { "Authorization": "Bearer ${TEST_TOKEN}" }
                }
            }
        }"#;
        let mut cfg: UpstreamConfig = serde_json::from_str(json_cfg).unwrap();
        match cfg.servers.get("petstore") {
            Some(ServerConfig::OpenApi(oa)) => {
                assert_eq!(oa.spec, "petstore.yaml");
                assert!(oa.read_only);
            }
            other => panic!("expected OpenApi, got {other:?}"),
        }
        match cfg.servers.get("writable") {
            Some(ServerConfig::OpenApi(oa)) => {
                assert!(!oa.read_only);
                assert_eq!(
                    oa.headers.get("Authorization").map(String::as_str),
                    Some("Bearer ${TEST_TOKEN}")
                );
            }
            other => panic!("expected OpenApi, got {other:?}"),
        }

        cfg.merge_openapi_specs(&["petstore.yaml".to_string(), "gh=spec.json".to_string()], true);
        assert!(cfg.servers.contains_key("petstore_2"));
        assert!(cfg.servers.contains_key("gh"));
    }

    #[test]
    fn deserialize_rest_server_config_and_validate() {
        let json_cfg = r#"{
            "servers": {
                "hn": {
                    "type": "rest",
                    "base_url": "https://hn.algolia.com/api/v1",
                    "max_concurrency": 4,
                    "max_retries": 2,
                    "timeout_ms": 3000,
                    "endpoints": {
                        "search": "GET /search?query!&numericFilters&hitsPerPage:int",
                        "create": "POST /items"
                    }
                }
            }
        }"#;
        let cfg: UpstreamConfig = serde_json::from_str(json_cfg).unwrap();
        match cfg.servers.get("hn") {
            Some(ServerConfig::Rest(rest)) => {
                assert!(rest.read_only);
                assert_eq!(rest.max_concurrency, Some(4));
                assert_eq!(rest.max_retries, Some(2));
                assert_eq!(rest.timeout_ms, Some(3000));
                assert_eq!(rest.endpoints.len(), 2);
            }
            other => panic!("expected Rest, got {other:?}"),
        }

        let report = Upstreams::validate_config(&cfg);
        assert!(report.valid);
        assert_eq!(report.servers_checked, 1);
        assert_eq!(report.total_tools, 1);
        assert_eq!(report.filtered_write_ops, 1);
        assert!(report
            .camel_case_flags
            .iter()
            .any(|m| m.param == "numericFilters" && m.flag == "--numeric-filters"));
    }
}
