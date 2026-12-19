use crate::data::{ToolDef, ToolParam};
use anyhow::{anyhow, bail, Context, Result};
use flate2::read::GzDecoder;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, ACCEPT, ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_ENCODING,
    CONTENT_TYPE, LINK, LOCATION,
};
use reqwest::{Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

pub const DEFAULT_MAX_CONCURRENCY: usize = 8;
pub const DEFAULT_MAX_RETRIES: usize = 1;
const DEFAULT_MAX_PAGES: usize = 5;
const MAX_PAGINATION_PAGES: usize = 20;
const MAX_AUTO_RETRY_WAIT_SECS: u64 = 3;
const MAX_REF_DEPTH: usize = 16;
const MAX_REDIRECTS: usize = 3;
const MAX_ERROR_BODY_BYTES: usize = 4096;
const MAX_RETURN_FIELDS: usize = 12;
const MAX_FLAT_BODY_PROPS: usize = 6;
const DNS_CACHE_TTL: Duration = Duration::from_secs(60);
const DNS_CACHE_MAX_ENTRIES: usize = 256;
const HTTP_CACHE_MAX_ENTRIES: usize = 256;
const HTTP_CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;
const HTTP_DISK_CACHE_MAGIC: &[u8; 8] = b"NCHC0001";
const OPENAPI_CACHE_VERSION: u32 = 3;
const OPENAPI_CACHE_MAGIC: &[u8; 8] = b"NCOC0003";
const HTTP_METHODS: [&str; 7] = ["get", "head", "post", "put", "patch", "delete", "options"];
const PAGINATION_ARRAY_KEYS: [&str; 8] = [
    "items", "results", "data", "hits", "entries", "records", "values", "nodes",
];

fn default_read_only() -> bool {
    true
}

/// Configuration for an OpenAPI 3.0 / 3.1 upstream server.
#[derive(Debug, Clone, Deserialize)]
pub struct OpenApiConfig {
    /// Local file path or `http(s)://` URL to an OpenAPI JSON or YAML spec.
    pub spec: String,
    /// Optional base URL override (falls back to `spec.servers[0].url`).
    #[serde(default)]
    pub base_url: Option<String>,
    /// Static HTTP headers sent with every request; supports `${ENV_VAR}` host-side interpolation.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Defaults to `true`: exposes only `GET` and `HEAD` operations unless
    /// `read_only: false` or `allow_methods` is non-empty.
    #[serde(default = "default_read_only")]
    pub read_only: bool,
    /// Explicit HTTP method allowlist (case-insensitive, e.g. `["GET", "POST"]`).
    /// When non-empty, overrides `read_only`.
    #[serde(default)]
    pub allow_methods: Vec<String>,
    /// Optional case-insensitive tag filter (empty = all tags).
    #[serde(default)]
    pub include_tags: Vec<String>,
    /// Optional path prefix or `*` glob filter (empty = all paths).
    #[serde(default)]
    pub include_paths: Vec<String>,
    /// Allow connecting to private/loopback/link-local IPs (default `false`;
    /// also enabled when `NUCAGE_ALLOW_PRIVATE_NET=1`).
    #[serde(default)]
    pub allow_private_net: bool,
    /// Optional per-request HTTP timeout override in milliseconds.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Maximum concurrent in-flight HTTP requests to this server (default `8`).
    #[serde(default)]
    pub max_concurrency: Option<usize>,
    /// Maximum automatic retries on short rate limits for idempotent `GET`/`HEAD` (default `1`).
    #[serde(default)]
    pub max_retries: Option<usize>,
    /// Optional HTTP `GET`/`HEAD` response cache TTL in seconds (`None` or `Some(0)` disables caching).
    #[serde(default)]
    pub cache_ttl_secs: Option<u64>,
}

impl OpenApiConfig {
    /// Convenience constructor for CLI `--openapi` specs.
    pub fn from_spec(spec: impl Into<String>, read_only: bool) -> Self {
        Self {
            spec: spec.into(),
            base_url: None,
            headers: BTreeMap::new(),
            read_only,
            allow_methods: Vec::new(),
            include_tags: Vec::new(),
            include_paths: Vec::new(),
            allow_private_net: false,
            timeout_ms: None,
            max_concurrency: None,
            max_retries: None,
            cache_ttl_secs: None,
        }
    }
}

/// Lightweight shorthand configuration for REST APIs without a full OpenAPI document.
#[derive(Debug, Clone, Deserialize)]
pub struct RestConfig {
    /// Base URL for all endpoints (`http://` or `https://`).
    pub base_url: String,
    /// Static HTTP headers sent with every request; supports `${ENV_VAR}` host-side interpolation.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Defaults to `true`: exposes only `GET` and `HEAD` endpoints unless
    /// `read_only: false` or `allow_methods` is non-empty.
    #[serde(default = "default_read_only")]
    pub read_only: bool,
    /// Explicit HTTP method allowlist (case-insensitive, e.g. `["GET", "POST"]`).
    /// When non-empty, overrides `read_only`.
    #[serde(default)]
    pub allow_methods: Vec<String>,
    /// Allow connecting to private/loopback/link-local IPs (default `false`;
    /// also enabled when `NUCAGE_ALLOW_PRIVATE_NET=1`).
    #[serde(default)]
    pub allow_private_net: bool,
    /// Optional per-request HTTP timeout override in milliseconds.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Maximum concurrent in-flight HTTP requests to this server (default `8`).
    #[serde(default)]
    pub max_concurrency: Option<usize>,
    /// Maximum automatic retries on short rate limits for idempotent `GET`/`HEAD` (default `1`).
    #[serde(default)]
    pub max_retries: Option<usize>,
    /// Optional HTTP `GET`/`HEAD` response cache TTL in seconds (`None` or `Some(0)` disables caching).
    #[serde(default)]
    pub cache_ttl_secs: Option<u64>,
    /// Compact endpoint map: `"search": "GET /search?query&tags&numericFilters&hitsPerPage:int"`.
    pub endpoints: BTreeMap<String, String>,
}

/// Interpolate `${ENV_VAR}` placeholders in header values on the host side and collect
/// secret values that must be redacted from any error output.
pub fn interpolate_env_headers(
    headers: &BTreeMap<String, String>,
) -> (Vec<(String, String)>, Vec<String>) {
    let mut resolved = Vec::with_capacity(headers.len());
    let mut secrets: Vec<String> = Vec::new();

    for (key, template) in headers {
        let sensitive_key = is_sensitive_header_name(key);
        let (value, interpolated_vals) = interpolate_env_template(template);

        for val in interpolated_vals {
            if !val.is_empty() && (sensitive_key || val.len() >= 4) {
                secrets.push(val);
            }
        }

        if sensitive_key {
            let trimmed = value.trim();
            if trimmed.len() >= 4 {
                secrets.push(trimmed.to_string());
                // Also capture bare credential after scheme prefix like "Bearer <tok>".
                if let Some((_, rest)) = trimmed.split_once(char::is_whitespace) {
                    let token = rest.trim();
                    if token.len() >= 4 {
                        secrets.push(token.to_string());
                    }
                }
            }
        }

        resolved.push((key.clone(), value));
    }

    // Sort longest-first and deduplicate so longer secrets redact before substrings.
    secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    secrets.dedup();
    (resolved, secrets)
}

/// Redact every non-empty secret in `secrets` from `text` by replacing it with `[REDACTED]`.
pub fn redact_secrets(text: &str, secrets: &[String]) -> String {
    if text.is_empty() || secrets.is_empty() {
        return text.to_string();
    }
    // Apply longest secrets first even if caller did not pre-sort.
    let mut order: Vec<&str> = secrets
        .iter()
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .collect();
    if order.is_empty() {
        return text.to_string();
    }
    order.sort_by(|a, b| b.len().cmp(&a.len()));
    order.dedup();

    let mut out = text.to_string();
    for secret in order {
        if out.contains(secret) {
            out = out.replace(secret, "[REDACTED]");
        }
    }
    out
}

fn is_sensitive_header_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "authorization"
            | "proxy-authorization"
            | "x-api-key"
            | "api-key"
            | "x-auth-token"
            | "x-access-token"
            | "x-secret"
            | "cookie"
            | "set-cookie"
    ) || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
        || lower.contains("api-key")
        || lower.contains("apikey")
}

fn interpolate_env_template(template: &str) -> (String, Vec<String>) {
    let bytes = template.as_bytes();
    let mut out = String::with_capacity(template.len());
    let mut captured = Vec::new();
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            if let Some(rel_end) = template[i + 2..].find('}') {
                let var_name = &template[i + 2..i + 2 + rel_end];
                if is_valid_env_var(var_name) {
                    let val = std::env::var(var_name).unwrap_or_default();
                    if !val.is_empty() {
                        captured.push(val.clone());
                    }
                    out.push_str(&val);
                    i = i + 2 + rel_end + 1;
                    continue;
                }
            }
        }
        let ch = template[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    (out, captured)
}

fn is_valid_env_var(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Raw HTTP response returned by `CompiledOpenApi::call_raw`, avoiding intermediate
/// `serde_json::Value` DOM construction on the Nushell streaming hot path.
#[derive(Debug, Clone)]
pub enum OpenApiResponse {
    Empty,
    JsonBytes(Vec<u8>),
    Text(String),
}

impl OpenApiResponse {
    fn payload_len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::JsonBytes(b) => b.len(),
            Self::Text(s) => s.len(),
        }
    }
}

/// Audit metadata captured from an upstream HTTP call so callers can record
/// telemetry synchronously on the originating Nushell/Rayon thread.
#[derive(Debug, Clone)]
pub(crate) struct UpstreamAuditMeta {
    pub host: Option<String>,
    pub response_bytes: usize,
}

type DnsCache = RwLock<HashMap<(String, u16), (Instant, Vec<SocketAddr>)>>;

/// Compiled OpenAPI 3.0 / 3.1 (or lightweight REST) service ready for fast, concurrent HTTP execution.
pub struct CompiledOpenApi {
    server_name: String,
    base_url: String,
    client: OnceLock<reqwest::Client>,
    same_origin_headers: HeaderMap,
    cross_origin_headers: HeaderMap,
    dns_cache: DnsCache,
    secrets: Vec<String>,
    allow_private_net: bool,
    call_timeout: Duration,
    max_bytes: usize,
    semaphore: Arc<Semaphore>,
    max_retries: usize,
    cache_ttl: Option<Duration>,
    response_cache: Arc<HttpResponseCache>,
    tools: Vec<ToolDef>,
    ops: HashMap<String, CompiledOp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum PathPart {
    Literal(String),
    Param { raw_name: String, arg_name: String },
}

#[derive(Debug, Clone)]
struct CompiledHeaderParam {
    raw_name: String,
    arg_name: String,
    required: bool,
    header_name: Option<HeaderName>,
}

#[derive(Debug, Clone)]
struct CompiledOp {
    method: Method,
    path_parts: Vec<PathPart>,
    path_template_len: usize,
    query_params: Vec<BoundParam>,
    header_params: Vec<CompiledHeaderParam>,
    body: Option<CompiledBody>,
    has_paginate_flag: bool,
    has_max_pages_flag: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompiledRoute {
    op: String,
    method: String,
    path_parts: Vec<PathPart>,
    path_template_len: usize,
    query_params: Vec<BoundParam>,
    header_params: Vec<BoundParam>,
    body: Option<CompiledBody>,
    has_paginate_flag: bool,
    has_max_pages_flag: bool,
}

/// Disk-cached compiled OpenAPI spec. Intentionally NEVER stores headers or
/// interpolated secrets — static headers are always re-interpolated from host
/// environment variables on every load.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompiledSpecCache {
    version: u32,
    base_url: String,
    tools: Vec<ToolDef>,
    routes: Vec<CompiledRoute>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BoundParam {
    /// Original OpenAPI parameter name (used in `{name}`, query key, or header name).
    raw_name: String,
    /// Key inside `args: Map<String, Value>` (matches `ToolParam::argument_name()`).
    arg_name: String,
    required: bool,
    explode: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompiledBody {
    required: bool,
    body_arg_name: String,
    /// Optional flattened top-level object properties (`<= 6` props with no flag collisions).
    flat_fields: Vec<FlatBodyField>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FlatBodyField {
    raw_name: String,
    arg_name: String,
    required: bool,
}

/// Returns `true` if `spec` is an `http://` or `https://` remote URL.
pub fn is_remote_spec(spec: &str) -> bool {
    let trimmed = spec.trim();
    trimmed.starts_with("http://") || trimmed.starts_with("https://")
}

fn effective_timeout(default: Duration, override_ms: Option<u64>) -> Duration {
    override_ms
        .filter(|&ms| ms > 0)
        .map(Duration::from_millis)
        .unwrap_or(default)
}

fn effective_max_concurrency(override_val: Option<usize>) -> usize {
    override_val.unwrap_or(DEFAULT_MAX_CONCURRENCY).max(1)
}

fn effective_max_retries(override_val: Option<usize>) -> usize {
    override_val.unwrap_or(DEFAULT_MAX_RETRIES)
}

fn effective_cache_ttl(override_secs: Option<u64>) -> Option<Duration> {
    override_secs.filter(|&s| s > 0).map(Duration::from_secs)
}

impl CompiledOpenApi {
    /// Synchronously compile a local OpenAPI file spec without requiring a Tokio runtime.
    pub fn compile_local(
        server_name: &str,
        config: &OpenApiConfig,
        call_timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self> {
        let call_timeout = effective_timeout(call_timeout, config.timeout_ms);
        let max_concurrency = effective_max_concurrency(config.max_concurrency);
        let max_retries = effective_max_retries(config.max_retries);
        let cache_ttl = effective_cache_ttl(config.cache_ttl_secs);

        let server_cmd = sanitize_server_name(server_name);
        let (resolved_headers, secrets) = interpolate_env_headers(&config.headers);
        let static_headers = compile_static_headers(&resolved_headers)
            .map_err(|e| anyhow!("{}", redact_secrets(&e.to_string(), &secrets)))?;
        let (same_origin_headers, cross_origin_headers) = build_static_header_maps(&static_headers);

        let cache_enabled = !openapi_cache_disabled();
        let trimmed_spec = config.spec.trim();
        if trimmed_spec.is_empty() {
            bail!("OpenAPI spec path or URL is empty");
        }
        if is_remote_spec(trimmed_spec) {
            bail!("internal error: compile_local called on remote OpenAPI URL");
        }

        let path = Path::new(trimmed_spec);
        let meta = fs::metadata(path)
            .with_context(|| format!("opening OpenAPI spec file `{}`", path.display()))?;
        if meta.len() > max_bytes as u64 {
            bail!(
                "OpenAPI spec `{}` ({} bytes) exceeds max size ({max_bytes} bytes)",
                path.display(),
                meta.len()
            );
        }

        let mut local_cache_key: Option<String> = None;
        if cache_enabled {
            let key = compute_local_cache_key(path, &meta, &server_cmd, config);
            if let Some(cached) = try_read_spec_cache(&key) {
                if let Ok(ops) = materialize_routes(cached.routes) {
                    if validate_base_url_scheme(&cached.base_url).is_ok() {
                        return Ok(Self {
                            server_name: server_name.to_string(),
                            base_url: cached.base_url,
                            client: OnceLock::new(),
                            same_origin_headers,
                            cross_origin_headers,
                            dns_cache: RwLock::new(HashMap::new()),
                            secrets,
                            allow_private_net: config.allow_private_net,
                            call_timeout,
                            max_bytes,
                            semaphore: Arc::new(Semaphore::new(max_concurrency)),
                            max_retries,
                            cache_ttl,
                            response_cache: Arc::new(HttpResponseCache::new()),
                            tools: cached.tools,
                            ops,
                        });
                    }
                }
            }
            local_cache_key = Some(key);
        }

        let raw_bytes = read_local_spec_bytes(path, Some(&meta), max_bytes)?;
        let root = parse_spec_document(&raw_bytes)
            .with_context(|| format!("parsing OpenAPI spec `{}`", config.spec))?;
        validate_openapi_root(&root)?;

        let base_url = resolve_base_url(&root, config.base_url.as_deref(), None)?;
        validate_base_url_scheme(&base_url)?;

        let (tools, routes) = compile_operations(&server_cmd, &root, config)?;

        if let Some(cache_key) = local_cache_key {
            write_spec_cache(&cache_key, &base_url, &tools, &routes);
        }

        let ops = materialize_routes(routes)?;
        Ok(Self {
            server_name: server_name.to_string(),
            base_url,
            client: OnceLock::new(),
            same_origin_headers,
            cross_origin_headers,
            dns_cache: RwLock::new(HashMap::new()),
            secrets,
            allow_private_net: config.allow_private_net,
            call_timeout,
            max_bytes,
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            max_retries,
            cache_ttl,
            response_cache: Arc::new(HttpResponseCache::new()),
            tools,
            ops,
        })
    }

    /// Synchronously compile a lightweight `"type": "rest"` shorthand configuration into
    /// a `CompiledOpenApi` service, inheriting full SSRF, dot-segment, redaction, rate-limit,
    /// concurrency cap, and zero-DOM streaming support.
    pub fn compile_rest(
        server_name: &str,
        config: &RestConfig,
        call_timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self> {
        let call_timeout = effective_timeout(call_timeout, config.timeout_ms);
        let max_concurrency = effective_max_concurrency(config.max_concurrency);
        let max_retries = effective_max_retries(config.max_retries);
        let cache_ttl = effective_cache_ttl(config.cache_ttl_secs);

        let base_url = config.base_url.trim().trim_end_matches('/').to_string();
        if base_url.is_empty() {
            bail!("REST upstream `{server_name}` base_url is empty");
        }
        validate_base_url_scheme(&base_url)?;

        let server_cmd = sanitize_server_name(server_name);
        let (resolved_headers, secrets) = interpolate_env_headers(&config.headers);
        let static_headers = compile_static_headers(&resolved_headers)
            .map_err(|e| anyhow!("{}", redact_secrets(&e.to_string(), &secrets)))?;
        let (same_origin_headers, cross_origin_headers) = build_static_header_maps(&static_headers);

        let (tools, routes) = compile_rest_endpoints(&server_cmd, config)?;
        let ops = materialize_routes(routes)?;

        Ok(Self {
            server_name: server_name.to_string(),
            base_url,
            client: OnceLock::new(),
            same_origin_headers,
            cross_origin_headers,
            dns_cache: RwLock::new(HashMap::new()),
            secrets,
            allow_private_net: config.allow_private_net,
            call_timeout,
            max_bytes,
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            max_retries,
            cache_ttl,
            response_cache: Arc::new(HttpResponseCache::new()),
            tools,
            ops,
        })
    }

    /// Fetch (or read locally), parse (JSON or YAML), resolve `$ref`s, and compile an
    /// OpenAPI 3.0 / 3.1 specification into typed Nushell `ToolDef`s and executable HTTP routes.
    pub async fn compile(
        server_name: &str,
        config: &OpenApiConfig,
        call_timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self> {
        let trimmed_spec = config.spec.trim();
        if trimmed_spec.is_empty() {
            bail!("OpenAPI spec path or URL is empty");
        }
        if !is_remote_spec(trimmed_spec) {
            return Self::compile_local(server_name, config, call_timeout, max_bytes);
        }

        let call_timeout = effective_timeout(call_timeout, config.timeout_ms);
        let max_concurrency = effective_max_concurrency(config.max_concurrency);
        let max_retries = effective_max_retries(config.max_retries);
        let cache_ttl = effective_cache_ttl(config.cache_ttl_secs);

        let server_cmd = sanitize_server_name(server_name);
        let (resolved_headers, secrets) = interpolate_env_headers(&config.headers);
        let static_headers = compile_static_headers(&resolved_headers)
            .map_err(|e| anyhow!("{}", redact_secrets(&e.to_string(), &secrets)))?;
        let (same_origin_headers, cross_origin_headers) = build_static_header_maps(&static_headers);

        let allow_private = effective_allow_private_net(config.allow_private_net);
        let cache_enabled = !openapi_cache_disabled();

        let client = build_http_client(call_timeout)?;
        let (raw_bytes, spec_url) = load_spec_bytes(
            Some(&client),
            trimmed_spec,
            &static_headers,
            &secrets,
            allow_private,
            call_timeout,
            max_bytes,
        )
        .await?;

        let remote_cache_key = if cache_enabled {
            let key = compute_remote_cache_key(
                spec_url.as_ref().map(Url::as_str).unwrap_or(trimmed_spec),
                &raw_bytes,
                &server_cmd,
                config,
            );
            if let Some(cached) = try_read_spec_cache(&key) {
                if let Ok(ops) = materialize_routes(cached.routes) {
                    if validate_base_url_scheme(&cached.base_url).is_ok() {
                        let client_cell = OnceLock::new();
                        let _ = client_cell.set(client);
                        return Ok(Self {
                            server_name: server_name.to_string(),
                            base_url: cached.base_url,
                            client: client_cell,
                            same_origin_headers,
                            cross_origin_headers,
                            dns_cache: RwLock::new(HashMap::new()),
                            secrets,
                            allow_private_net: config.allow_private_net,
                            call_timeout,
                            max_bytes,
                            semaphore: Arc::new(Semaphore::new(max_concurrency)),
                            max_retries,
                            cache_ttl,
                            response_cache: Arc::new(HttpResponseCache::new()),
                            tools: cached.tools,
                            ops,
                        });
                    }
                }
            }
            Some(key)
        } else {
            None
        };

        let root = parse_spec_document(&raw_bytes)
            .with_context(|| format!("parsing OpenAPI spec `{}`", config.spec))?;

        validate_openapi_root(&root)?;

        let base_url = resolve_base_url(&root, config.base_url.as_deref(), spec_url.as_ref())?;
        validate_base_url_scheme(&base_url)?;

        let (tools, routes) = compile_operations(&server_cmd, &root, config)?;

        if let Some(cache_key) = remote_cache_key {
            write_spec_cache(&cache_key, &base_url, &tools, &routes);
        }

        let ops = materialize_routes(routes)?;
        let client_cell = OnceLock::new();
        let _ = client_cell.set(client);

        Ok(Self {
            server_name: server_name.to_string(),
            base_url,
            client: client_cell,
            same_origin_headers,
            cross_origin_headers,
            dns_cache: RwLock::new(HashMap::new()),
            secrets,
            allow_private_net: config.allow_private_net,
            call_timeout,
            max_bytes,
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            max_retries,
            cache_ttl,
            response_cache: Arc::new(HttpResponseCache::new()),
            tools,
            ops,
        })
    }

    fn http_client(&self) -> Result<&reqwest::Client, String> {
        if let Some(c) = self.client.get() {
            return Ok(c);
        }
        let built = build_http_client(self.call_timeout).map_err(|e| format!("{e:#}"))?;
        let _ = self.client.set(built);
        Ok(self.client.get().expect("client initialized"))
    }

    /// Per-call timeout configured for this upstream service.
    pub fn call_timeout(&self) -> Duration {
        self.call_timeout
    }

    /// Compiled Nushell tool definitions for this OpenAPI service.
    pub fn tools(&self) -> &[ToolDef] {
        &self.tools
    }

    /// Execute a compiled OpenAPI operation and return raw response bytes (or
    /// `Empty`/`Text`) without building an intermediate `serde_json::Value` DOM.
    pub async fn call_raw(
        &self,
        op: &str,
        args: Map<String, Value>,
    ) -> Result<OpenApiResponse, String> {
        let (res, _audit, _cache_hits) = self.call_raw_audited(op, args).await;
        res
    }

    /// Internal variant that also returns audit metadata (host + response bytes + cache hits)
    /// so `Upstreams` can record telemetry synchronously on the calling thread.
    pub(crate) async fn call_raw_audited(
        &self,
        op: &str,
        args: Map<String, Value>,
    ) -> (Result<OpenApiResponse, String>, Option<UpstreamAuditMeta>, usize) {
        let Some(compiled) = self.ops.get(op) else {
            return (
                Err(format!(
                    "unknown OpenAPI operation `{op}` on server `{}`",
                    self.server_name
                )),
                None,
                0,
            );
        };

        let allow_private = effective_allow_private_net(self.allow_private_net);
        let url = match self
            .build_request_url(compiled, &args)
            .map_err(|e| redact_secrets(&e, &self.secrets))
        {
            Ok(u) => u,
            Err(e) => return (Err(e), None, 0),
        };
        let extra_headers = match self
            .build_operation_headers(compiled, &args)
            .map_err(|e| redact_secrets(&e, &self.secrets))
        {
            Ok(h) => h,
            Err(e) => return (Err(e), None, 0),
        };
        let body_bytes = match self
            .build_request_body(compiled, &args)
            .map_err(|e| redact_secrets(&e, &self.secrets))
        {
            Ok(b) => b,
            Err(e) => return (Err(e), None, 0),
        };

        let paginate = compiled.method == Method::GET
            && compiled.has_paginate_flag
            && args
                .get("paginate")
                .and_then(Value::as_bool)
                .unwrap_or(false);
        let max_pages = if compiled.has_max_pages_flag {
            args.get("max-pages")
                .or_else(|| args.get("max_pages"))
                .and_then(Value::as_u64)
                .map(|v| (v as usize).clamp(1, MAX_PAGINATION_PAGES))
                .unwrap_or(DEFAULT_MAX_PAGES)
        } else {
            DEFAULT_MAX_PAGES
        };

        let deadline = Instant::now() + self.call_timeout;
        let exec_res = if paginate {
            tokio::time::timeout(
                self.call_timeout,
                self.execute_http_paginated(url, extra_headers, allow_private, deadline, max_pages),
            )
            .await
        } else {
            tokio::time::timeout(
                self.call_timeout,
                self.execute_http_raw(
                    compiled.method.clone(),
                    url,
                    extra_headers,
                    body_bytes,
                    allow_private,
                    deadline,
                ),
            )
            .await
        };

        match exec_res {
            Ok((Ok(resp), audit, cache_hits)) => (Ok(resp), audit, cache_hits),
            Ok((Err(err), audit, cache_hits)) => {
                (Err(redact_secrets(&err, &self.secrets)), audit, cache_hits)
            }
            Err(_) => (
                Err(format!(
                    "OpenAPI `{}` operation `{op}` timed out after {}",
                    self.server_name,
                    format_duration(self.call_timeout)
                )),
                None,
                0,
            ),
        }
    }

    /// Execute a compiled OpenAPI operation with owned JSON arguments.
    pub async fn call_owned(&self, op: &str, args: Map<String, Value>) -> Result<Value, String> {
        let (res, _audit, _cache_hits) = self.call_owned_audited(op, args).await;
        res
    }

    pub(crate) async fn call_owned_audited(
        &self,
        op: &str,
        args: Map<String, Value>,
    ) -> (Result<Value, String>, Option<UpstreamAuditMeta>, usize) {
        let (raw_res, audit, cache_hits) = self.call_raw_audited(op, args).await;
        let val_res = match raw_res {
            Ok(OpenApiResponse::Empty) => Ok(Value::Null),
            Ok(OpenApiResponse::Text(text)) => Ok(Value::String(text)),
            Ok(OpenApiResponse::JsonBytes(raw)) => match serde_json::from_slice::<Value>(&raw) {
                Ok(val) => Ok(val),
                Err(_) => Ok(Value::String(String::from_utf8_lossy(&raw).into_owned())),
            },
            Err(e) => Err(e),
        };
        (val_res, audit, cache_hits)
    }

    fn build_request_url(
        &self,
        compiled: &CompiledOp,
        args: &Map<String, Value>,
    ) -> Result<Url, String> {
        let mut full = String::with_capacity(self.base_url.len() + compiled.path_template_len + 32);
        full.push_str(&self.base_url);
        for part in &compiled.path_parts {
            match part {
                PathPart::Literal(lit) => full.push_str(lit),
                PathPart::Param { raw_name, arg_name } => {
                    let val = args
                        .get(arg_name)
                        .or_else(|| args.get(raw_name))
                        .ok_or_else(|| {
                            format!("missing required path parameter `{raw_name}`")
                        })?;
                    let raw_str = json_scalar_to_cow(val);
                    if raw_str == "." || raw_str == ".." {
                        return Err(format!(
                            "invalid path parameter `{raw_name}`: dot-segment traversal (`{raw_str}`) is not allowed"
                        ));
                    }
                    push_encoded_path_segment(&mut full, &raw_str);
                }
            }
        }

        let mut url =
            Url::parse(&full).map_err(|e| format!("invalid request URL `{full}`: {e}"))?;

        if !compiled.query_params.is_empty() {
            let mut pairs: Vec<(&str, Cow<'_, str>)> = Vec::new();
            for q in &compiled.query_params {
                let Some(val) = lookup_arg(args, q) else {
                    if q.required {
                        return Err(format!(
                            "missing required query parameter `{}`",
                            q.raw_name
                        ));
                    }
                    continue;
                };
                match val {
                    Value::Null => {}
                    Value::Array(items) => {
                        if q.explode {
                            for item in items {
                                if !item.is_null() {
                                    pairs.push((&q.raw_name, json_scalar_to_cow(item)));
                                }
                            }
                        } else {
                            let joined: Vec<Cow<'_, str>> = items
                                .iter()
                                .filter(|v| !v.is_null())
                                .map(json_scalar_to_cow)
                                .collect();
                            let mut buf = String::new();
                            for (idx, part) in joined.iter().enumerate() {
                                if idx > 0 {
                                    buf.push(',');
                                }
                                buf.push_str(part);
                            }
                            pairs.push((&q.raw_name, Cow::Owned(buf)));
                        }
                    }
                    other => {
                        pairs.push((&q.raw_name, json_scalar_to_cow(other)));
                    }
                }
            }
            if !pairs.is_empty() {
                let mut qp = url.query_pairs_mut();
                for (k, v) in pairs {
                    qp.append_pair(k, &v);
                }
            }
        }

        Ok(url)
    }

    fn build_operation_headers(
        &self,
        compiled: &CompiledOp,
        args: &Map<String, Value>,
    ) -> Result<Vec<(HeaderName, HeaderValue)>, String> {
        if compiled.header_params.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(compiled.header_params.len());
        for h in &compiled.header_params {
            let Some(val) = args.get(&h.arg_name).or_else(|| args.get(&h.raw_name)) else {
                if h.required {
                    return Err(format!(
                        "missing required header parameter `{}`",
                        h.raw_name
                    ));
                }
                continue;
            };
            if val.is_null() {
                continue;
            }
            let text = json_scalar_to_cow(val);
            if text.contains('\r') || text.contains('\n') {
                return Err(format!("invalid newline in header `{}`", h.raw_name));
            }
            let name = match &h.header_name {
                Some(pre) => pre.clone(),
                None => HeaderName::from_bytes(h.raw_name.as_bytes())
                    .map_err(|e| format!("invalid header name `{}`: {e}", h.raw_name))?,
            };
            let value = HeaderValue::from_str(&text)
                .map_err(|e| format!("invalid header value for `{}`: {e}", h.raw_name))?;
            out.push((name, value));
        }
        Ok(out)
    }

    fn build_request_body(
        &self,
        compiled: &CompiledOp,
        args: &Map<String, Value>,
    ) -> Result<Option<Vec<u8>>, String> {
        let Some(body_spec) = &compiled.body else {
            return Ok(None);
        };

        let explicit_body = args.get(&body_spec.body_arg_name);
        let mut flat_values: Map<String, Value> = Map::new();
        for f in &body_spec.flat_fields {
            if let Some(v) = args.get(&f.arg_name).or_else(|| args.get(&f.raw_name)) {
                flat_values.insert(f.raw_name.clone(), v.clone());
            }
        }

        let payload: Option<Value> = match (explicit_body, flat_values.is_empty()) {
            (Some(Value::Object(map)), false) => {
                let mut merged = map.clone();
                for (k, v) in flat_values {
                    merged.insert(k, v);
                }
                Some(Value::Object(merged))
            }
            (Some(val), true) => Some(val.clone()),
            (Some(val), false) => {
                // Explicit non-object body wins if provided alongside flat flags.
                let _ = flat_values;
                Some(val.clone())
            }
            (None, false) => {
                for f in &body_spec.flat_fields {
                    if f.required && !flat_values.contains_key(&f.raw_name) {
                        return Err(format!(
                            "missing required body field `{}` (pass --{} or --{})",
                            f.raw_name, f.arg_name, body_spec.body_arg_name
                        ));
                    }
                }
                Some(Value::Object(flat_values))
            }
            (None, true) => {
                if body_spec.required {
                    return Err(format!(
                        "missing required request body (pass --{})",
                        body_spec.body_arg_name
                    ));
                }
                None
            }
        };

        match payload {
            Some(val) => serde_json::to_vec(&val)
                .map(Some)
                .map_err(|e| format!("serializing request body: {e}")),
            None => Ok(None),
        }
    }

    async fn execute_http_raw(
        &self,
        orig_method: Method,
        orig_url: Url,
        extra_headers: Vec<(HeaderName, HeaderValue)>,
        orig_body: Option<Vec<u8>>,
        allow_private: bool,
        deadline: Instant,
    ) -> (Result<OpenApiResponse, String>, Option<UpstreamAuditMeta>, usize) {
        let (res, audit, from_cache) = self
            .execute_http_page(
                orig_method,
                orig_url,
                &extra_headers,
                orig_body,
                allow_private,
                deadline,
                self.max_bytes,
            )
            .await;
        (res.map(|c| c.response), audit, usize::from(from_cache))
    }

    async fn execute_http_paginated(
        &self,
        orig_url: Url,
        extra_headers: Vec<(HeaderName, HeaderValue)>,
        allow_private: bool,
        deadline: Instant,
        max_pages: usize,
    ) -> (Result<OpenApiResponse, String>, Option<UpstreamAuditMeta>, usize) {
        let max_pages = max_pages.clamp(1, MAX_PAGINATION_PAGES);
        let initial_origin = url_origin_key(&orig_url);
        let mut seen_urls: HashSet<String> = HashSet::new();
        seen_urls.insert(orig_url.as_str().to_string());
        let mut seen_cursors: HashSet<String> = HashSet::new();
        seed_initial_cursor(&orig_url, &mut seen_cursors);

        let mut total_live_bytes = 0usize;
        let mut live_host: Option<String> = None;
        let mut live_calls = 0usize;
        let mut cache_hits = 0usize;

        let (page1_res, page1_audit, page1_cached) = self
            .execute_http_page(
                Method::GET,
                orig_url.clone(),
                &extra_headers,
                None,
                allow_private,
                deadline,
                self.max_bytes,
            )
            .await;
        if page1_cached {
            cache_hits += 1;
        }
        if let Some(meta) = page1_audit {
            live_calls += 1;
            total_live_bytes = total_live_bytes.saturating_add(meta.response_bytes);
            if live_host.is_none() {
                live_host = meta.host;
            }
        }
        let make_audit = |calls: usize, host: Option<String>, bytes: usize| {
            if calls > 0 {
                Some(UpstreamAuditMeta {
                    host,
                    response_bytes: bytes,
                })
            } else {
                None
            }
        };

        let page1 = match page1_res {
            Ok(p) => p,
            Err(e) => {
                return (
                    Err(e),
                    make_audit(live_calls, live_host, total_live_bytes),
                    cache_hits,
                )
            }
        };

        let mut accumulated_bytes = page1.response.payload_len();
        let (mut mode, mut current_json, early_done) = match init_pagination_page1(page1.response) {
            PaginationInit::Passthrough(resp) => {
                return (
                    Ok(resp),
                    make_audit(live_calls, live_host, total_live_bytes),
                    cache_hits,
                );
            }
            PaginationInit::Active {
                mode,
                current_json,
                early_done,
            } => (mode, current_json, early_done),
        };

        let mut pages_fetched = 1usize;
        let mut current_url = orig_url;
        let mut current_link = page1.link_header;

        if !early_done {
            while pages_fetched < max_pages {
                let next_url = match extract_next_page_url(
                    &current_url,
                    current_link.as_deref(),
                    &current_json,
                    &mut seen_cursors,
                ) {
                    Ok(Some(u)) => u,
                    Ok(None) => break,
                    Err(e) => {
                        return (
                            Err(e),
                            make_audit(live_calls, live_host, total_live_bytes),
                            cache_hits,
                        )
                    }
                };

                if !seen_urls.insert(next_url.as_str().to_string()) {
                    break;
                }

                if let Err(e) =
                    validate_pagination_next_url(&next_url, &initial_origin, None, allow_private)
                        .await
                {
                    return (
                        Err(e),
                        make_audit(live_calls, live_host, total_live_bytes),
                        cache_hits,
                    );
                }

                let remaining_bytes = self.max_bytes.saturating_sub(accumulated_bytes);
                if remaining_bytes == 0 {
                    return (
                        Err(format!(
                            "HTTP paginated response exceeded max size ({} bytes)",
                            self.max_bytes
                        )),
                        make_audit(live_calls, live_host, total_live_bytes),
                        cache_hits,
                    );
                }

                let (next_res, next_audit, next_cached) = self
                    .execute_http_page(
                        Method::GET,
                        next_url.clone(),
                        &extra_headers,
                        None,
                        allow_private,
                        deadline,
                        remaining_bytes,
                    )
                    .await;
                if next_cached {
                    cache_hits += 1;
                }
                if let Some(meta) = next_audit {
                    live_calls += 1;
                    total_live_bytes = total_live_bytes.saturating_add(meta.response_bytes);
                    if live_host.is_none() {
                        live_host = meta.host;
                    }
                }

                let next_page = match next_res {
                    Ok(p) => p,
                    Err(e) => {
                        return (
                            Err(e),
                            make_audit(live_calls, live_host, total_live_bytes),
                            cache_hits,
                        )
                    }
                };

                accumulated_bytes = accumulated_bytes.saturating_add(next_page.response.payload_len());
                if accumulated_bytes > self.max_bytes {
                    return (
                        Err(format!(
                            "HTTP paginated response exceeded max size ({} bytes)",
                            self.max_bytes
                        )),
                        make_audit(live_calls, live_host, total_live_bytes),
                        cache_hits,
                    );
                }

                let Some((keep_going, next_json)) =
                    merge_pagination_page(&mut mode, next_page.response, &mut pages_fetched)
                else {
                    break;
                };
                current_url = next_url;
                current_link = next_page.link_header;
                current_json = next_json;
                if !keep_going {
                    break;
                }
            }
        }

        let finalized = finalize_pagination(mode, pages_fetched, self.max_bytes);
        (
            finalized,
            make_audit(live_calls, live_host, total_live_bytes),
            cache_hits,
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_http_page(
        &self,
        orig_method: Method,
        orig_url: Url,
        extra_headers: &[(HeaderName, HeaderValue)],
        orig_body: Option<Vec<u8>>,
        allow_private: bool,
        deadline: Instant,
        page_max_bytes: usize,
    ) -> (Result<CachedHttpResponse, String>, Option<UpstreamAuditMeta>, bool) {
        let client = match self.http_client() {
            Ok(c) => c,
            Err(e) => return (Err(e), None, false),
        };
        let idempotent = matches!(orig_method, Method::GET | Method::HEAD);
        let (auth_hash, has_sensitive_headers) = if idempotent && self.cache_ttl.is_some() {
            compute_headers_cache_fingerprint(&self.same_origin_headers, extra_headers)
        } else {
            (0, false)
        };

        if idempotent {
            if let Some(ttl) = self.cache_ttl {
                if let Err(e) = validate_url_ssrf_cached(
                    &orig_url,
                    allow_private,
                    false,
                    Some(&self.dns_cache),
                )
                .await
                {
                    return (Err(e), None, false);
                }
                let cache_key =
                    HttpCacheKey::new(orig_method.as_str(), orig_url.as_str(), auth_hash);
                let allow_disk_read = orig_method == Method::GET && !has_sensitive_headers;
                if let Some(cached) = self.response_cache.get(&cache_key, ttl, allow_disk_read) {
                    if cached.response.payload_len() > page_max_bytes {
                        return (
                            Err(format!(
                                "HTTP response exceeded max size ({page_max_bytes} bytes)"
                            )),
                            None,
                            false,
                        );
                    }
                    return (Ok(cached), None, true);
                }
            }
        }

        let mut retries_used = 0usize;

        'retry: loop {
            let mut method = orig_method.clone();
            let mut url = orig_url.clone();
            let mut body = orig_body.clone();
            let initial_origin = url_origin_key(&url);
            let mut hops = 0usize;

            let permit = match self.semaphore.acquire().await {
                Ok(p) => p,
                Err(_) => {
                    return (
                        Err("HTTP concurrency semaphore closed".to_string()),
                        None,
                        false,
                    );
                }
            };

            loop {
                if let Err(e) =
                    validate_url_ssrf_cached(&url, allow_private, hops > 0, Some(&self.dns_cache))
                        .await
                {
                    return (Err(e), None, false);
                }

                let same_origin = url_origin_key(&url) == initial_origin;
                let mut headers = if same_origin {
                    self.same_origin_headers.clone()
                } else {
                    self.cross_origin_headers.clone()
                };
                if same_origin && !extra_headers.is_empty() {
                    for (name, val) in extra_headers {
                        headers.insert(name.clone(), val.clone());
                    }
                }
                if body.is_some() && !headers.contains_key(CONTENT_TYPE) {
                    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                }

                let mut req = client.request(method.clone(), url.clone()).headers(headers);
                if let Some(ref payload) = body {
                    req = req.body(payload.clone());
                }

                let req_host = url.host_str().map(|h| h.to_ascii_lowercase());
                let mut resp = match req.send().await {
                    Ok(r) => r,
                    Err(e) => {
                        return (
                            Err(format!(
                                "HTTP {} {} failed: {e}",
                                method,
                                strip_url_query(&url)
                            )),
                            None,
                            false,
                        );
                    }
                };

                let status = resp.status();

                if status.is_redirection() {
                    let Some(loc) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok())
                    else {
                        return (
                            Err(format!(
                                "HTTP {}: redirect without Location header",
                                status.as_u16()
                            )),
                            Some(UpstreamAuditMeta {
                                host: req_host,
                                response_bytes: 0,
                            }),
                            false,
                        );
                    };
                    if hops >= MAX_REDIRECTS {
                        return (
                            Err(format!(
                                "HTTP {}: exceeded max redirects ({MAX_REDIRECTS})",
                                status.as_u16()
                            )),
                            Some(UpstreamAuditMeta {
                                host: req_host,
                                response_bytes: 0,
                            }),
                            false,
                        );
                    }
                    let next_url = match url.join(loc) {
                        Ok(u) => u,
                        Err(e) => {
                            return (
                                Err(format!("invalid redirect Location `{loc}`: {e}")),
                                Some(UpstreamAuditMeta {
                                    host: req_host,
                                    response_bytes: 0,
                                }),
                                false,
                            );
                        }
                    };
                    // Validate redirect target immediately (always bypasses DNS cache; blocks SSRF 302 -> private/metadata IP).
                    if let Err(e) = validate_url_ssrf_cached(&next_url, allow_private, true, None).await {
                        return (Err(e), None, false);
                    }

                    if status == StatusCode::SEE_OTHER
                        || ((status == StatusCode::MOVED_PERMANENTLY || status == StatusCode::FOUND)
                            && method == Method::POST)
                    {
                        method = Method::GET;
                        body = None;
                    }
                    url = next_url;
                    hops += 1;
                    continue;
                }

                if !status.is_success() {
                    let rl_headers = parse_rate_limit_headers(resp.headers());
                    let snippet = read_error_snippet(&mut resp, MAX_ERROR_BODY_BYTES).await;
                    let resp_bytes = snippet.len();

                    if is_rate_limited_response(status, &rl_headers, &snippet) {
                        let wait_secs = rl_headers.reset_in_secs.unwrap_or(1);
                        let wait_dur = retry_sleep_duration(wait_secs);
                        if idempotent
                            && retries_used < self.max_retries
                            && wait_secs <= MAX_AUTO_RETRY_WAIT_SECS
                            && Instant::now() + wait_dur + Duration::from_millis(100) < deadline
                        {
                            drop(permit);
                            tokio::time::sleep(wait_dur).await;
                            retries_used += 1;
                            continue 'retry;
                        }
                        return (
                            Err(format_rate_limited_error(
                                &self.server_name,
                                status.as_u16(),
                                rl_headers.reset_in_secs,
                                rl_headers.remaining,
                            )),
                            Some(UpstreamAuditMeta {
                                host: req_host,
                                response_bytes: resp_bytes,
                            }),
                            false,
                        );
                    }

                    let clean = redact_secrets(&snippet, &self.secrets);
                    return (
                        Err(if clean.is_empty() {
                            format!("HTTP {}", status.as_u16())
                        } else {
                            format!("HTTP {}: {}", status.as_u16(), clean)
                        }),
                        Some(UpstreamAuditMeta {
                            host: req_host,
                            response_bytes: resp_bytes,
                        }),
                        false,
                    );
                }

                let cc = parse_cache_control(resp.headers());
                let link_header = collect_link_header(resp.headers());

                if status == StatusCode::NO_CONTENT || method == Method::HEAD {
                    let cached_val = CachedHttpResponse {
                        response: OpenApiResponse::Empty,
                        link_header,
                    };
                    if idempotent && !cc.no_store {
                        if let Some(ttl) = self.cache_ttl {
                            let cache_key = HttpCacheKey::new(
                                orig_method.as_str(),
                                orig_url.as_str(),
                                auth_hash,
                            );
                            let allow_disk_write =
                                orig_method == Method::GET && !has_sensitive_headers && !cc.private;
                            self.response_cache.put(
                                cache_key,
                                cached_val.clone(),
                                ttl,
                                allow_disk_write,
                            );
                        }
                    }
                    return (
                        Ok(cached_val),
                        Some(UpstreamAuditMeta {
                            host: req_host,
                            response_bytes: 0,
                        }),
                        false,
                    );
                }

                let raw = match read_response_bounded(&mut resp, page_max_bytes).await {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        return (
                            Err(e),
                            Some(UpstreamAuditMeta {
                                host: req_host,
                                response_bytes: 0,
                            }),
                            false,
                        );
                    }
                };
                let resp_bytes = raw.len();
                let cached_val = CachedHttpResponse {
                    response: classify_raw_response(raw),
                    link_header,
                };
                if idempotent && !cc.no_store {
                    if let Some(ttl) = self.cache_ttl {
                        let cache_key =
                            HttpCacheKey::new(orig_method.as_str(), orig_url.as_str(), auth_hash);
                        let allow_disk_write =
                            orig_method == Method::GET && !has_sensitive_headers && !cc.private;
                        self.response_cache.put(
                            cache_key,
                            cached_val.clone(),
                            ttl,
                            allow_disk_write,
                        );
                    }
                }
                let audit = Some(UpstreamAuditMeta {
                    host: req_host,
                    response_bytes: resp_bytes,
                });
                return (Ok(cached_val), audit, false);
            }
        }
    }
}

fn classify_raw_response(raw: Vec<u8>) -> OpenApiResponse {
    let first_non_ws = raw.iter().position(|b| !b.is_ascii_whitespace());
    let Some(first_idx) = first_non_ws else {
        return OpenApiResponse::Empty;
    };
    let first_byte = raw[first_idx];
    if matches!(
        first_byte,
        b'{' | b'[' | b'"' | b't' | b'f' | b'n' | b'-' | b'0'..=b'9'
    ) {
        return OpenApiResponse::JsonBytes(raw);
    }
    let text = match String::from_utf8(raw) {
        Ok(s) => s,
        Err(err) => String::from_utf8_lossy(err.as_bytes()).into_owned(),
    };
    OpenApiResponse::Text(text)
}

// ---------------------------------------------------------------------------
// Rate-limit detection, header parsing & structured errors
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default)]
struct RateLimitHeaders {
    retry_after_secs: Option<u64>,
    reset_in_secs: Option<u64>,
    remaining: Option<u64>,
}

fn parse_rate_limit_headers(headers: &HeaderMap) -> RateLimitHeaders {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    parse_rate_limit_headers_at(headers, now_secs)
}

fn parse_rate_limit_headers_at(headers: &HeaderMap, now_secs: u64) -> RateLimitHeaders {
    let remaining = headers
        .get("x-ratelimit-remaining")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    let retry_after_secs = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| parse_retry_after_secs(s, now_secs));

    let reset_delta = headers
        .get("x-ratelimit-reset")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|reset_ts| reset_ts.saturating_sub(now_secs));

    let reset_in_secs = retry_after_secs.or(reset_delta);
    RateLimitHeaders {
        retry_after_secs,
        reset_in_secs,
        remaining,
    }
}

fn is_rate_limited_response(
    status: StatusCode,
    rl: &RateLimitHeaders,
    body_snippet: &str,
) -> bool {
    if status == StatusCode::TOO_MANY_REQUESTS {
        return true;
    }
    if status == StatusCode::FORBIDDEN {
        if rl.remaining == Some(0) || rl.retry_after_secs.is_some() {
            return true;
        }
        let lower = body_snippet.to_ascii_lowercase();
        if lower.contains("rate limit") || lower.contains("ratelimit") {
            return true;
        }
    }
    false
}

fn retry_sleep_duration(wait_secs: u64) -> Duration {
    if wait_secs == 0 {
        Duration::from_millis(100)
    } else {
        Duration::from_secs(wait_secs)
    }
}

fn format_rate_limited_error(
    upstream: &str,
    status: u16,
    reset_in_secs: Option<u64>,
    remaining: Option<u64>,
) -> String {
    serde_json::json!({
        "kind": "rate_limited",
        "upstream": upstream,
        "status": status,
        "reset_in_secs": reset_in_secs,
        "remaining": remaining,
        "hint": "Set an auth token header (e.g. Authorization: Bearer ${TOKEN}) or wait before retrying."
    })
    .to_string()
}

fn parse_retry_after_secs(raw: &str, now_secs: u64) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs);
    }
    let target_unix = parse_http_date_unix_secs(trimmed)?;
    Some(target_unix.saturating_sub(now_secs))
}

/// Parse RFC 7231 IMF-fixdate (e.g. `"Wed, 21 Oct 2015 07:28:00 GMT"`) into Unix seconds.
fn parse_http_date_unix_secs(s: &str) -> Option<u64> {
    let rest = s.split_once(',').map(|(_, r)| r.trim()).unwrap_or(s.trim());
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() < 4 {
        return None;
    }
    let day: u32 = parts[0].parse().ok()?;
    let month: u32 = match parts[1].to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[2].parse().ok()?;
    let mut hms = parts[3].split(':');
    let hour: u64 = hms.next()?.parse().ok()?;
    let min: u64 = hms.next()?.parse().ok()?;
    let sec: u64 = hms.next()?.parse().ok()?;
    if day == 0 || day > 31 || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    Some((days as u64) * 86_400 + hour * 3_600 + min * 60 + sec)
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

// ---------------------------------------------------------------------------
// Thread-safe bounded HTTP GET/HEAD response cache (memory LRU + public disk)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct CachedHttpResponse {
    response: OpenApiResponse,
    link_header: Option<String>,
}

impl CachedHttpResponse {
    fn approx_bytes(&self) -> usize {
        self.response.payload_len() + self.link_header.as_ref().map_or(0, String::len)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct HttpCacheKey {
    method: String,
    url: String,
    auth_header_hash: u64,
}

impl HttpCacheKey {
    fn new(method: &str, url: &str, auth_header_hash: u64) -> Self {
        Self {
            method: method.to_ascii_uppercase(),
            url: url.to_string(),
            auth_header_hash,
        }
    }

    fn disk_filename_hex(&self) -> String {
        let mut h = Hash128::new();
        h.write_str("http-cache-v1");
        h.write_str(&self.method);
        h.write_str(&self.url);
        h.write_u64_raw(self.auth_header_hash);
        h.finish_hex()
    }
}

struct MemCacheEntry {
    value: CachedHttpResponse,
    stored_at: Instant,
    last_used: u64,
    bytes: usize,
}

struct HttpResponseCacheInner {
    entries: HashMap<HttpCacheKey, MemCacheEntry>,
    total_bytes: usize,
    clock: u64,
}

struct HttpResponseCache {
    inner: Mutex<HttpResponseCacheInner>,
}

impl HttpResponseCache {
    fn new() -> Self {
        Self {
            inner: Mutex::new(HttpResponseCacheInner {
                entries: HashMap::new(),
                total_bytes: 0,
                clock: 0,
            }),
        }
    }

    fn get(
        &self,
        key: &HttpCacheKey,
        ttl: Duration,
        allow_disk: bool,
    ) -> Option<CachedHttpResponse> {
        {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let is_fresh = guard
                .entries
                .get(key)
                .map(|e| e.stored_at.elapsed() < ttl);
            match is_fresh {
                Some(true) => {
                    guard.clock = guard.clock.wrapping_add(1);
                    let now_tick = guard.clock;
                    if let Some(entry) = guard.entries.get_mut(key) {
                        entry.last_used = now_tick;
                        return Some(entry.value.clone());
                    }
                }
                Some(false) => {
                    if let Some(removed) = guard.entries.remove(key) {
                        guard.total_bytes = guard.total_bytes.saturating_sub(removed.bytes);
                    }
                }
                None => {}
            }
        }

        if allow_disk {
            if let Some((cached, age)) = try_read_http_disk_cache(key, ttl) {
                let stored_at = Instant::now().checked_sub(age).unwrap_or_else(Instant::now);
                self.insert_mem_at(key.clone(), cached.clone(), ttl, stored_at);
                return Some(cached);
            }
        }

        None
    }

    fn put(
        &self,
        key: HttpCacheKey,
        value: CachedHttpResponse,
        ttl: Duration,
        allow_disk: bool,
    ) {
        if allow_disk {
            write_http_disk_cache(&key, &value);
        }
        self.insert_mem_at(key, value, ttl, Instant::now());
    }

    fn insert_mem_at(
        &self,
        key: HttpCacheKey,
        value: CachedHttpResponse,
        ttl: Duration,
        stored_at: Instant,
    ) {
        let entry_bytes = value.approx_bytes();
        if entry_bytes > HTTP_CACHE_MAX_BYTES {
            return;
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(old) = guard.entries.remove(&key) {
            guard.total_bytes = guard.total_bytes.saturating_sub(old.bytes);
        }

        // First evict expired entries if we are near entry or byte capacity.
        if guard.entries.len() >= HTTP_CACHE_MAX_ENTRIES
            || guard.total_bytes.saturating_add(entry_bytes) > HTTP_CACHE_MAX_BYTES
        {
            let mut expired_bytes = 0usize;
            guard.entries.retain(|_, e| {
                if e.stored_at.elapsed() >= ttl {
                    expired_bytes = expired_bytes.saturating_add(e.bytes);
                    false
                } else {
                    true
                }
            });
            guard.total_bytes = guard.total_bytes.saturating_sub(expired_bytes);
        }

        // Then evict least-recently-used entries until within both limits.
        while (guard.entries.len() >= HTTP_CACHE_MAX_ENTRIES
            || guard.total_bytes.saturating_add(entry_bytes) > HTTP_CACHE_MAX_BYTES)
            && !guard.entries.is_empty()
        {
            let lru_key = guard
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone());
            let Some(evict) = lru_key else {
                break;
            };
            if let Some(removed) = guard.entries.remove(&evict) {
                guard.total_bytes = guard.total_bytes.saturating_sub(removed.bytes);
            }
        }

        guard.clock = guard.clock.wrapping_add(1);
        let tick = guard.clock;
        guard.total_bytes = guard.total_bytes.saturating_add(entry_bytes);
        guard.entries.insert(
            key,
            MemCacheEntry {
                value,
                stored_at,
                last_used: tick,
                bytes: entry_bytes,
            },
        );
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct CacheControlFlags {
    no_store: bool,
    private: bool,
}

fn parse_cache_control(headers: &HeaderMap) -> CacheControlFlags {
    let mut flags = CacheControlFlags::default();
    for val in headers.get_all(CACHE_CONTROL) {
        let Ok(s) = val.to_str() else {
            continue;
        };
        for part in s.split(',') {
            let directive = part
                .trim()
                .split('=')
                .next()
                .unwrap_or("")
                .trim();
            if directive.eq_ignore_ascii_case("no-store") {
                flags.no_store = true;
            } else if directive.eq_ignore_ascii_case("private") {
                flags.private = true;
            }
        }
    }
    flags
}

fn fnv1a_64_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x00000100000001B3);
    }
    hash
}

/// Deterministically hash sensitive and per-operation request headers with FNV-1a 64-bit
/// so secrets never appear in cache keys, and report whether any sensitive header is present.
fn compute_headers_cache_fingerprint(
    same_origin_headers: &HeaderMap,
    extra_headers: &[(HeaderName, HeaderValue)],
) -> (u64, bool) {
    let mut sensitive = false;
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();

    for (name, val) in same_origin_headers.iter() {
        let lname = name.as_str().to_ascii_lowercase();
        if is_sensitive_header_name(&lname) {
            sensitive = true;
            entries.push((lname, val.as_bytes().to_vec()));
        }
    }
    for (name, val) in extra_headers {
        let lname = name.as_str().to_ascii_lowercase();
        if is_sensitive_header_name(&lname) {
            sensitive = true;
        }
        entries.push((lname, val.as_bytes().to_vec()));
    }

    if entries.is_empty() {
        return (0, false);
    }
    entries.sort();
    let mut h: u64 = 0xcbf29ce484222325;
    for (k, v) in entries {
        h = fnv1a_64_update(h, k.as_bytes());
        h = fnv1a_64_update(h, &[0]);
        h = fnv1a_64_update(h, &v);
        h = fnv1a_64_update(h, &[0xff]);
    }
    (h, sensitive)
}

/// Return the default host-side disk cache directory used for public HTTP GET caching.
pub fn default_http_cache_dir() -> PathBuf {
    http_cache_dir()
}

pub(crate) fn http_cache_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME") {
        let trimmed = xdg.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("nucage").join("http");
        }
    }
    std::env::temp_dir().join("nucage-http-cache")
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn encode_http_disk_cache(url: &str, stored_ms: u64, val: &CachedHttpResponse) -> Option<Vec<u8>> {
    let url_bytes = url.as_bytes();
    let link_bytes = val.link_header.as_deref().unwrap_or("").as_bytes();
    let (kind, body_bytes): (u8, &[u8]) = match &val.response {
        OpenApiResponse::Empty => (0, &[]),
        OpenApiResponse::JsonBytes(b) => (1, b.as_slice()),
        OpenApiResponse::Text(s) => (2, s.as_bytes()),
    };
    let url_len = u32::try_from(url_bytes.len()).ok()?;
    let link_len = u32::try_from(link_bytes.len()).ok()?;
    let body_len = u32::try_from(body_bytes.len()).ok()?;

    let mut buf = Vec::with_capacity(
        HTTP_DISK_CACHE_MAGIC.len() + 8 + 1 + 12 + url_bytes.len() + link_bytes.len() + body_bytes.len(),
    );
    buf.extend_from_slice(HTTP_DISK_CACHE_MAGIC);
    buf.extend_from_slice(&stored_ms.to_le_bytes());
    buf.push(kind);
    buf.extend_from_slice(&url_len.to_le_bytes());
    buf.extend_from_slice(url_bytes);
    buf.extend_from_slice(&link_len.to_le_bytes());
    buf.extend_from_slice(link_bytes);
    buf.extend_from_slice(&body_len.to_le_bytes());
    buf.extend_from_slice(body_bytes);
    Some(buf)
}

fn decode_http_disk_cache(
    bytes: &[u8],
    expected_url: &str,
) -> Option<(u64, CachedHttpResponse)> {
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> Option<&[u8]> {
        let end = pos.checked_add(n)?;
        let slice = bytes.get(*pos..end)?;
        *pos = end;
        Some(slice)
    };

    if take(&mut pos, 8)? != HTTP_DISK_CACHE_MAGIC {
        return None;
    }
    let stored_ms = u64::from_le_bytes(take(&mut pos, 8)?.try_into().ok()?);
    let kind = take(&mut pos, 1)?[0];

    let url_len = u32::from_le_bytes(take(&mut pos, 4)?.try_into().ok()?) as usize;
    let url_str = std::str::from_utf8(take(&mut pos, url_len)?).ok()?;
    if url_str != expected_url {
        return None;
    }

    let link_len = u32::from_le_bytes(take(&mut pos, 4)?.try_into().ok()?) as usize;
    let link_raw = take(&mut pos, link_len)?;
    let link_header = if link_raw.is_empty() {
        None
    } else {
        Some(std::str::from_utf8(link_raw).ok()?.to_string())
    };

    let body_len = u32::from_le_bytes(take(&mut pos, 4)?.try_into().ok()?) as usize;
    let body_raw = take(&mut pos, body_len)?;
    if pos != bytes.len() {
        return None;
    }

    let response = match kind {
        0 => OpenApiResponse::Empty,
        1 => OpenApiResponse::JsonBytes(body_raw.to_vec()),
        2 => OpenApiResponse::Text(std::str::from_utf8(body_raw).ok()?.to_string()),
        _ => return None,
    };

    Some((stored_ms, CachedHttpResponse { response, link_header }))
}

fn try_read_http_disk_cache(
    key: &HttpCacheKey,
    ttl: Duration,
) -> Option<(CachedHttpResponse, Duration)> {
    let path = http_cache_dir().join(format!("{}.cache", key.disk_filename_hex()));
    let file = File::open(&path).ok()?;
    let max_disk_bytes = (HTTP_CACHE_MAX_BYTES + 64 * 1024) as u64;
    if let Ok(meta) = file.metadata() {
        if meta.len() > max_disk_bytes {
            return None;
        }
    }
    let mut bytes = Vec::new();
    file.take(max_disk_bytes.saturating_add(1))
        .read_to_end(&mut bytes)
        .ok()?;
    if (bytes.len() as u64) > max_disk_bytes {
        return None;
    }

    let (stored_ms, cached) = decode_http_disk_cache(&bytes, &key.url)?;
    let now_ms = unix_now_ms();
    if stored_ms > now_ms.saturating_add(60_000) {
        return None;
    }
    let age = Duration::from_millis(now_ms.saturating_sub(stored_ms));
    if age >= ttl {
        let _ = fs::remove_file(&path);
        return None;
    }
    Some((cached, age))
}

fn write_http_disk_cache(key: &HttpCacheKey, val: &CachedHttpResponse) {
    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    if val.approx_bytes() > HTTP_CACHE_MAX_BYTES {
        return;
    }
    let dir = http_cache_dir();
    if fs::create_dir_all(&dir).is_err() {
        return;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
    }

    let Some(bytes) = encode_http_disk_cache(&key.url, unix_now_ms(), val) else {
        return;
    };
    let hex = key.disk_filename_hex();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let final_path = dir.join(format!("{hex}.cache"));
    let tmp_path = dir.join(format!("{hex}.{}.{seq}.tmp", std::process::id()));

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }

    let Ok(mut f) = opts.open(&tmp_path) else {
        return;
    };
    if f.write_all(&bytes).is_err() || f.flush().is_err() {
        drop(f);
        let _ = fs::remove_file(&tmp_path);
        return;
    }
    drop(f);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
    }

    if fs::rename(&tmp_path, &final_path).is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
}

// ---------------------------------------------------------------------------
// Generic Auto-Pagination (RFC 8288 Link header + JSON next URL / cursor)
// ---------------------------------------------------------------------------

enum PaginationMode {
    Array(Vec<Value>),
    Object {
        envelope: Map<String, Value>,
        primary_key: &'static str,
        items: Vec<Value>,
    },
}

enum PaginationInit {
    Passthrough(OpenApiResponse),
    Active {
        mode: PaginationMode,
        current_json: Value,
        early_done: bool,
    },
}

fn init_pagination_page1(resp: OpenApiResponse) -> PaginationInit {
    let OpenApiResponse::JsonBytes(ref raw) = resp else {
        return PaginationInit::Passthrough(resp);
    };
    let Ok(parsed) = serde_json::from_slice::<Value>(raw) else {
        return PaginationInit::Passthrough(resp);
    };
    match parsed {
        Value::Array(items) => {
            let early_done = items.is_empty();
            PaginationInit::Active {
                mode: PaginationMode::Array(items),
                current_json: Value::Null,
                early_done,
            }
        }
        Value::Object(mut obj) => {
            let primary_key = PAGINATION_ARRAY_KEYS
                .iter()
                .copied()
                .find(|&k| obj.get(k).is_some_and(Value::is_array));
            let Some(primary_key) = primary_key else {
                return PaginationInit::Passthrough(resp);
            };
            let items = match obj.get_mut(primary_key) {
                Some(Value::Array(arr)) => std::mem::take(arr),
                _ => Vec::new(),
            };
            let early_done = items.is_empty();
            let current_json = Value::Object(obj.clone());
            PaginationInit::Active {
                mode: PaginationMode::Object {
                    envelope: obj,
                    primary_key,
                    items,
                },
                current_json,
                early_done,
            }
        }
        _ => PaginationInit::Passthrough(resp),
    }
}

/// Merge one subsequent page into `mode`. Returns `Some((keep_going, next_json))`
/// or `None` if the page shape does not match and pagination should stop.
fn merge_pagination_page(
    mode: &mut PaginationMode,
    resp: OpenApiResponse,
    pages_fetched: &mut usize,
) -> Option<(bool, Value)> {
    let OpenApiResponse::JsonBytes(raw) = resp else {
        return None;
    };
    let parsed: Value = serde_json::from_slice(&raw).ok()?;
    match (mode, parsed) {
        (PaginationMode::Array(acc), Value::Array(next_items)) => {
            *pages_fetched += 1;
            if next_items.is_empty() {
                return Some((false, Value::Null));
            }
            acc.extend(next_items);
            Some((true, Value::Null))
        }
        (
            PaginationMode::Object {
                primary_key,
                items: acc,
                ..
            },
            Value::Object(mut next_obj),
        ) => {
            *pages_fetched += 1;
            let next_items = match next_obj.remove(*primary_key) {
                Some(Value::Array(arr)) => arr,
                _ => return None,
            };
            let empty = next_items.is_empty();
            acc.extend(next_items);
            Some((!empty, Value::Object(next_obj)))
        }
        _ => None,
    }
}

fn finalize_pagination(
    mode: PaginationMode,
    pages_fetched: usize,
    max_bytes: usize,
) -> Result<OpenApiResponse, String> {
    let merged = match mode {
        PaginationMode::Array(items) => Value::Array(items),
        PaginationMode::Object {
            mut envelope,
            primary_key,
            items,
        } => {
            envelope.insert(primary_key.to_string(), Value::Array(items));
            envelope.insert("_pages_fetched".to_string(), Value::from(pages_fetched));
            Value::Object(envelope)
        }
    };
    let bytes = serde_json::to_vec(&merged)
        .map_err(|e| format!("serializing paginated JSON response: {e}"))?;
    if bytes.len() > max_bytes {
        return Err(format!(
            "HTTP paginated response exceeded max size ({max_bytes} bytes)"
        ));
    }
    Ok(OpenApiResponse::JsonBytes(bytes))
}

fn collect_link_header(headers: &HeaderMap) -> Option<String> {
    let mut combined = String::new();
    for val in headers.get_all(LINK) {
        if let Ok(s) = val.to_str() {
            let t = s.trim();
            if !t.is_empty() {
                if !combined.is_empty() {
                    combined.push_str(", ");
                }
                combined.push_str(t);
            }
        }
    }
    if combined.is_empty() {
        None
    } else {
        Some(combined)
    }
}

/// Parse RFC 8288 `Link` header and return the URI reference for `rel="next"`.
fn parse_link_next(link_header: &str) -> Option<String> {
    let mut entries: Vec<&str> = Vec::new();
    let bytes = link_header.as_bytes();
    let mut start = 0usize;
    let mut in_angles = false;
    let mut in_quotes = false;
    let mut escaped = false;

    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quotes {
            if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_quotes = false;
            }
            continue;
        }
        if in_angles {
            if b == b'>' {
                in_angles = false;
            }
            continue;
        }
        match b {
            b'<' => in_angles = true,
            b'"' => in_quotes = true,
            b',' => {
                entries.push(&link_header[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start <= link_header.len() {
        entries.push(&link_header[start..]);
    }

    for entry in entries {
        let trimmed = entry.trim();
        let Some(after_open) = trimmed.strip_prefix('<') else {
            continue;
        };
        let Some(close_idx) = after_open.find('>') else {
            continue;
        };
        let uri = after_open[..close_idx].trim();
        if uri.is_empty() {
            continue;
        }
        let params_str = &after_open[close_idx + 1..];
        let mut p_start = 0usize;
        let mut p_quotes = false;
        let mut p_esc = false;
        let mut params: Vec<&str> = Vec::new();
        for (i, &b) in params_str.as_bytes().iter().enumerate() {
            if p_esc {
                p_esc = false;
                continue;
            }
            if p_quotes {
                if b == b'\\' {
                    p_esc = true;
                } else if b == b'"' {
                    p_quotes = false;
                }
                continue;
            }
            match b {
                b'"' => p_quotes = true,
                b';' => {
                    params.push(&params_str[p_start..i]);
                    p_start = i + 1;
                }
                _ => {}
            }
        }
        if p_start <= params_str.len() {
            params.push(&params_str[p_start..]);
        }

        for param in params {
            let p = param.trim();
            if let Some((k, v)) = p.split_once('=') {
                if k.trim().eq_ignore_ascii_case("rel") {
                    let v = v.trim();
                    let unquoted = v
                        .strip_prefix('"')
                        .and_then(|s| s.strip_suffix('"'))
                        .unwrap_or(v);
                    if unquoted
                        .split_whitespace()
                        .any(|tok| tok.eq_ignore_ascii_case("next"))
                    {
                        return Some(uri.to_string());
                    }
                }
            }
        }
    }
    None
}

fn seed_initial_cursor(url: &Url, seen_cursors: &mut HashSet<String>) {
    for (k, v) in url.query_pairs() {
        if k == "cursor" {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                seen_cursors.insert(trimmed.to_string());
            }
        }
    }
}

fn set_url_query_param(url: &Url, key: &str, value: &str) -> Url {
    let existing: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| k.as_ref() != key)
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let mut next = url.clone();
    {
        let mut qp = next.query_pairs_mut();
        qp.clear();
        for (k, v) in existing {
            qp.append_pair(&k, &v);
        }
        qp.append_pair(key, value);
    }
    next
}

fn extract_next_page_url(
    current_url: &Url,
    link_header: Option<&str>,
    page_json: &Value,
    seen_cursors: &mut HashSet<String>,
) -> Result<Option<Url>, String> {
    if let Some(link) = link_header {
        if let Some(uri_ref) = parse_link_next(link) {
            let resolved = current_url
                .join(&uri_ref)
                .map_err(|e| format!("invalid pagination Link URL `{uri_ref}`: {e}"))?;
            return Ok(Some(resolved));
        }
    }

    let Some(obj) = page_json.as_object() else {
        return Ok(None);
    };

    let url_candidate: Option<&str> = obj
        .get("next")
        .and_then(Value::as_str)
        .or_else(|| obj.get("next_url").and_then(Value::as_str))
        .or_else(|| obj.get("nextPage").and_then(Value::as_str))
        .or_else(|| obj.get("next_page_url").and_then(Value::as_str))
        .or_else(|| {
            obj.get("links")
                .and_then(Value::as_object)
                .and_then(|links| {
                    links.get("next").and_then(|v| {
                        v.as_str().or_else(|| {
                            v.as_object()
                                .and_then(|o| o.get("href"))
                                .and_then(Value::as_str)
                        })
                    })
                })
        })
        .or_else(|| {
            obj.get("pagination")
                .and_then(Value::as_object)
                .and_then(|pag| {
                    pag.get("next")
                        .and_then(Value::as_str)
                        .or_else(|| pag.get("next_url").and_then(Value::as_str))
                })
        })
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(next_str) = url_candidate {
        let resolved = current_url
            .join(next_str)
            .map_err(|e| format!("invalid pagination next URL `{next_str}`: {e}"))?;
        return Ok(Some(resolved));
    }

    let cursor_candidate: Option<&str> = obj
        .get("meta")
        .and_then(Value::as_object)
        .and_then(|m| {
            m.get("next_cursor")
                .and_then(Value::as_str)
                .or_else(|| m.get("nextCursor").and_then(Value::as_str))
        })
        .or_else(|| obj.get("next_cursor").and_then(Value::as_str))
        .or_else(|| obj.get("nextCursor").and_then(Value::as_str))
        .or_else(|| {
            obj.get("pagination")
                .and_then(Value::as_object)
                .and_then(|p| {
                    p.get("next_cursor")
                        .and_then(Value::as_str)
                        .or_else(|| p.get("nextCursor").and_then(Value::as_str))
                })
        })
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(cursor) = cursor_candidate {
        if !seen_cursors.insert(cursor.to_string()) {
            return Ok(None);
        }
        return Ok(Some(set_url_query_param(current_url, "cursor", cursor)));
    }

    Ok(None)
}

async fn validate_pagination_next_url(
    next_url: &Url,
    initial_origin: &(String, String, u16),
    allowed_hosts: Option<&[AllowedHostRule]>,
    allow_private: bool,
) -> Result<(), String> {
    if !matches!(next_url.scheme(), "http" | "https") {
        return Err(format!(
            "SSRF blocked: pagination link uses unsupported scheme `{}`",
            next_url.scheme()
        ));
    }
    if url_origin_key(next_url) != *initial_origin {
        return Err(format!(
            "SSRF blocked: cross-origin pagination link `{}` does not match initial origin",
            strip_url_query(next_url)
        ));
    }
    if let Some(rules) = allowed_hosts {
        if !host_is_allowed(rules, next_url) {
            let h = next_url.host_str().unwrap_or("");
            return Err(format!(
                "sandbox: pagination host `{h}` is not in --allow-host allowlist"
            ));
        }
    }
    validate_url_ssrf_cached(next_url, allow_private, true, None).await
}

// ---------------------------------------------------------------------------
// Opt-in host-allowlisted `http get` client (`HostHttpClient`)
// ---------------------------------------------------------------------------

fn shared_http_runtime() -> Result<&'static tokio::runtime::Runtime, String> {
    static RT: OnceLock<std::result::Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    let res = RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| format!("building shared HTTP runtime: {e}"))
    });
    match res {
        Ok(rt) => Ok(rt),
        Err(e) => Err(e.clone()),
    }
}

#[derive(Debug, Clone)]
enum AllowedHostRule {
    HostOnly(String),
    HostPort(String, u16),
}

impl AllowedHostRule {
    fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return None;
        }
        if trimmed.contains("://") {
            let parsed = Url::parse(trimmed).ok()?;
            let host = unbracket_host(parsed.host_str()?).to_ascii_lowercase();
            return match parsed.port() {
                Some(port) => Some(Self::HostPort(host, port)),
                None => Some(Self::HostOnly(host)),
            };
        }
        if let Some(after_open) = trimmed.strip_prefix('[') {
            if let Some((ip_part, rest)) = after_open.split_once(']') {
                let host = ip_part.trim().to_ascii_lowercase();
                if host.is_empty() {
                    return None;
                }
                if let Some(port_str) = rest.strip_prefix(':') {
                    let port: u16 = port_str.parse().ok()?;
                    return Some(Self::HostPort(host, port));
                }
                return Some(Self::HostOnly(host));
            }
        }
        // Bare IPv6 address (contains multiple colons) has no port.
        if trimmed.matches(':').count() > 1 {
            return Some(Self::HostOnly(trimmed.to_ascii_lowercase()));
        }
        if let Some((h, p)) = trimmed.split_once(':') {
            if let Ok(port) = p.parse::<u16>() {
                let host = h.trim().to_ascii_lowercase();
                if !host.is_empty() {
                    return Some(Self::HostPort(host, port));
                }
            }
        }
        Some(Self::HostOnly(trimmed.to_ascii_lowercase()))
    }

    fn matches(&self, url: &Url) -> bool {
        let Some(raw_host) = url.host_str() else {
            return false;
        };
        let host = unbracket_host(raw_host).to_ascii_lowercase();
        match self {
            Self::HostOnly(allowed) => host == *allowed,
            Self::HostPort(allowed, port) => {
                host == *allowed && url.port_or_known_default() == Some(*port)
            }
        }
    }
}

fn unbracket_host(raw_host: &str) -> &str {
    raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host)
}

/// Opt-in host-allowlisted `http get` client with SSRF protection, redirect validation,
/// per-host concurrency semaphore, bounded streaming reads, rate-limit handling,
/// response caching, auto-pagination, and audit hooks.
pub struct HostHttpClient {
    allowed_hosts: Arc<Vec<AllowedHostRule>>,
    allow_private_net: bool,
    timeout: Duration,
    max_bytes: usize,
    max_concurrency: usize,
    max_retries: usize,
    cache_ttl: Option<Duration>,
    client: reqwest::Client,
    dns_cache: Arc<DnsCache>,
    response_cache: Arc<HttpResponseCache>,
    host_semaphores: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
}

#[derive(Default)]
struct HostFetchStats {
    audits: Vec<UpstreamAuditMeta>,
    cache_hits: usize,
}

impl HostHttpClient {
    pub fn new(
        allowed_hosts: Vec<String>,
        allow_private_net: bool,
        timeout: Duration,
        max_bytes: usize,
        max_concurrency: usize,
    ) -> Result<Self> {
        let rules: Vec<AllowedHostRule> = allowed_hosts
            .iter()
            .filter_map(|h| AllowedHostRule::parse(h))
            .collect();
        let client = build_http_client(timeout)?;
        Ok(Self {
            allowed_hosts: Arc::new(rules),
            allow_private_net,
            timeout,
            max_bytes,
            max_concurrency: max_concurrency.max(1),
            max_retries: DEFAULT_MAX_RETRIES,
            cache_ttl: None,
            client,
            dns_cache: Arc::new(RwLock::new(HashMap::new())),
            response_cache: Arc::new(HttpResponseCache::new()),
            host_semaphores: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Configure an optional HTTP GET response cache TTL (`None` or zero disables caching).
    pub fn with_cache_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.cache_ttl = ttl.filter(|d| !d.is_zero());
        self
    }

    fn validate_initial_url(&self, url_str: &str) -> Result<Url, String> {
        let parsed = Url::parse(url_str.trim())
            .map_err(|e| format!("sandbox: invalid http get URL `{url_str}`: {e}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(format!(
                "sandbox: unsupported URL scheme `{}` (http get only allows http:// and https://)",
                parsed.scheme()
            ));
        }
        let Some(host) = parsed.host_str() else {
            return Err("sandbox: http get URL has no host".to_string());
        };
        if !host_is_allowed(&self.allowed_hosts, &parsed) {
            return Err(format!(
                "sandbox: host `{host}` is not in --allow-host allowlist"
            ));
        }
        Ok(parsed)
    }

    /// Perform a bounded, host-allowlisted HTTP GET and return raw response bytes/text.
    /// Safe to invoke synchronously from Nushell commands on Rayon worker threads or
    /// even from inside another Tokio runtime.
    pub fn get_raw(&self, url_str: &str) -> Result<OpenApiResponse, String> {
        let parsed = self.validate_initial_url(url_str)?;
        self.run_host_get(parsed, None)
    }

    /// Perform a bounded, host-allowlisted HTTP GET with generic Link/cursor auto-pagination
    /// (`max_pages` clamped to `1..=20`, total bytes bounded by `max_bytes`).
    pub fn get_raw_paginated(
        &self,
        url_str: &str,
        max_pages: usize,
    ) -> Result<OpenApiResponse, String> {
        let parsed = self.validate_initial_url(url_str)?;
        let clamped = max_pages.clamp(1, MAX_PAGINATION_PAGES);
        self.run_host_get(parsed, Some(clamped))
    }

    fn run_host_get(
        &self,
        parsed: Url,
        paginate_max_pages: Option<usize>,
    ) -> Result<OpenApiResponse, String> {
        let runtime = shared_http_runtime()?;
        let allowed_hosts = Arc::clone(&self.allowed_hosts);
        let allow_private = effective_allow_private_net(self.allow_private_net);
        let timeout = self.timeout;
        let max_bytes = self.max_bytes;
        let max_concurrency = self.max_concurrency;
        let max_retries = self.max_retries;
        let cache_ttl = self.cache_ttl;
        let client = self.client.clone();
        let dns_cache = Arc::clone(&self.dns_cache);
        let response_cache = Arc::clone(&self.response_cache);
        let host_semaphores = Arc::clone(&self.host_semaphores);

        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let handle = runtime.spawn(async move {
            let deadline = Instant::now() + timeout;
            let outcome = if let Some(max_pages) = paginate_max_pages {
                let fut = execute_host_http_get_paginated(
                    client,
                    parsed,
                    allowed_hosts,
                    allow_private,
                    max_bytes,
                    max_concurrency,
                    max_retries,
                    cache_ttl,
                    dns_cache,
                    response_cache,
                    host_semaphores,
                    deadline,
                    max_pages,
                );
                match tokio::time::timeout(timeout, fut).await {
                    Ok(res) => res,
                    Err(_) => (
                        Err(format!(
                            "http get timed out after {}",
                            format_duration(timeout)
                        )),
                        HostFetchStats::default(),
                    ),
                }
            } else {
                let fut = execute_host_http_get_page(
                    client,
                    parsed,
                    allowed_hosts,
                    allow_private,
                    max_bytes,
                    max_concurrency,
                    max_retries,
                    cache_ttl,
                    dns_cache,
                    response_cache,
                    host_semaphores,
                    deadline,
                );
                match tokio::time::timeout(timeout, fut).await {
                    Ok((res, audit, from_cache)) => {
                        let mut stats = HostFetchStats::default();
                        if from_cache {
                            stats.cache_hits = 1;
                        }
                        if let Some(meta) = audit {
                            stats.audits.push(meta);
                        }
                        (res.map(|c| c.response), stats)
                    }
                    Err(_) => (
                        Err(format!(
                            "http get timed out after {}",
                            format_duration(timeout)
                        )),
                        HostFetchStats::default(),
                    ),
                }
            };
            let _ = tx.send(outcome);
        });

        let outer_timeout = timeout.saturating_add(Duration::from_millis(500));
        let (result, stats) = match rx.recv_timeout(outer_timeout) {
            Ok(pair) => pair,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                handle.abort();
                return Err(format!(
                    "http get timed out after {}",
                    format_duration(timeout)
                ));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err("http get task terminated unexpectedly".to_string());
            }
        };

        for meta in stats.audits {
            crate::sandbox::record_upstream_audit(meta.host.as_deref(), meta.response_bytes);
        }
        for _ in 0..stats.cache_hits {
            crate::sandbox::record_cache_hit();
        }
        result
    }
}

fn host_is_allowed(rules: &[AllowedHostRule], url: &Url) -> bool {
    rules.iter().any(|r| r.matches(url))
}

fn semaphore_for_host(
    map: &Mutex<HashMap<String, Arc<Semaphore>>>,
    host: &str,
    max_concurrency: usize,
) -> Arc<Semaphore> {
    let key = host.to_ascii_lowercase();
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .entry(key)
        .or_insert_with(|| Arc::new(Semaphore::new(max_concurrency.max(1))))
        .clone()
}

#[allow(clippy::too_many_arguments)]
async fn execute_host_http_get_paginated(
    client: reqwest::Client,
    orig_url: Url,
    allowed_hosts: Arc<Vec<AllowedHostRule>>,
    allow_private: bool,
    max_bytes: usize,
    max_concurrency: usize,
    max_retries: usize,
    cache_ttl: Option<Duration>,
    dns_cache: Arc<DnsCache>,
    response_cache: Arc<HttpResponseCache>,
    host_semaphores: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
    deadline: Instant,
    max_pages: usize,
) -> (Result<OpenApiResponse, String>, HostFetchStats) {
    let max_pages = max_pages.clamp(1, MAX_PAGINATION_PAGES);
    let initial_origin = url_origin_key(&orig_url);
    let mut seen_urls: HashSet<String> = HashSet::new();
    seen_urls.insert(orig_url.as_str().to_string());
    let mut seen_cursors: HashSet<String> = HashSet::new();
    seed_initial_cursor(&orig_url, &mut seen_cursors);

    let mut stats = HostFetchStats::default();

    let (page1_res, page1_audit, page1_cached) = execute_host_http_get_page(
        client.clone(),
        orig_url.clone(),
        Arc::clone(&allowed_hosts),
        allow_private,
        max_bytes,
        max_concurrency,
        max_retries,
        cache_ttl,
        Arc::clone(&dns_cache),
        Arc::clone(&response_cache),
        Arc::clone(&host_semaphores),
        deadline,
    )
    .await;
    if page1_cached {
        stats.cache_hits += 1;
    }
    if let Some(meta) = page1_audit {
        stats.audits.push(meta);
    }

    let page1 = match page1_res {
        Ok(p) => p,
        Err(e) => return (Err(e), stats),
    };

    let mut accumulated_bytes = page1.response.payload_len();
    let (mut mode, mut current_json, early_done) = match init_pagination_page1(page1.response) {
        PaginationInit::Passthrough(resp) => return (Ok(resp), stats),
        PaginationInit::Active {
            mode,
            current_json,
            early_done,
        } => (mode, current_json, early_done),
    };

    let mut pages_fetched = 1usize;
    let mut current_url = orig_url;
    let mut current_link = page1.link_header;

    if !early_done {
        while pages_fetched < max_pages {
            let next_url = match extract_next_page_url(
                &current_url,
                current_link.as_deref(),
                &current_json,
                &mut seen_cursors,
            ) {
                Ok(Some(u)) => u,
                Ok(None) => break,
                Err(e) => return (Err(e), stats),
            };

            if !seen_urls.insert(next_url.as_str().to_string()) {
                break;
            }

            if let Err(e) = validate_pagination_next_url(
                &next_url,
                &initial_origin,
                Some(&allowed_hosts),
                allow_private,
            )
            .await
            {
                let msg = if e.starts_with("sandbox: ") {
                    e
                } else {
                    format!("sandbox: {e}")
                };
                return (Err(msg), stats);
            }

            let remaining_bytes = max_bytes.saturating_sub(accumulated_bytes);
            if remaining_bytes == 0 {
                return (
                    Err(format!(
                        "HTTP paginated response exceeded max size ({max_bytes} bytes)"
                    )),
                    stats,
                );
            }

            let (next_res, next_audit, next_cached) = execute_host_http_get_page(
                client.clone(),
                next_url.clone(),
                Arc::clone(&allowed_hosts),
                allow_private,
                remaining_bytes,
                max_concurrency,
                max_retries,
                cache_ttl,
                Arc::clone(&dns_cache),
                Arc::clone(&response_cache),
                Arc::clone(&host_semaphores),
                deadline,
            )
            .await;
            if next_cached {
                stats.cache_hits += 1;
            }
            if let Some(meta) = next_audit {
                stats.audits.push(meta);
            }

            let next_page = match next_res {
                Ok(p) => p,
                Err(e) => return (Err(e), stats),
            };

            accumulated_bytes = accumulated_bytes.saturating_add(next_page.response.payload_len());
            if accumulated_bytes > max_bytes {
                return (
                    Err(format!(
                        "HTTP paginated response exceeded max size ({max_bytes} bytes)"
                    )),
                    stats,
                );
            }

            let Some((keep_going, next_json)) =
                merge_pagination_page(&mut mode, next_page.response, &mut pages_fetched)
            else {
                break;
            };
            current_url = next_url;
            current_link = next_page.link_header;
            current_json = next_json;
            if !keep_going {
                break;
            }
        }
    }

    (finalize_pagination(mode, pages_fetched, max_bytes), stats)
}

#[allow(clippy::too_many_arguments)]
async fn execute_host_http_get_page(
    client: reqwest::Client,
    orig_url: Url,
    allowed_hosts: Arc<Vec<AllowedHostRule>>,
    allow_private: bool,
    max_bytes: usize,
    max_concurrency: usize,
    max_retries: usize,
    cache_ttl: Option<Duration>,
    dns_cache: Arc<DnsCache>,
    response_cache: Arc<HttpResponseCache>,
    host_semaphores: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
    deadline: Instant,
) -> (Result<CachedHttpResponse, String>, Option<UpstreamAuditMeta>, bool) {
    if let Some(ttl) = cache_ttl {
        if !host_is_allowed(&allowed_hosts, &orig_url) {
            let h = orig_url.host_str().unwrap_or("");
            return (
                Err(format!(
                    "sandbox: host `{h}` is not in --allow-host allowlist"
                )),
                None,
                false,
            );
        }
        if let Err(e) = validate_url_ssrf_cached(&orig_url, allow_private, false, Some(&dns_cache)).await {
            return (Err(format!("sandbox: {e}")), None, false);
        }
        let cache_key = HttpCacheKey::new("GET", orig_url.as_str(), 0);
        if let Some(cached) = response_cache.get(&cache_key, ttl, true) {
            if cached.response.payload_len() > max_bytes {
                return (
                    Err(format!("HTTP response exceeded max size ({max_bytes} bytes)")),
                    None,
                    false,
                );
            }
            return (Ok(cached), None, true);
        }
    }

    let mut retries_used = 0usize;

    'retry: loop {
        let mut url = orig_url.clone();
        let mut hops = 0usize;

        loop {
            if !host_is_allowed(&allowed_hosts, &url) {
                let h = url.host_str().unwrap_or("");
                return (
                    Err(format!(
                        "sandbox: host `{h}` is not in --allow-host allowlist"
                    )),
                    None,
                    false,
                );
            }
            if let Err(e) =
                validate_url_ssrf_cached(&url, allow_private, hops > 0, Some(&dns_cache)).await
            {
                return (Err(format!("sandbox: {e}")), None, false);
            }

            let req_host = url
                .host_str()
                .map(|h| unbracket_host(h).to_ascii_lowercase())
                .unwrap_or_default();
            let sem = semaphore_for_host(&host_semaphores, &req_host, max_concurrency);
            let permit = match sem.acquire().await {
                Ok(p) => p,
                Err(_) => {
                    return (
                        Err("HTTP concurrency semaphore closed".to_string()),
                        None,
                        false,
                    );
                }
            };

            let mut resp = match client
                .get(url.clone())
                .header(
                    ACCEPT,
                    HeaderValue::from_static("application/json, text/plain;q=0.8, */*;q=0.5"),
                )
                .header(ACCEPT_ENCODING, HeaderValue::from_static("gzip"))
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    return (
                        Err(format!("HTTP GET {} failed: {e}", strip_url_query(&url))),
                        None,
                        false,
                    );
                }
            };

            let status = resp.status();
            let audit_host = if req_host.is_empty() {
                None
            } else {
                Some(req_host.clone())
            };

            if status.is_redirection() {
                let Some(loc) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok()) else {
                    return (
                        Err(format!(
                            "HTTP {}: redirect without Location header",
                            status.as_u16()
                        )),
                        Some(UpstreamAuditMeta {
                            host: audit_host,
                            response_bytes: 0,
                        }),
                        false,
                    );
                };
                if hops >= MAX_REDIRECTS {
                    return (
                        Err(format!(
                            "HTTP {}: exceeded max redirects ({MAX_REDIRECTS})",
                            status.as_u16()
                        )),
                        Some(UpstreamAuditMeta {
                            host: audit_host,
                            response_bytes: 0,
                        }),
                        false,
                    );
                }
                let next_url = match url.join(loc) {
                    Ok(u) => u,
                    Err(e) => {
                        return (
                            Err(format!("invalid redirect Location `{loc}`: {e}")),
                            Some(UpstreamAuditMeta {
                                host: audit_host,
                                response_bytes: 0,
                            }),
                            false,
                        );
                    }
                };
                if !host_is_allowed(&allowed_hosts, &next_url) {
                    let next_host = next_url.host_str().unwrap_or("");
                    return (
                        Err(format!(
                            "sandbox: redirect to host `{next_host}` is not in --allow-host allowlist"
                        )),
                        None,
                        false,
                    );
                }
                if let Err(e) = validate_url_ssrf_cached(&next_url, allow_private, true, None).await
                {
                    return (Err(format!("sandbox: {e}")), None, false);
                }
                drop(permit);
                url = next_url;
                hops += 1;
                continue;
            }

            if !status.is_success() {
                let rl_headers = parse_rate_limit_headers(resp.headers());
                let snippet = read_error_snippet(&mut resp, MAX_ERROR_BODY_BYTES).await;
                let resp_bytes = snippet.len();

                if is_rate_limited_response(status, &rl_headers, &snippet) {
                    let wait_secs = rl_headers.reset_in_secs.unwrap_or(1);
                    let wait_dur = retry_sleep_duration(wait_secs);
                    if retries_used < max_retries
                        && wait_secs <= MAX_AUTO_RETRY_WAIT_SECS
                        && Instant::now() + wait_dur + Duration::from_millis(100) < deadline
                    {
                        drop(permit);
                        tokio::time::sleep(wait_dur).await;
                        retries_used += 1;
                        continue 'retry;
                    }
                    return (
                        Err(format_rate_limited_error(
                            if req_host.is_empty() { "http" } else { &req_host },
                            status.as_u16(),
                            rl_headers.reset_in_secs,
                            rl_headers.remaining,
                        )),
                        Some(UpstreamAuditMeta {
                            host: audit_host,
                            response_bytes: resp_bytes,
                        }),
                        false,
                    );
                }

                return (
                    Err(if snippet.is_empty() {
                        format!("HTTP {}", status.as_u16())
                    } else {
                        format!("HTTP {}: {}", status.as_u16(), snippet)
                    }),
                    Some(UpstreamAuditMeta {
                        host: audit_host,
                        response_bytes: resp_bytes,
                    }),
                    false,
                );
            }

            let cc = parse_cache_control(resp.headers());
            let link_header = collect_link_header(resp.headers());

            if status == StatusCode::NO_CONTENT {
                let cached_val = CachedHttpResponse {
                    response: OpenApiResponse::Empty,
                    link_header,
                };
                if !cc.no_store {
                    if let Some(ttl) = cache_ttl {
                        let cache_key = HttpCacheKey::new("GET", orig_url.as_str(), 0);
                        response_cache.put(cache_key, cached_val.clone(), ttl, !cc.private);
                    }
                }
                return (
                    Ok(cached_val),
                    Some(UpstreamAuditMeta {
                        host: audit_host,
                        response_bytes: 0,
                    }),
                    false,
                );
            }

            let raw = match read_response_bounded(&mut resp, max_bytes).await {
                Ok(bytes) => bytes,
                Err(e) => {
                    return (
                        Err(e),
                        Some(UpstreamAuditMeta {
                            host: audit_host,
                            response_bytes: 0,
                        }),
                        false,
                    );
                }
            };
            let resp_bytes = raw.len();
            let cached_val = CachedHttpResponse {
                response: classify_raw_response(raw),
                link_header,
            };
            if !cc.no_store {
                if let Some(ttl) = cache_ttl {
                    let cache_key = HttpCacheKey::new("GET", orig_url.as_str(), 0);
                    response_cache.put(cache_key, cached_val.clone(), ttl, !cc.private);
                }
            }
            return (
                Ok(cached_val),
                Some(UpstreamAuditMeta {
                    host: audit_host,
                    response_bytes: resp_bytes,
                }),
                false,
            );
        }
    }
}

fn validate_base_url_scheme(base_url: &str) -> Result<()> {
    let parsed_base =
        Url::parse(base_url).with_context(|| format!("invalid OpenAPI base_url `{base_url}`"))?;
    if !matches!(parsed_base.scheme(), "http" | "https") {
        bail!(
            "unsupported OpenAPI base_url scheme `{}` (only http and https are allowed)",
            parsed_base.scheme()
        );
    }
    Ok(())
}

fn materialize_routes(routes: Vec<CompiledRoute>) -> Result<HashMap<String, CompiledOp>> {
    let mut ops = HashMap::with_capacity(routes.len());
    for route in routes {
        let method = Method::from_bytes(route.method.as_bytes())
            .with_context(|| format!("invalid HTTP method `{}`", route.method))?;
        let header_params = route
            .header_params
            .into_iter()
            .map(|h| {
                let header_name = HeaderName::from_bytes(h.raw_name.as_bytes()).ok();
                CompiledHeaderParam {
                    raw_name: h.raw_name,
                    arg_name: h.arg_name,
                    required: h.required,
                    header_name,
                }
            })
            .collect();
        ops.insert(
            route.op,
            CompiledOp {
                method,
                path_parts: route.path_parts,
                path_template_len: route.path_template_len,
                query_params: route.query_params,
                header_params,
                body: route.body,
                has_paginate_flag: route.has_paginate_flag,
                has_max_pages_flag: route.has_max_pages_flag,
            },
        );
    }
    Ok(ops)
}

fn build_static_header_maps(
    static_headers: &[(HeaderName, HeaderValue, bool)],
) -> (HeaderMap, HeaderMap) {
    let accept_val = HeaderValue::from_static("application/json, text/plain;q=0.8, */*;q=0.5");
    let gzip_val = HeaderValue::from_static("gzip");
    let mut same_origin = HeaderMap::with_capacity(static_headers.len() + 3);
    let mut cross_origin = HeaderMap::with_capacity(static_headers.len() + 3);
    same_origin.insert(ACCEPT, accept_val.clone());
    cross_origin.insert(ACCEPT, accept_val);
    same_origin.insert(ACCEPT_ENCODING, gzip_val.clone());
    cross_origin.insert(ACCEPT_ENCODING, gzip_val);
    for (name, val, sensitive) in static_headers {
        same_origin.insert(name.clone(), val.clone());
        if !*sensitive {
            cross_origin.insert(name.clone(), val.clone());
        }
    }
    (same_origin, cross_origin)
}

fn openapi_cache_disabled() -> bool {
    matches!(
        std::env::var("NUCAGE_NO_OPENAPI_CACHE")
            .ok()
            .as_deref()
            .map(str::trim),
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("YES")
    )
}

fn openapi_cache_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME") {
        let trimmed = xdg.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("nucage").join("openapi");
        }
    }
    std::env::temp_dir().join("nucage-openapi-cache")
}

/// Dual 64-bit FNV-1a hasher producing a 128-bit hex key with zero external dependencies.
struct Hash128 {
    h1: u64,
    h2: u64,
}

impl Hash128 {
    fn new() -> Self {
        Self {
            h1: 0xcbf29ce484222325,
            h2: 0x84222325cbf29ce4,
        }
    }

    #[inline]
    fn write_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.h1 ^= b as u64;
            self.h1 = self.h1.wrapping_mul(0x00000100000001B3);
            self.h2 ^= (b as u64).wrapping_add(0x9e);
            self.h2 = self.h2.wrapping_mul(0x00000100000001B3);
        }
        // Length separator prevents prefix collisions between concatenated fields.
        self.write_u64_raw(bytes.len() as u64);
    }

    #[inline]
    fn write_str(&mut self, s: &str) {
        self.write_bytes(s.as_bytes());
    }

    #[inline]
    fn write_u64_raw(&mut self, v: u64) {
        for b in v.to_le_bytes() {
            self.h1 ^= b as u64;
            self.h1 = self.h1.wrapping_mul(0x00000100000001B3);
            self.h2 ^= b as u64;
            self.h2 = self.h2.wrapping_mul(0x00000100000001B3);
        }
    }

    fn write_config_flags(&mut self, server_cmd: &str, config: &OpenApiConfig) {
        self.write_u64_raw(OPENAPI_CACHE_VERSION as u64);
        self.write_str(server_cmd);
        self.write_str(config.base_url.as_deref().unwrap_or(""));
        self.write_u64_raw(u64::from(config.read_only));
        self.write_u64_raw(config.allow_methods.len() as u64);
        for m in &config.allow_methods {
            self.write_str(m);
        }
        self.write_u64_raw(config.include_tags.len() as u64);
        for t in &config.include_tags {
            self.write_str(t);
        }
        self.write_u64_raw(config.include_paths.len() as u64);
        for p in &config.include_paths {
            self.write_str(p);
        }
    }

    fn finish_hex(self) -> String {
        format!("{:016x}{:016x}", self.h1, self.h2)
    }
}

fn compute_local_cache_key(
    path: &Path,
    meta: &fs::Metadata,
    server_cmd: &str,
    config: &OpenApiConfig,
) -> String {
    let mut h = Hash128::new();
    h.write_str("local");
    let canon = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    h.write_str(&canon.to_string_lossy());
    h.write_u64_raw(meta.len());
    if let Ok(mtime) = meta.modified() {
        if let Ok(dur) = mtime.duration_since(UNIX_EPOCH) {
            h.write_u64_raw(dur.as_secs());
            h.write_u64_raw(dur.subsec_nanos() as u64);
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        h.write_u64_raw(meta.ino());
        h.write_u64_raw(meta.ctime() as u64);
        h.write_u64_raw(meta.ctime_nsec() as u64);
    }
    h.write_config_flags(server_cmd, config);
    h.finish_hex()
}

fn compute_remote_cache_key(
    spec_url: &str,
    raw_bytes: &[u8],
    server_cmd: &str,
    config: &OpenApiConfig,
) -> String {
    let mut h = Hash128::new();
    h.write_str("remote");
    h.write_str(spec_url);
    h.write_bytes(raw_bytes);
    h.write_config_flags(server_cmd, config);
    h.finish_hex()
}

fn try_read_spec_cache(key: &str) -> Option<CompiledSpecCache> {
    let path = openapi_cache_dir().join(format!("{key}.bin"));
    let bytes = fs::read(path).ok()?;
    let cached = decode_spec_cache_bin(&bytes)?;
    if cached.version != OPENAPI_CACHE_VERSION {
        return None;
    }
    Some(cached)
}

fn write_spec_cache(key: &str, base_url: &str, tools: &[ToolDef], routes: &[CompiledRoute]) {
    let dir = openapi_cache_dir();
    if fs::create_dir_all(&dir).is_err() {
        return;
    }
    let bytes = encode_spec_cache_bin(base_url, tools, routes);
    let final_path = dir.join(format!("{key}.bin"));
    let tmp_path = dir.join(format!("{key}.{}.tmp", std::process::id()));
    if fs::write(&tmp_path, &bytes).is_ok() {
        if fs::rename(&tmp_path, &final_path).is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
    }
}

fn push_varint(buf: &mut Vec<u8>, mut val: usize) {
    while val >= 0x80 {
        buf.push(((val as u8) & 0x7F) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

struct BinReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> BinReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    #[inline]
    fn read_u8(&mut self) -> Option<u8> {
        let b = *self.data.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    #[inline]
    fn read_u32_le(&mut self) -> Option<u32> {
        let slice = self.data.get(self.pos..self.pos + 4)?;
        self.pos += 4;
        Some(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    #[inline]
    fn read_varint(&mut self) -> Option<usize> {
        let mut out = 0usize;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            out |= ((b & 0x7F) as usize).checked_shl(shift)?;
            if b & 0x80 == 0 {
                return Some(out);
            }
            shift += 7;
            if shift >= usize::BITS {
                return None;
            }
        }
    }

    #[inline]
    fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(len)?;
        let slice = self.data.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }
}

/// Encode compiled tools & routes into a compact, string- & schema-interned binary
/// blob (~8x smaller and ~15x faster to load than JSON). NEVER stores headers/secrets.
fn encode_spec_cache_bin<'a>(
    base_url: &'a str,
    tools: &'a [ToolDef],
    routes: &'a [CompiledRoute],
) -> Vec<u8> {
    let mut str_map: HashMap<&'a str, usize> = HashMap::with_capacity(tools.len() * 4 + 32);
    let mut strings: Vec<&'a str> = Vec::with_capacity(tools.len() * 4 + 32);
    let mut schema_map: HashMap<String, usize> = HashMap::with_capacity(32);
    let mut schemas: Vec<String> = Vec::with_capacity(32);

    let mut intern_str = |s: &'a str| -> usize {
        if let Some(&id) = str_map.get(s) {
            return id;
        }
        let id = strings.len();
        str_map.insert(s, id);
        strings.push(s);
        id
    };

    let mut intern_schema = |val: &Option<Value>| -> usize {
        let Some(v) = val else {
            return 0;
        };
        let serialized = serde_json::to_string(v).unwrap_or_else(|_| "{}".to_string());
        if let Some(&id) = schema_map.get(&serialized) {
            return id + 1;
        }
        let id = schemas.len();
        schema_map.insert(serialized.clone(), id);
        schemas.push(serialized);
        id + 1
    };

    let mut body = Vec::with_capacity(tools.len() * 96 + 256);
    push_varint(&mut body, intern_str(base_url));

    push_varint(&mut body, tools.len());
    for t in tools {
        push_varint(&mut body, intern_str(&t.op));
        push_varint(&mut body, intern_str(&t.command));
        push_varint(&mut body, intern_str(&t.description));
        push_varint(&mut body, intern_str(&t.example));
        body.push(u8::from(t.mutating));
        push_varint(&mut body, t.aliases.len());
        for a in &t.aliases {
            push_varint(&mut body, intern_str(a));
        }
        push_varint(&mut body, t.params.len());
        for p in &t.params {
            push_varint(&mut body, intern_str(&p.name));
            push_varint(&mut body, intern_str(&p.kind));
            body.push(u8::from(p.required));
            push_varint(&mut body, intern_str(&p.desc));
            push_varint(&mut body, intern_str(&p.arg_name));
            push_varint(&mut body, intern_schema(&p.raw_schema));
        }
    }

    push_varint(&mut body, routes.len());
    for r in routes {
        push_varint(&mut body, intern_str(&r.op));
        push_varint(&mut body, intern_str(&r.method));
        push_varint(&mut body, r.path_template_len);

        push_varint(&mut body, r.path_parts.len());
        for part in &r.path_parts {
            match part {
                PathPart::Literal(lit) => {
                    body.push(0);
                    push_varint(&mut body, intern_str(lit));
                }
                PathPart::Param { raw_name, arg_name } => {
                    body.push(1);
                    push_varint(&mut body, intern_str(raw_name));
                    push_varint(&mut body, intern_str(arg_name));
                }
            }
        }

        for params in [&r.query_params, &r.header_params] {
            push_varint(&mut body, params.len());
            for bp in params {
                push_varint(&mut body, intern_str(&bp.raw_name));
                push_varint(&mut body, intern_str(&bp.arg_name));
                let flags = u8::from(bp.required) | (u8::from(bp.explode) << 1);
                body.push(flags);
            }
        }

        match &r.body {
            None => body.push(0),
            Some(b) => {
                body.push(1);
                body.push(u8::from(b.required));
                push_varint(&mut body, intern_str(&b.body_arg_name));
                push_varint(&mut body, b.flat_fields.len());
                for f in &b.flat_fields {
                    push_varint(&mut body, intern_str(&f.raw_name));
                    push_varint(&mut body, intern_str(&f.arg_name));
                    body.push(u8::from(f.required));
                }
            }
        }
        let route_flags =
            u8::from(r.has_paginate_flag) | (u8::from(r.has_max_pages_flag) << 1);
        body.push(route_flags);
    }

    let mut out = Vec::with_capacity(body.len() + strings.len() * 16 + schemas.len() * 48 + 32);
    out.extend_from_slice(OPENAPI_CACHE_MAGIC);
    out.extend_from_slice(&OPENAPI_CACHE_VERSION.to_le_bytes());

    push_varint(&mut out, strings.len());
    for s in strings {
        let sb = s.as_bytes();
        push_varint(&mut out, sb.len());
        out.extend_from_slice(sb);
    }

    push_varint(&mut out, schemas.len());
    for sc in schemas {
        let sb = sc.as_bytes();
        push_varint(&mut out, sb.len());
        out.extend_from_slice(sb);
    }

    out.extend_from_slice(&body);
    out
}

fn decode_spec_cache_bin(bytes: &[u8]) -> Option<CompiledSpecCache> {
    let mut r = BinReader::new(bytes);
    if r.read_bytes(8)? != OPENAPI_CACHE_MAGIC {
        return None;
    }
    let version = r.read_u32_le()?;
    if version != OPENAPI_CACHE_VERSION {
        return None;
    }

    let str_count = r.read_varint()?;
    let mut strings: Vec<&str> = Vec::with_capacity(str_count.min(4096));
    for _ in 0..str_count {
        let len = r.read_varint()?;
        let s = std::str::from_utf8(r.read_bytes(len)?).ok()?;
        strings.push(s);
    }

    let schema_count = r.read_varint()?;
    let mut schemas: Vec<Value> = Vec::with_capacity(schema_count.min(256));
    for _ in 0..schema_count {
        let len = r.read_varint()?;
        let raw = r.read_bytes(len)?;
        let val: Value = serde_json::from_slice(raw).ok()?;
        schemas.push(val);
    }

    let get_str = |id: usize| -> Option<String> { strings.get(id).map(|s| (*s).to_string()) };

    let base_url = get_str(r.read_varint()?)?;

    let tool_count = r.read_varint()?;
    let mut tools = Vec::with_capacity(tool_count.min(4096));
    for _ in 0..tool_count {
        let op = get_str(r.read_varint()?)?;
        let command = get_str(r.read_varint()?)?;
        let description = get_str(r.read_varint()?)?;
        let example = get_str(r.read_varint()?)?;
        let mutating = r.read_u8()? != 0;

        let alias_count = r.read_varint()?;
        let mut aliases = Vec::with_capacity(alias_count.min(32));
        for _ in 0..alias_count {
            aliases.push(get_str(r.read_varint()?)?);
        }

        let param_count = r.read_varint()?;
        let mut params = Vec::with_capacity(param_count.min(64));
        for _ in 0..param_count {
            let name = get_str(r.read_varint()?)?;
            let kind = get_str(r.read_varint()?)?;
            let required = r.read_u8()? != 0;
            let desc = get_str(r.read_varint()?)?;
            let arg_name = get_str(r.read_varint()?)?;
            let schema_idx = r.read_varint()?;
            let raw_schema = if schema_idx == 0 {
                None
            } else {
                Some(schemas.get(schema_idx - 1)?.clone())
            };
            params.push(ToolParam {
                name,
                kind,
                required,
                desc,
                arg_name,
                raw_schema,
            });
        }

        tools.push(ToolDef {
            op,
            command,
            description,
            params,
            example,
            aliases,
            mutating,
        });
    }

    let route_count = r.read_varint()?;
    let mut routes = Vec::with_capacity(route_count.min(4096));
    for _ in 0..route_count {
        let op = get_str(r.read_varint()?)?;
        let method = get_str(r.read_varint()?)?;
        let path_template_len = r.read_varint()?;

        let part_count = r.read_varint()?;
        let mut path_parts = Vec::with_capacity(part_count.min(64));
        for _ in 0..part_count {
            match r.read_u8()? {
                0 => path_parts.push(PathPart::Literal(get_str(r.read_varint()?)?)),
                1 => path_parts.push(PathPart::Param {
                    raw_name: get_str(r.read_varint()?)?,
                    arg_name: get_str(r.read_varint()?)?,
                }),
                _ => return None,
            }
        }

        let decode_bound_vec = |reader: &mut BinReader<'_>| -> Option<Vec<BoundParam>> {
            let cnt = reader.read_varint()?;
            let mut out = Vec::with_capacity(cnt.min(64));
            for _ in 0..cnt {
                let raw_name = get_str(reader.read_varint()?)?;
                let arg_name = get_str(reader.read_varint()?)?;
                let flags = reader.read_u8()?;
                out.push(BoundParam {
                    raw_name,
                    arg_name,
                    required: (flags & 1) != 0,
                    explode: (flags & 2) != 0,
                });
            }
            Some(out)
        };
        let query_params = decode_bound_vec(&mut r)?;
        let header_params = decode_bound_vec(&mut r)?;

        let body = match r.read_u8()? {
            0 => None,
            1 => {
                let required = r.read_u8()? != 0;
                let body_arg_name = get_str(r.read_varint()?)?;
                let ff_count = r.read_varint()?;
                let mut flat_fields = Vec::with_capacity(ff_count.min(32));
                for _ in 0..ff_count {
                    flat_fields.push(FlatBodyField {
                        raw_name: get_str(r.read_varint()?)?,
                        arg_name: get_str(r.read_varint()?)?,
                        required: r.read_u8()? != 0,
                    });
                }
                Some(CompiledBody {
                    required,
                    body_arg_name,
                    flat_fields,
                })
            }
            _ => return None,
        };

        let route_flags = r.read_u8()?;
        let has_paginate_flag = (route_flags & 1) != 0;
        let has_max_pages_flag = (route_flags & 2) != 0;

        routes.push(CompiledRoute {
            op,
            method,
            path_parts,
            path_template_len,
            query_params,
            header_params,
            body,
            has_paginate_flag,
            has_max_pages_flag,
        });
    }

    if r.pos != bytes.len() {
        return None;
    }

    Some(CompiledSpecCache {
        version,
        base_url,
        tools,
        routes,
    })
}

fn read_local_spec_bytes(
    path: &Path,
    meta: Option<&fs::Metadata>,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let file = File::open(path)
        .with_context(|| format!("opening OpenAPI spec file `{}`", path.display()))?;
    let cap = if let Some(m) = meta {
        if m.len() > max_bytes as u64 {
            bail!(
                "OpenAPI spec `{}` ({} bytes) exceeds max size ({max_bytes} bytes)",
                path.display(),
                m.len()
            );
        }
        m.len() as usize
    } else if let Ok(m) = file.metadata() {
        if m.len() > max_bytes as u64 {
            bail!(
                "OpenAPI spec `{}` ({} bytes) exceeds max size ({max_bytes} bytes)",
                path.display(),
                m.len()
            );
        }
        m.len() as usize
    } else {
        0
    };
    let mut buf = Vec::with_capacity(cap);
    let mut limited = file.take((max_bytes as u64).saturating_add(1));
    limited
        .read_to_end(&mut buf)
        .with_context(|| format!("reading OpenAPI spec file `{}`", path.display()))?;
    if buf.len() > max_bytes {
        bail!(
            "OpenAPI spec `{}` exceeded max size ({max_bytes} bytes)",
            path.display()
        );
    }
    Ok(buf)
}

fn lookup_arg<'a>(args: &'a Map<String, Value>, param: &BoundParam) -> Option<&'a Value> {
    args.get(&param.arg_name)
        .or_else(|| args.get(&param.raw_name))
}

fn build_http_client(call_timeout: Duration) -> Result<reqwest::Client> {
    let connect_timeout = Duration::from_secs(10).min(call_timeout.max(Duration::from_millis(500)));
    reqwest::Client::builder()
        .tcp_nodelay(true)
        .pool_max_idle_per_host(16)
        .http2_adaptive_window(true)
        .connect_timeout(connect_timeout)
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("nucage/0.1")
        .build()
        .context("building OpenAPI HTTP client")
}

fn compile_static_headers(
    headers: &[(String, String)],
) -> Result<Vec<(HeaderName, HeaderValue, bool)>> {
    let mut out = Vec::with_capacity(headers.len());
    for (k, v) in headers {
        let name = HeaderName::from_bytes(k.as_bytes())
            .with_context(|| format!("invalid static header name `{k}`"))?;
        let val = HeaderValue::from_str(v)
            .with_context(|| format!("invalid static header value for `{k}`"))?;
        out.push((name, val, is_sensitive_header_name(k)));
    }
    Ok(out)
}

fn effective_allow_private_net(config_flag: bool) -> bool {
    if config_flag {
        return true;
    }
    matches!(
        std::env::var("NUCAGE_ALLOW_PRIVATE_NET")
            .ok()
            .as_deref()
            .map(str::trim),
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("YES")
    )
}

async fn load_spec_bytes(
    client: Option<&reqwest::Client>,
    spec: &str,
    static_headers: &[(HeaderName, HeaderValue, bool)],
    secrets: &[String],
    allow_private: bool,
    timeout: Duration,
    max_bytes: usize,
) -> Result<(Vec<u8>, Option<Url>)> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        bail!("OpenAPI spec path or URL is empty");
    }

    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let client = client.ok_or_else(|| anyhow!("missing HTTP client for remote spec fetch"))?;
        let initial_url =
            Url::parse(trimmed).with_context(|| format!("invalid OpenAPI spec URL `{trimmed}`"))?;
        let fetch_res = tokio::time::timeout(
            timeout,
            fetch_remote_spec(
                client,
                initial_url.clone(),
                static_headers,
                secrets,
                allow_private,
                max_bytes,
            ),
        )
        .await;

        let (bytes, final_url) = match fetch_res {
            Ok(Ok(ok)) => ok,
            Ok(Err(err)) => bail!("{}", redact_secrets(&err, secrets)),
            Err(_) => bail!(
                "fetching OpenAPI spec `{trimmed}` timed out after {}",
                format_duration(timeout)
            ),
        };
        return Ok((bytes, Some(final_url)));
    }

    let path = Path::new(trimmed);
    let file = File::open(path)
        .with_context(|| format!("opening OpenAPI spec file `{}`", path.display()))?;
    let mut cap = 0usize;
    if let Ok(meta) = file.metadata() {
        if meta.len() > max_bytes as u64 {
            bail!(
                "OpenAPI spec `{}` ({} bytes) exceeds max size ({max_bytes} bytes)",
                path.display(),
                meta.len()
            );
        }
        cap = meta.len() as usize;
    }
    let mut buf = Vec::with_capacity(cap);
    let mut limited = file.take((max_bytes as u64).saturating_add(1));
    limited
        .read_to_end(&mut buf)
        .with_context(|| format!("reading OpenAPI spec file `{}`", path.display()))?;
    if buf.len() > max_bytes {
        bail!(
            "OpenAPI spec `{}` exceeded max size ({max_bytes} bytes)",
            path.display()
        );
    }
    Ok((buf, None))
}

async fn fetch_remote_spec(
    client: &reqwest::Client,
    mut url: Url,
    static_headers: &[(HeaderName, HeaderValue, bool)],
    secrets: &[String],
    allow_private: bool,
    max_bytes: usize,
) -> Result<(Vec<u8>, Url), String> {
    let initial_origin = url_origin_key(&url);
    let mut hops = 0usize;

    loop {
        validate_url_ssrf_cached(&url, allow_private, hops > 0, None).await?;

        let same_origin = url_origin_key(&url) == initial_origin;
        let mut req = client.get(url.clone());
        if !static_headers.iter().any(|(n, _, _)| *n == ACCEPT_ENCODING) {
            req = req.header(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        }
        for (name, val, sensitive) in static_headers {
            if same_origin || !*sensitive {
                req = req.header(name.clone(), val.clone());
            }
        }

        let mut resp = req
            .send()
            .await
            .map_err(|e| format!("fetching OpenAPI spec `{}` failed: {e}", strip_url_query(&url)))?;
        let status = resp.status();

        if status.is_redirection() {
            let Some(loc) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok()) else {
                return Err(format!(
                    "HTTP {}: spec fetch redirect without Location header",
                    status.as_u16()
                ));
            };
            if hops >= MAX_REDIRECTS {
                return Err(format!(
                    "HTTP {}: spec fetch exceeded max redirects ({MAX_REDIRECTS})",
                    status.as_u16()
                ));
            }
            let next = url
                .join(loc)
                .map_err(|e| format!("invalid spec redirect Location `{loc}`: {e}"))?;
            validate_url_ssrf_cached(&next, allow_private, true, None).await?;
            url = next;
            hops += 1;
            continue;
        }

        if !status.is_success() {
            let snippet = read_error_snippet(&mut resp, MAX_ERROR_BODY_BYTES).await;
            let clean = redact_secrets(&snippet, secrets);
            return Err(format!(
                "fetching OpenAPI spec `{}` returned HTTP {}: {clean}",
                strip_url_query(&url),
                status.as_u16()
            ));
        }

        let bytes = read_response_bounded(&mut resp, max_bytes).await?;
        return Ok((bytes, url));
    }
}

fn parse_spec_document(raw_bytes: &[u8]) -> Result<Value> {
    // Strip UTF-8 BOM if present, then trim leading ASCII whitespace.
    let mut slice = raw_bytes;
    if slice.starts_with(&[0xEF, 0xBB, 0xBF]) {
        slice = &slice[3..];
    }
    let first_non_ws = slice
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(slice.len());
    let trimmed = &slice[first_non_ws..];
    if trimmed.is_empty() {
        bail!("OpenAPI spec document is empty");
    }

    // Fast path: JSON specs start with '{'.
    if trimmed[0] == b'{' {
        match serde_json::from_slice::<Value>(trimmed) {
            Ok(v) => return Ok(v),
            Err(json_err) => {
                // Fall back to YAML in case of YAML flow-style mapping.
                if let Ok(v) = serde_yaml::from_slice::<Value>(trimmed) {
                    return Ok(v);
                }
                return Err(json_err).context("failed to parse OpenAPI JSON spec");
            }
        }
    }

    serde_yaml::from_slice::<Value>(trimmed).context("failed to parse OpenAPI YAML spec")
}

fn validate_openapi_root(root: &Value) -> Result<()> {
    let Some(obj) = root.as_object() else {
        bail!("OpenAPI spec root must be a JSON/YAML object");
    };
    if let Some(swagger) = obj.get("swagger").and_then(Value::as_str) {
        if !obj.contains_key("openapi") {
            bail!("OpenAPI 3.0/3.1 is required (found Swagger `{swagger}`)");
        }
    }
    if let Some(ver) = obj.get("openapi").and_then(Value::as_str) {
        if !ver.starts_with("3.") {
            bail!("unsupported OpenAPI version `{ver}` (expected 3.0.x or 3.1.x)");
        }
    }
    if !obj.contains_key("paths") {
        bail!("OpenAPI spec is missing required `paths` object");
    }
    Ok(())
}

fn resolve_base_url(
    root: &Value,
    explicit_base_url: Option<&str>,
    spec_url: Option<&Url>,
) -> Result<String> {
    if let Some(explicit) = explicit_base_url.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(explicit.trim_end_matches('/').to_string());
    }

    if let Some(servers) = root.get("servers").and_then(Value::as_array) {
        if let Some(first) = servers.first().and_then(Value::as_object) {
            if let Some(raw_url) = first.get("url").and_then(Value::as_str) {
                let expanded = expand_server_variables(raw_url, first.get("variables"));
                let trimmed = expanded.trim();
                if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                    return Ok(trimmed.trim_end_matches('/').to_string());
                }
                if let Some(origin) = spec_url {
                    let joined = origin
                        .join(trimmed)
                        .with_context(|| format!("resolving relative server URL `{trimmed}`"))?;
                    return Ok(joined.as_str().trim_end_matches('/').to_string());
                }
                bail!(
                    "OpenAPI spec server URL `{trimmed}` is relative; set `base_url` explicitly for local specs"
                );
            }
        }
    }

    if let Some(origin) = spec_url {
        let scheme = origin.scheme();
        let host = origin
            .host_str()
            .ok_or_else(|| anyhow!("OpenAPI spec URL has no host"))?;
        let base = match origin.port() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        };
        return Ok(base);
    }

    bail!("OpenAPI spec has no `servers[0].url` and no `base_url` override was configured")
}

fn expand_server_variables(template: &str, variables: Option<&Value>) -> String {
    let Some(vars) = variables.and_then(Value::as_object) else {
        return template.to_string();
    };
    let mut out = template.to_string();
    for (name, def) in vars {
        if let Some(default_val) = def.get("default").and_then(Value::as_str) {
            let placeholder = format!("{{{name}}}");
            out = out.replace(&placeholder, default_val);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// SSRF protection & safe network helpers
// ---------------------------------------------------------------------------

fn url_origin_key(url: &Url) -> (String, String, u16) {
    (
        url.scheme().to_ascii_lowercase(),
        url.host_str().unwrap_or("").to_ascii_lowercase(),
        url.port_or_known_default().unwrap_or(0),
    )
}

fn strip_url_query(url: &Url) -> String {
    let mut clean = url.clone();
    clean.set_query(None);
    clean.set_fragment(None);
    let _ = clean.set_username("");
    let _ = clean.set_password(None);
    clean.to_string()
}

fn is_cloud_metadata_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4 == Ipv4Addr::new(169, 254, 169, 254),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return mapped == Ipv4Addr::new(169, 254, 169, 254);
            }
            // AWS IMDSv2 IPv6 endpoint fd00:ec2::254
            v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
        }
    }
}

fn is_cloud_metadata_host(host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    lower == "metadata.google.internal"
        || lower == "metadata.goog"
        || lower == "instance-data"
        || lower == "169.254.169.254"
}

fn is_blocked_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_ipv4(v4),
        IpAddr::V6(v6) => is_blocked_ipv6(v6),
    }
}

fn is_blocked_ipv4(v4: Ipv4Addr) -> bool {
    let [a, b, c, _] = v4.octets();
    v4.is_unspecified()
        || a == 0
        || v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_multicast()
        || v4.is_broadcast()
        // CGNAT 100.64.0.0/10
        || (a == 100 && (64..=127).contains(&b))
        // IETF protocol assignments 192.0.0.0/24
        || (a == 192 && b == 0 && c == 0)
        // Benchmarking 198.18.0.0/15
        || (a == 198 && (b == 18 || b == 19))
        // Reserved 240.0.0.0/4
        || a >= 240
}

fn is_blocked_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return is_blocked_ipv4(mapped);
    }
    if v6.is_unspecified() || v6.is_loopback() || v6.is_multicast() {
        return true;
    }
    let seg0 = v6.segments()[0];
    // Unique local fc00::/7
    if (seg0 & 0xfe00) == 0xfc00 {
        return true;
    }
    // Link-local fe80::/10
    if (seg0 & 0xffc0) == 0xfe80 {
        return true;
    }
    // Deprecated site-local fec0::/10
    if (seg0 & 0xffc0) == 0xfec0 {
        return true;
    }
    // IPv4-compatible deprecated ::a.b.c.d
    if let Some(compat) = v6.to_ipv4() {
        if is_blocked_ipv4(compat) {
            return true;
        }
    }
    false
}

async fn validate_url_ssrf_cached(
    url: &Url,
    allow_private: bool,
    is_redirect: bool,
    dns_cache: Option<&DnsCache>,
) -> Result<(), String> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!(
            "SSRF blocked: unsupported scheme `{}`",
            url.scheme()
        ));
    }

    let Some(raw_host) = url.host_str() else {
        return Err("SSRF blocked: URL has no host".to_string());
    };
    let host_unbracketed = raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host);
    let port = url.port_or_known_default().unwrap_or(80);

    if let Ok(ip) = host_unbracketed.parse::<IpAddr>() {
        if is_redirect && is_cloud_metadata_ip(ip) {
            return Err(format!("SSRF blocked: redirect to cloud metadata IP {ip}"));
        }
        if !allow_private && is_blocked_private_ip(ip) {
            return Err(format!(
                "SSRF blocked: private/restricted IP {ip} (set allow_private_net: true or NUCAGE_ALLOW_PRIVATE_NET=1 to allow)"
            ));
        }
        return Ok(());
    }

    let domain = raw_host;
    let lower = domain.trim_end_matches('.').to_ascii_lowercase();
    if is_redirect && is_cloud_metadata_host(&lower) {
        return Err(format!(
            "SSRF blocked: redirect to cloud metadata host `{domain}`"
        ));
    }
    if allow_private && !is_redirect {
        return Ok(());
    }
    if !allow_private
        && (lower == "localhost"
            || lower.ends_with(".localhost")
            || is_cloud_metadata_host(&lower))
    {
        return Err(format!(
            "SSRF blocked: restricted host `{domain}` (set allow_private_net: true or NUCAGE_ALLOW_PRIVATE_NET=1 to allow)"
        ));
    }

    // Consult 60s TTL DNS cache on non-redirect lookups (redirects always resolve fresh).
    if !is_redirect {
        if let Some(cache) = dns_cache {
            let cached_addrs = cache.read().ok().and_then(|guard| {
                guard.get(&(lower.clone(), port)).and_then(|(ts, addrs)| {
                    if ts.elapsed() < DNS_CACHE_TTL {
                        Some(addrs.clone())
                    } else {
                        None
                    }
                })
            });
            if let Some(addrs) = cached_addrs {
                validate_resolved_ips(domain, &addrs, allow_private, false)?;
                return Ok(());
            }
        }
    }

    let resolved: Vec<SocketAddr> = tokio::net::lookup_host((domain, port))
        .await
        .map_err(|e| format!("DNS resolution failed for `{domain}`: {e}"))?
        .collect();
    validate_resolved_ips(domain, &resolved, allow_private, is_redirect)?;

    if !is_redirect {
        if let Some(cache) = dns_cache {
            if let Ok(mut guard) = cache.write() {
                if guard.len() >= DNS_CACHE_MAX_ENTRIES {
                    guard.retain(|_, (ts, _)| ts.elapsed() < DNS_CACHE_TTL);
                    if guard.len() >= DNS_CACHE_MAX_ENTRIES {
                        guard.clear();
                    }
                }
                guard.insert((lower, port), (Instant::now(), resolved));
            }
        }
    }
    Ok(())
}

fn validate_resolved_ips(
    domain: &str,
    addrs: &[SocketAddr],
    allow_private: bool,
    is_redirect: bool,
) -> Result<(), String> {
    if addrs.is_empty() {
        return Err(format!("DNS resolution returned no addresses for `{domain}`"));
    }
    for addr in addrs {
        let ip = addr.ip();
        if is_redirect && is_cloud_metadata_ip(ip) {
            return Err(format!(
                "SSRF blocked: redirect target `{domain}` resolved to cloud metadata IP {ip}"
            ));
        }
        if !allow_private && is_blocked_private_ip(ip) {
            return Err(format!(
                "SSRF blocked: `{domain}` resolved to private/restricted IP {ip} (set allow_private_net: true or NUCAGE_ALLOW_PRIVATE_NET=1 to allow)"
            ));
        }
    }
    Ok(())
}

/// Strictly percent-encode a single URL path parameter segment directly into `out`
/// so characters like `/`, `?`, `#`, `%`, spaces, and path traversal sequences
/// (`..`, `.`) can never break out of the intended path segment.
fn push_encoded_path_segment(out: &mut String, value: &str) {
    let encode_dots = value == "." || value == ".." || value.contains("..");
    for &b in value.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric()
            || b == b'-'
            || b == b'_'
            || b == b'~'
            || (b == b'.' && !encode_dots);
        if unreserved {
            out.push(b as char);
        } else {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
}

#[cfg(test)]
fn encode_path_segment(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    push_encoded_path_segment(&mut out, value);
    out
}

fn is_gzip_encoded(headers: &HeaderMap) -> bool {
    headers.get_all(CONTENT_ENCODING).iter().any(|v| {
        v.to_str()
            .ok()
            .map(|s| {
                s.split(',').any(|part| {
                    let p = part.trim();
                    p.eq_ignore_ascii_case("gzip") || p.eq_ignore_ascii_case("x-gzip")
                })
            })
            .unwrap_or(false)
    })
}

fn decompress_gzip_bounded(compressed: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
    if compressed.is_empty() {
        return Ok(Vec::new());
    }
    let decoder = GzDecoder::new(compressed);
    let cap = compressed
        .len()
        .saturating_mul(2)
        .min(max_bytes)
        .min(8 * 1024 * 1024);
    let mut out = Vec::with_capacity(cap);
    let limit = (max_bytes as u64).saturating_add(1);
    decoder
        .take(limit)
        .read_to_end(&mut out)
        .map_err(|e| format!("decompressing gzip HTTP response body: {e}"))?;
    if out.len() > max_bytes {
        return Err(format!(
            "HTTP response exceeded max size ({max_bytes} bytes)"
        ));
    }
    Ok(out)
}

async fn read_response_bounded(
    resp: &mut reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    let gzip = is_gzip_encoded(resp.headers());
    if let Some(len) = resp.content_length() {
        if len > max_bytes as u64 {
            return Err(format!(
                "HTTP response declared Content-Length {len} exceeding max size ({max_bytes} bytes)"
            ));
        }
    }
    let cap = resp
        .content_length()
        .map(|n| (n as usize).min(max_bytes).min(8 * 1024 * 1024))
        .unwrap_or(0);
    let mut buf = Vec::with_capacity(cap);
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| format!("reading HTTP response body: {e}"))?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!(
                "HTTP response exceeded max size ({max_bytes} bytes)"
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    if gzip {
        return decompress_gzip_bounded(&buf, max_bytes);
    }
    Ok(buf)
}

async fn read_error_snippet(resp: &mut reqwest::Response, limit: usize) -> String {
    let gzip = is_gzip_encoded(resp.headers());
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
    let text_bytes = if gzip && !buf.is_empty() {
        let mut decoded = Vec::new();
        if GzDecoder::new(buf.as_slice())
            .take(limit as u64)
            .read_to_end(&mut decoded)
            .is_ok()
        {
            decoded
        } else {
            buf
        }
    } else {
        buf
    };
    String::from_utf8_lossy(&text_bytes)
        .trim()
        .chars()
        .take(512)
        .collect()
}

fn format_duration(d: Duration) -> String {
    let ms = d.as_millis();
    if ms >= 1000 && ms % 1000 == 0 {
        format!("{}s", ms / 1000)
    } else {
        format!("{ms}ms")
    }
}

// ---------------------------------------------------------------------------
// OpenAPI $ref resolution & schema normalization (memoized)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CompileCache<'a> {
    pointers: HashMap<String, Option<&'a Value>>,
    normalized_refs: HashMap<String, Value>,
    response_returns: HashMap<String, Option<String>>,
}

impl<'a> CompileCache<'a> {
    fn resolve_pointer(&mut self, root: &'a Value, pointer: &str) -> Option<&'a Value> {
        if let Some(&cached) = self.pointers.get(pointer) {
            return cached;
        }
        let resolved = resolve_json_pointer(root, pointer);
        self.pointers.insert(pointer.to_string(), resolved);
        resolved
    }
}

fn resolve_json_pointer<'a>(root: &'a Value, pointer: &str) -> Option<&'a Value> {
    let rest = pointer.strip_prefix("#/")?;
    let mut cur = root;
    for raw_seg in rest.split('/') {
        let seg = unescape_json_pointer(raw_seg);
        cur = match cur {
            Value::Object(map) => map.get(seg.as_ref())?,
            Value::Array(arr) => arr.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn unescape_json_pointer(segment: &str) -> Cow<'_, str> {
    if !segment.contains('~') {
        return Cow::Borrowed(segment);
    }
    // RFC 6901: replace ~1 before ~0 so ~01 becomes ~1.
    Cow::Owned(segment.replace("~1", "/").replace("~0", "~"))
}

/// Follow local `#/...` `$ref` chains with strict depth, cycle guards, and pointer memoization.
fn resolve_ref<'a>(
    root: &'a Value,
    mut node: &'a Value,
    depth: usize,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'a>,
) -> Option<&'a Value> {
    let mut cur_depth = depth;
    let start_len = visited.len();

    while let Some(ptr) = node.get("$ref").and_then(Value::as_str) {
        if cur_depth >= MAX_REF_DEPTH || visited.iter().any(|v| v == ptr) {
            visited.truncate(start_len);
            return None;
        }
        visited.push(ptr.to_string());
        cur_depth += 1;
        match cache.resolve_pointer(root, ptr) {
            Some(target) => node = target,
            None => {
                visited.truncate(start_len);
                return None;
            }
        }
    }

    visited.truncate(start_len);
    Some(node)
}

/// Normalize a schema one logical level deep: follow `$ref`, unwrap nullable `anyOf`/`oneOf`,
/// and merge `allOf` objects cleanly with cycle/depth guards and `$ref` memoization.
/// Returns `Cow::Borrowed` whenever no structural rewrite is needed (zero cloning!).
fn normalize_schema<'root, 'node>(
    root: &'root Value,
    schema: &'node Value,
    depth: usize,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'root>,
    hit_cycle: &mut bool,
) -> Cow<'node, Value>
where
    'root: 'node,
{
    if depth >= MAX_REF_DEPTH {
        *hit_cycle = true;
        return Cow::Owned(Value::Object(Map::new()));
    }

    // Fast path: top-level `$ref` lookup in memoized normalized schema cache.
    if let Some(first_ptr) = schema.get("$ref").and_then(Value::as_str) {
        if let Some(cached) = cache.normalized_refs.get(first_ptr) {
            return Cow::Owned(cached.clone());
        }
        if visited.iter().any(|v| v == first_ptr) {
            *hit_cycle = true;
            return Cow::Owned(Value::Object(Map::new()));
        }

        let start_len = visited.len();
        let mut cur = schema;
        let mut cur_depth = depth;
        let mut local_cycle = false;

        while let Some(ptr) = cur.get("$ref").and_then(Value::as_str) {
            if cur_depth >= MAX_REF_DEPTH || visited.iter().any(|v| v == ptr) {
                visited.truncate(start_len);
                *hit_cycle = true;
                return Cow::Owned(Value::Object(Map::new()));
            }
            visited.push(ptr.to_string());
            cur_depth += 1;
            match cache.resolve_pointer(root, ptr) {
                Some(target) => cur = target,
                None => {
                    visited.truncate(start_len);
                    return Cow::Owned(Value::Object(Map::new()));
                }
            }
        }

        let result = normalize_resolved_schema(root, cur, cur_depth, visited, cache, &mut local_cycle);
        visited.truncate(start_len);
        if local_cycle {
            *hit_cycle = true;
        } else if matches!(result, Cow::Owned(_)) {
            cache
                .normalized_refs
                .insert(first_ptr.to_string(), result.as_ref().clone());
        }
        return result;
    }

    normalize_resolved_schema(root, schema, depth, visited, cache, hit_cycle)
}

fn normalize_resolved_schema<'root, 'node>(
    root: &'root Value,
    cur: &'node Value,
    depth: usize,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'root>,
    hit_cycle: &mut bool,
) -> Cow<'node, Value>
where
    'root: 'node,
{
    let Some(obj) = cur.as_object() else {
        return Cow::Borrowed(cur);
    };

    // Unwrap nullable anyOf / oneOf (e.g. OpenAPI 3.1 `anyOf: [{type: "string"}, {type: "null"}]`).
    for combinator in ["anyOf", "oneOf"] {
        if let Some(variants) = obj.get(combinator).and_then(Value::as_array) {
            let non_null: Vec<&Value> = variants
                .iter()
                .filter(|v| !is_null_schema(root, v, depth + 1, visited, cache))
                .collect();
            if non_null.len() == 1 {
                let mut unwrapped =
                    normalize_schema(root, non_null[0], depth + 1, visited, cache, hit_cycle)
                        .into_owned();
                if let Some(uobj) = unwrapped.as_object_mut() {
                    for meta_key in ["description", "default", "example", "enum"] {
                        if !uobj.contains_key(meta_key) {
                            if let Some(val) = obj.get(meta_key) {
                                uobj.insert(meta_key.to_string(), val.clone());
                            }
                        }
                    }
                }
                return Cow::Owned(unwrapped);
            }
        }
    }

    // Merge `allOf` sub-schemas cleanly.
    if let Some(parts) = obj.get("allOf").and_then(Value::as_array) {
        let mut merged = Map::new();
        let mut merged_props = Map::new();
        let mut merged_req: Vec<Value> = Vec::new();
        let mut seen_req: HashSet<String> = HashSet::new();

        for part in parts {
            let norm = normalize_schema(root, part, depth + 1, visited, cache, hit_cycle);
            if let Some(pobj) = norm.as_object() {
                merge_schema_object(
                    &mut merged,
                    &mut merged_props,
                    &mut merged_req,
                    &mut seen_req,
                    pobj,
                );
            }
        }
        // Apply sibling fields on the outer schema itself.
        merge_schema_object(
            &mut merged,
            &mut merged_props,
            &mut merged_req,
            &mut seen_req,
            obj,
        );
        merged.remove("allOf");
        if !merged_props.is_empty() {
            merged.insert("properties".to_string(), Value::Object(merged_props));
            merged
                .entry("type".to_string())
                .or_insert_with(|| Value::String("object".to_string()));
        }
        if !merged_req.is_empty() {
            merged.insert("required".to_string(), Value::Array(merged_req));
        }
        return Cow::Owned(Value::Object(merged));
    }

    Cow::Borrowed(cur)
}

fn merge_schema_object(
    merged: &mut Map<String, Value>,
    merged_props: &mut Map<String, Value>,
    merged_req: &mut Vec<Value>,
    seen_req: &mut HashSet<String>,
    src: &Map<String, Value>,
) {
    for (k, v) in src {
        match k.as_str() {
            "allOf" | "$ref" => {}
            "properties" => {
                if let Some(props) = v.as_object() {
                    for (pk, pv) in props {
                        merged_props.insert(pk.clone(), pv.clone());
                    }
                }
            }
            "required" => {
                if let Some(req) = v.as_array() {
                    for item in req {
                        if let Some(s) = item.as_str() {
                            if seen_req.insert(s.to_string()) {
                                merged_req.push(Value::String(s.to_string()));
                            }
                        }
                    }
                }
            }
            _ => {
                merged.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }
}

fn is_null_schema<'root, 'node>(
    root: &'root Value,
    schema: &'node Value,
    depth: usize,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'root>,
) -> bool
where
    'root: 'node,
{
    let mut cur = schema;
    let mut d = depth;
    let start_len = visited.len();
    while let Some(ptr) = cur.get("$ref").and_then(Value::as_str) {
        if d >= MAX_REF_DEPTH || visited.iter().any(|v| v == ptr) {
            visited.truncate(start_len);
            return false;
        }
        visited.push(ptr.to_string());
        d += 1;
        match cache.resolve_pointer(root, ptr) {
            Some(target) => cur = target,
            None => {
                visited.truncate(start_len);
                return false;
            }
        }
    }
    visited.truncate(start_len);
    matches!(cur.get("type").and_then(Value::as_str), Some("null"))
}

// ---------------------------------------------------------------------------
// Operation -> ToolDef compilation
// ---------------------------------------------------------------------------

fn compile_path_parts(path_template: &str, path_params: &[BoundParam]) -> Vec<PathPart> {
    let normalized: Cow<'_, str> = if path_template.starts_with('/') {
        Cow::Borrowed(path_template)
    } else {
        Cow::Owned(format!("/{path_template}"))
    };

    let mut parts: Vec<PathPart> = Vec::with_capacity(path_params.len() * 2 + 1);
    let mut literal_buf = String::new();
    let mut rest = normalized.as_ref();

    while let Some(open) = rest.find('{') {
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find('}') else {
            break;
        };
        let placeholder = &after_open[..close];
        if let Some(param) = path_params.iter().find(|p| p.raw_name == placeholder) {
            literal_buf.push_str(&rest[..open]);
            if !literal_buf.is_empty() {
                parts.push(PathPart::Literal(std::mem::take(&mut literal_buf)));
            }
            parts.push(PathPart::Param {
                raw_name: param.raw_name.clone(),
                arg_name: param.arg_name.clone(),
            });
            rest = &after_open[close + 1..];
        } else {
            literal_buf.push_str(&rest[..open + 1 + close + 1]);
            rest = &after_open[close + 1..];
        }
    }

    literal_buf.push_str(rest);
    if !literal_buf.is_empty() {
        parts.push(PathPart::Literal(literal_buf));
    }
    parts
}

fn compile_operations(
    server_cmd: &str,
    root: &Value,
    config: &OpenApiConfig,
) -> Result<(Vec<ToolDef>, Vec<CompiledRoute>)> {
    let Some(paths) = root.get("paths").and_then(Value::as_object) else {
        bail!("OpenAPI spec `paths` must be an object");
    };

    let allowed_methods = build_allowed_methods(config);
    let include_tags: Vec<String> = config
        .include_tags
        .iter()
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty())
        .collect();
    let include_paths: Vec<&str> = config
        .include_paths
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect();

    let server_ident = sanitize_ident(server_cmd);
    let mut tools = Vec::with_capacity(paths.len() * 2);
    let mut routes = Vec::with_capacity(paths.len() * 2);
    let mut used_kebab: HashSet<String> = HashSet::with_capacity(paths.len() * 2);
    let mut used_ops: HashSet<String> = HashSet::with_capacity(paths.len() * 2);
    let mut visited: Vec<String> = Vec::with_capacity(MAX_REF_DEPTH);
    let mut cache = CompileCache::default();

    for (path_template, raw_path_item) in paths {
        if !include_paths.is_empty() && !matches_any_path(path_template, &include_paths) {
            continue;
        }

        let Some(path_item) = resolve_ref(root, raw_path_item, 0, &mut visited, &mut cache) else {
            continue;
        };
        let Some(path_obj) = path_item.as_object() else {
            continue;
        };

        let path_level_params =
            collect_parameters(root, path_obj.get("parameters"), &mut visited, &mut cache);

        for method_str in HTTP_METHODS {
            let Some(op_val) = path_obj.get(method_str) else {
                continue;
            };
            let Some(op_obj) = op_val.as_object() else {
                continue;
            };

            let method_upper = method_str.to_ascii_uppercase();
            if !allowed_methods.contains(method_upper.as_str()) {
                continue;
            }

            let op_tags: Vec<String> = op_obj
                .get("tags")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();

            if !include_tags.is_empty()
                && !op_tags
                    .iter()
                    .any(|t| include_tags.contains(&t.to_ascii_lowercase()))
            {
                continue;
            }

            let op_id = op_obj.get("operationId").and_then(Value::as_str);
            let base_kebab = derive_kebab_op(server_cmd, method_str, path_template, op_id);
            let unique_kebab = deduplicate_name(&base_kebab, &mut used_kebab);

            let base_op = format!("{}_{}", server_ident, unique_kebab.replace('-', "_"));
            let op_key = deduplicate_name(&base_op, &mut used_ops);
            let command = format!("{server_cmd} {unique_kebab}");

            // Validate HTTP method eagerly during compilation.
            let _ = Method::from_bytes(method_upper.as_bytes())
                .with_context(|| format!("invalid HTTP method `{method_upper}`"))?;
            let mutating = !matches!(method_upper.as_str(), "GET" | "HEAD");

            // Merge path-level and operation-level parameters without cloning Vec or Strings.
            let op_level_params =
                collect_parameters(root, op_obj.get("parameters"), &mut visited, &mut cache);
            let merged_params = merge_parameters(&path_level_params, &op_level_params);

            let mut tool_params = Vec::with_capacity(merged_params.len());
            let mut used_flags: HashSet<String> = HashSet::with_capacity(merged_params.len() + 2);
            used_flags.insert("help".to_string());

            let mut path_params = Vec::new();
            let mut query_params = Vec::new();
            let mut header_params = Vec::new();

            for param_val in merged_params {
                let Some(pobj) = param_val.as_object() else {
                    continue;
                };
                let Some(raw_name) = pobj.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let Some(location) = pobj.get("in").and_then(Value::as_str) else {
                    continue;
                };
                if !matches!(location, "path" | "query" | "header") {
                    continue;
                }
                if location == "header" && is_sensitive_header_name(raw_name) {
                    continue;
                }

                let required = location == "path"
                    || pobj
                        .get("required")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                let explode = pobj
                    .get("explode")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);

                let mut hit_cycle = false;
                let schema = pobj
                    .get("schema")
                    .map(|s| normalize_schema(root, s, 0, &mut visited, &mut cache, &mut hit_cycle))
                    .unwrap_or_else(|| Cow::Owned(Value::Object(Map::new())));

                let kind = schema_to_param_kind(&schema);
                let desc = extract_param_desc(pobj, &schema, location);

                let flag_base = to_kebab_case(raw_name);
                let flag_name = allocate_flag_name(&flag_base, location, &mut used_flags);
                let arg_name = flag_name.clone();

                let raw_schema_compact = compact_param_schema(&schema);
                tool_params.push(ToolParam {
                    name: flag_name,
                    kind,
                    required,
                    desc,
                    arg_name: arg_name.clone(),
                    raw_schema: Some(raw_schema_compact),
                });

                let bound = BoundParam {
                    raw_name: raw_name.to_string(),
                    arg_name,
                    required,
                    explode,
                };
                match location {
                    "path" => path_params.push(bound),
                    "query" => query_params.push(bound),
                    "header" => header_params.push(bound),
                    _ => {}
                }
            }

            // Ensure any `{param}` in `path_template` missing from `parameters` still has a flag.
            for placeholder in extract_path_placeholders(path_template) {
                if !path_params.iter().any(|p| p.raw_name == placeholder) {
                    let flag_base = to_kebab_case(&placeholder);
                    let flag_name = allocate_flag_name(&flag_base, "path", &mut used_flags);
                    let arg_name = flag_name.clone();
                    tool_params.push(ToolParam {
                        name: flag_name,
                        kind: "string".to_string(),
                        required: true,
                        desc: format!("Path parameter `{placeholder}`."),
                        arg_name: arg_name.clone(),
                        raw_schema: None,
                    });
                    path_params.push(BoundParam {
                        raw_name: placeholder,
                        arg_name,
                        required: true,
                        explode: true,
                    });
                }
            }

            let path_parts = compile_path_parts(path_template, &path_params);

            // Compile JSON requestBody (flat flags for <= 6 non-colliding object props + `--body`).
            let compiled_body = compile_request_body(
                root,
                op_obj.get("requestBody"),
                &mut used_flags,
                &mut tool_params,
                &mut visited,
                &mut cache,
            );

            // Build concise description + auto-extracted return fields.
            let mut description = build_operation_description(op_obj, &method_upper, path_template);
            if let Some(return_summary) = extract_response_return_fields(
                root,
                op_obj.get("responses"),
                &mut visited,
                &mut cache,
            ) {
                if !description.contains("Returns:") {
                    if !description.ends_with('.') {
                        description.push('.');
                    }
                    description.push(' ');
                    description.push_str(&return_summary);
                }
            }

            let example = build_example(&command, &tool_params);
            let (has_paginate_flag, has_max_pages_flag) =
                append_pagination_tool_params(&method_upper, &mut used_flags, &mut tool_params);
            let aliases = build_aliases(
                server_cmd,
                &unique_kebab,
                op_id,
                method_str,
                &op_tags,
                path_template,
            );

            tools.push(ToolDef {
                op: op_key.clone(),
                command,
                description,
                params: tool_params,
                example,
                aliases,
                mutating,
            });

            routes.push(CompiledRoute {
                op: op_key,
                method: method_upper,
                path_parts,
                path_template_len: path_template.len() + 1,
                query_params,
                header_params,
                body: compiled_body,
                has_paginate_flag,
                has_max_pages_flag,
            });
        }
    }

    Ok((tools, routes))
}

fn append_pagination_tool_params(
    method_upper: &str,
    used_flags: &mut HashSet<String>,
    tool_params: &mut Vec<ToolParam>,
) -> (bool, bool) {
    if method_upper != "GET" {
        return (false, false);
    }
    let has_paginate = if used_flags.insert("paginate".to_string()) {
        tool_params.push(ToolParam {
            name: "paginate".to_string(),
            kind: "bool".to_string(),
            required: false,
            desc: "Follow Link/cursor pagination automatically (default: false).".to_string(),
            arg_name: "paginate".to_string(),
            raw_schema: Some(serde_json::json!({ "type": "boolean", "default": false })),
        });
        true
    } else {
        false
    };
    let has_max_pages = if used_flags.insert("max-pages".to_string()) {
        tool_params.push(ToolParam {
            name: "max-pages".to_string(),
            kind: "int".to_string(),
            required: false,
            desc: "Maximum pages to fetch when --paginate is true (default: 5, max: 20)."
                .to_string(),
            arg_name: "max-pages".to_string(),
            raw_schema: Some(serde_json::json!({ "type": "integer", "default": 5 })),
        });
        true
    } else {
        false
    };
    (has_paginate, has_max_pages)
}

fn build_allowed_methods(config: &OpenApiConfig) -> HashSet<String> {
    build_allowed_methods_from(config.read_only, &config.allow_methods)
}

fn build_allowed_methods_from(read_only: bool, allow_methods: &[String]) -> HashSet<String> {
    if !allow_methods.is_empty() {
        return allow_methods
            .iter()
            .map(|m| m.trim().to_ascii_uppercase())
            .filter(|m| !m.is_empty())
            .collect();
    }
    if read_only {
        ["GET", "HEAD"].into_iter().map(str::to_string).collect()
    } else {
        HTTP_METHODS
            .iter()
            .map(|m| m.to_ascii_uppercase())
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Lightweight `"type": "rest"` endpoint shorthand compilation
// ---------------------------------------------------------------------------

struct ParsedRestPathParam {
    raw_name: String,
    kind: String,
}

struct ParsedRestQueryParam {
    raw_name: String,
    kind: String,
    required: bool,
}

struct ParsedRestEndpoint {
    method: String,
    path_template: String,
    path_params: Vec<ParsedRestPathParam>,
    query_params: Vec<ParsedRestQueryParam>,
}

fn parse_rest_param_type(raw_type: &str) -> Result<String> {
    match raw_type.trim().to_ascii_lowercase().as_str() {
        "" | "string" | "str" => Ok("string".to_string()),
        "int" | "integer" => Ok("int".to_string()),
        "float" | "number" => Ok("float".to_string()),
        "bool" | "boolean" => Ok("bool".to_string()),
        "any" | "json" | "array" | "object" => Ok("any".to_string()),
        other => bail!("unsupported REST parameter type `{other}` (expected string, int, float, bool, or any)"),
    }
}

fn parse_rest_endpoint_spec(raw: &str) -> Result<ParsedRestEndpoint> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("REST endpoint spec is empty");
    }

    let (method_upper, target) = match trimmed.split_once(char::is_whitespace) {
        Some((m, rest)) => (m.trim().to_ascii_uppercase(), rest.trim()),
        None if trimmed.starts_with('/') => ("GET".to_string(), trimmed),
        None => bail!("invalid REST endpoint spec `{raw}` (expected `<METHOD> /path[?query]`)"),
    };

    if !HTTP_METHODS
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(&method_upper))
    {
        bail!("unsupported HTTP method `{method_upper}` in REST endpoint spec `{raw}`");
    }
    let _ = Method::from_bytes(method_upper.as_bytes())
        .with_context(|| format!("invalid HTTP method `{method_upper}`"))?;

    if target.is_empty() {
        bail!("missing path in REST endpoint spec `{raw}`");
    }

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p.trim(), Some(q.trim())),
        None => (target, None),
    };
    if raw_path.is_empty() || !raw_path.starts_with('/') {
        bail!("REST endpoint path `{raw_path}` must start with `/`");
    }

    // Parse `{param}` or `{param:type}` placeholders and normalize to `{param}` in `path_template`.
    let mut normalized_path = String::with_capacity(raw_path.len());
    let mut path_params: Vec<ParsedRestPathParam> = Vec::new();
    let mut rest = raw_path;
    while let Some(open) = rest.find('{') {
        normalized_path.push_str(&rest[..open]);
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find('}') else {
            bail!("unclosed `{{` in REST endpoint path `{raw_path}`");
        };
        let inner = after_open[..close].trim();
        if inner.is_empty() {
            bail!("empty path parameter `{{}}` in REST endpoint path `{raw_path}`");
        }
        let (name_part, type_part) = match inner.split_once(':') {
            Some((n, t)) => (n.trim().trim_end_matches('!'), t.trim().trim_end_matches('!')),
            None => (inner.trim_end_matches('!'), ""),
        };
        if name_part.is_empty() || name_part.chars().any(char::is_whitespace) {
            bail!("invalid path parameter `{inner}` in REST endpoint path `{raw_path}`");
        }
        let kind = parse_rest_param_type(type_part)?;
        normalized_path.push('{');
        normalized_path.push_str(name_part);
        normalized_path.push('}');
        if !path_params.iter().any(|p| p.raw_name == name_part) {
            path_params.push(ParsedRestPathParam {
                raw_name: name_part.to_string(),
                kind,
            });
        }
        rest = &after_open[close + 1..];
    }
    normalized_path.push_str(rest);

    let mut query_params: Vec<ParsedRestQueryParam> = Vec::new();
    if let Some(qs) = raw_query {
        if !qs.is_empty() {
            for seg in qs.split('&') {
                let token = seg.trim();
                if token.is_empty() {
                    continue;
                }
                let mut required = false;
                let (name_raw, type_raw) = match token.split_once(':') {
                    Some((lhs, rhs)) => {
                        let lhs_t = lhs.trim();
                        let rhs_t = rhs.trim();
                        let lhs_clean = if let Some(s) = lhs_t.strip_suffix('!') {
                            required = true;
                            s.trim()
                        } else {
                            lhs_t
                        };
                        let rhs_clean = if let Some(s) = rhs_t.strip_suffix('!') {
                            required = true;
                            s.trim()
                        } else {
                            rhs_t
                        };
                        (lhs_clean, rhs_clean)
                    }
                    None => {
                        if let Some(s) = token.strip_suffix('!') {
                            required = true;
                            (s.trim(), "")
                        } else {
                            (token, "")
                        }
                    }
                };
                if name_raw.is_empty() || name_raw.chars().any(char::is_whitespace) {
                    bail!("invalid query parameter `{token}` in REST endpoint spec `{raw}`");
                }
                let kind = parse_rest_param_type(type_raw)?;
                if !query_params.iter().any(|q| q.raw_name == name_raw) {
                    query_params.push(ParsedRestQueryParam {
                        raw_name: name_raw.to_string(),
                        kind,
                        required,
                    });
                }
            }
        }
    }

    Ok(ParsedRestEndpoint {
        method: method_upper,
        path_template: normalized_path,
        path_params,
        query_params,
    })
}

fn compile_rest_endpoints(
    server_cmd: &str,
    config: &RestConfig,
) -> Result<(Vec<ToolDef>, Vec<CompiledRoute>)> {
    let allowed_methods = build_allowed_methods_from(config.read_only, &config.allow_methods);
    let server_ident = sanitize_ident(server_cmd);

    let mut tools = Vec::with_capacity(config.endpoints.len());
    let mut routes = Vec::with_capacity(config.endpoints.len());
    let mut used_kebab: HashSet<String> = HashSet::with_capacity(config.endpoints.len());
    let mut used_ops: HashSet<String> = HashSet::with_capacity(config.endpoints.len());

    for (ep_name, raw_spec) in &config.endpoints {
        let parsed = parse_rest_endpoint_spec(raw_spec)
            .with_context(|| format!("parsing REST endpoint `{ep_name}`"))?;
        if !allowed_methods.contains(parsed.method.as_str()) {
            continue;
        }

        let base_kebab = {
            let k = to_kebab_case(ep_name);
            if k.is_empty() {
                parsed.method.to_ascii_lowercase()
            } else {
                k
            }
        };
        let unique_kebab = deduplicate_name(&base_kebab, &mut used_kebab);
        let base_op = format!("{}_{}", server_ident, unique_kebab.replace('-', "_"));
        let op_key = deduplicate_name(&base_op, &mut used_ops);
        let command = format!("{server_cmd} {unique_kebab}");
        let mutating = !matches!(parsed.method.as_str(), "GET" | "HEAD");

        let mut tool_params =
            Vec::with_capacity(parsed.path_params.len() + parsed.query_params.len() + 1);
        let mut used_flags: HashSet<String> =
            HashSet::with_capacity(parsed.path_params.len() + parsed.query_params.len() + 2);
        used_flags.insert("help".to_string());

        let mut bound_path = Vec::with_capacity(parsed.path_params.len());
        for pp in &parsed.path_params {
            let flag_base = to_kebab_case(&pp.raw_name);
            let flag_name = allocate_flag_name(&flag_base, "path", &mut used_flags);
            let arg_name = flag_name.clone();
            tool_params.push(ToolParam {
                name: flag_name,
                kind: pp.kind.clone(),
                required: true,
                desc: format!("Path parameter `{}`.", pp.raw_name),
                arg_name: arg_name.clone(),
                raw_schema: None,
            });
            bound_path.push(BoundParam {
                raw_name: pp.raw_name.clone(),
                arg_name,
                required: true,
                explode: true,
            });
        }

        let mut bound_query = Vec::with_capacity(parsed.query_params.len());
        for qp in &parsed.query_params {
            let flag_base = to_kebab_case(&qp.raw_name);
            let flag_name = allocate_flag_name(&flag_base, "query", &mut used_flags);
            let arg_name = flag_name.clone();
            tool_params.push(ToolParam {
                name: flag_name,
                kind: qp.kind.clone(),
                required: qp.required,
                desc: format!("Query parameter `{}`.", qp.raw_name),
                arg_name: arg_name.clone(),
                raw_schema: None,
            });
            bound_query.push(BoundParam {
                raw_name: qp.raw_name.clone(),
                arg_name,
                required: qp.required,
                explode: true,
            });
        }

        let compiled_body = if matches!(parsed.method.as_str(), "POST" | "PUT" | "PATCH") {
            let body_flag = allocate_flag_name("body", "body", &mut used_flags);
            tool_params.push(ToolParam {
                name: body_flag.clone(),
                kind: "any".to_string(),
                required: false,
                desc: "JSON request body.".to_string(),
                arg_name: body_flag.clone(),
                raw_schema: None,
            });
            Some(CompiledBody {
                required: false,
                body_arg_name: body_flag,
                flat_fields: Vec::new(),
            })
        } else {
            None
        };

        let path_parts = compile_path_parts(&parsed.path_template, &bound_path);
        let description = format!("{} {}", parsed.method, parsed.path_template);
        let example = build_example(&command, &tool_params);
        let (has_paginate_flag, has_max_pages_flag) =
            append_pagination_tool_params(&parsed.method, &mut used_flags, &mut tool_params);
        let aliases = build_aliases(
            server_cmd,
            &unique_kebab,
            Some(ep_name),
            &parsed.method.to_ascii_lowercase(),
            &[],
            &parsed.path_template,
        );

        tools.push(ToolDef {
            op: op_key.clone(),
            command,
            description,
            params: tool_params,
            example,
            aliases,
            mutating,
        });

        routes.push(CompiledRoute {
            op: op_key,
            method: parsed.method,
            path_parts,
            path_template_len: parsed.path_template.len() + 1,
            query_params: bound_query,
            header_params: Vec::new(),
            body: compiled_body,
            has_paginate_flag,
            has_max_pages_flag,
        });
    }

    Ok((tools, routes))
}

// ---------------------------------------------------------------------------
// OpenAPI & REST spec validation (`nucage tools --validate`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct ValidationIssue {
    pub severity: String,
    pub server: String,
    pub location: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FlagMapping {
    pub server: String,
    pub command: String,
    pub param: String,
    pub flag: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SpecValidationReport {
    pub valid: bool,
    pub servers_checked: usize,
    pub total_tools: usize,
    pub filtered_write_ops: usize,
    pub camel_case_flags: Vec<FlagMapping>,
    pub issues: Vec<ValidationIssue>,
}

impl SpecValidationReport {
    pub fn empty() -> Self {
        Self {
            valid: true,
            servers_checked: 0,
            total_tools: 0,
            filtered_write_ops: 0,
            camel_case_flags: Vec::new(),
            issues: Vec::new(),
        }
    }

    pub fn merge(&mut self, other: SpecValidationReport) {
        self.valid = self.valid && other.valid;
        self.servers_checked += other.servers_checked;
        self.total_tools += other.total_tools;
        self.filtered_write_ops += other.filtered_write_ops;
        self.camel_case_flags.extend(other.camel_case_flags);
        self.issues.extend(other.issues);
    }

    pub(crate) fn push_issue(
        &mut self,
        severity: &str,
        server: &str,
        location: impl Into<String>,
        message: impl Into<String>,
        suggestion: Option<String>,
    ) {
        if severity == "error" {
            self.valid = false;
        }
        self.issues.push(ValidationIssue {
            severity: severity.to_string(),
            server: server.to_string(),
            location: location.into(),
            message: message.into(),
            suggestion,
        });
    }
}

/// Inspect an OpenAPI 3.0/3.1 configuration and spec document, returning structured
/// issues, filtered write-op counts, and camelCase -> `--kebab-case` flag mappings.
pub fn validate_openapi_spec(
    server_name: &str,
    config: &OpenApiConfig,
    max_bytes: usize,
) -> SpecValidationReport {
    let mut report = SpecValidationReport::empty();
    report.servers_checked = 1;

    let server_cmd = sanitize_server_name(server_name);
    let (resolved_headers, secrets) = interpolate_env_headers(&config.headers);
    let static_headers = match compile_static_headers(&resolved_headers) {
        Ok(h) => h,
        Err(e) => {
            report.push_issue(
                "error",
                server_name,
                "headers",
                redact_secrets(&format!("{e:#}"), &secrets),
                Some("Check static header names and values in your upstream config.".to_string()),
            );
            Vec::new()
        }
    };

    let trimmed_spec = config.spec.trim();
    if trimmed_spec.is_empty() {
        report.push_issue(
            "error",
            server_name,
            "spec",
            "OpenAPI spec path or URL is empty",
            Some("Provide a local OpenAPI file path or http(s):// URL.".to_string()),
        );
        return report;
    }

    let (raw_bytes, spec_url) = if is_remote_spec(trimmed_spec) {
        let allow_private = effective_allow_private_net(config.allow_private_net);
        let timeout = effective_timeout(Duration::from_secs(15), config.timeout_ms);
        let fetch_res = (|| -> Result<(Vec<u8>, Option<Url>)> {
            let client = build_http_client(timeout)?;
            let runtime = shared_http_runtime().map_err(|e| anyhow!("{e}"))?;
            let spec_owned = trimmed_spec.to_string();
            let headers_owned = static_headers.clone();
            let secrets_owned = secrets.clone();
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let handle = runtime.spawn(async move {
                let res = load_spec_bytes(
                    Some(&client),
                    &spec_owned,
                    &headers_owned,
                    &secrets_owned,
                    allow_private,
                    timeout,
                    max_bytes,
                )
                .await;
                let _ = tx.send(res);
            });
            match rx.recv_timeout(timeout.saturating_add(Duration::from_millis(500))) {
                Ok(res) => res,
                Err(_) => {
                    handle.abort();
                    bail!(
                        "fetching OpenAPI spec `{trimmed_spec}` timed out after {}",
                        format_duration(timeout)
                    )
                }
            }
        })();
        match fetch_res {
            Ok(pair) => pair,
            Err(e) => {
                report.push_issue(
                    "error",
                    server_name,
                    "spec",
                    redact_secrets(&format!("{e:#}"), &secrets),
                    None,
                );
                return report;
            }
        }
    } else {
        match read_local_spec_bytes(Path::new(trimmed_spec), None, max_bytes) {
            Ok(bytes) => (bytes, None),
            Err(e) => {
                report.push_issue(
                    "error",
                    server_name,
                    "spec",
                    format!("{e:#}"),
                    Some("Verify the OpenAPI file path exists and is readable.".to_string()),
                );
                return report;
            }
        }
    };

    let root = match parse_spec_document(&raw_bytes) {
        Ok(v) => v,
        Err(e) => {
            report.push_issue(
                "error",
                server_name,
                "spec",
                format!("Failed to parse OpenAPI JSON/YAML: {e:#}"),
                None,
            );
            return report;
        }
    };

    if let Err(e) = validate_openapi_root(&root) {
        report.push_issue("error", server_name, "root", format!("{e:#}"), None);
        return report;
    }

    match resolve_base_url(&root, config.base_url.as_deref(), spec_url.as_ref()) {
        Ok(base) => {
            if let Err(e) = validate_base_url_scheme(&base) {
                report.push_issue(
                    "error",
                    server_name,
                    "servers",
                    format!("{e:#}"),
                    Some("Use an http:// or https:// base URL.".to_string()),
                );
            }
        }
        Err(e) => {
            report.push_issue(
                "error",
                server_name,
                "servers",
                format!("{e:#}"),
                Some(
                    "Add a valid http(s):// entry to `servers[0].url` or set `base_url` in config."
                        .to_string(),
                ),
            );
        }
    }

    let Some(paths) = root.get("paths").and_then(Value::as_object) else {
        report.push_issue(
            "error",
            server_name,
            "paths",
            "OpenAPI spec `paths` must be an object",
            None,
        );
        return report;
    };

    let allowed_methods = build_allowed_methods(config);
    let include_tags: Vec<String> = config
        .include_tags
        .iter()
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty())
        .collect();
    let include_paths: Vec<&str> = config
        .include_paths
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect();

    let mut used_kebab: HashSet<String> = HashSet::with_capacity(paths.len() * 2);
    let mut visited: Vec<String> = Vec::with_capacity(MAX_REF_DEPTH);
    let mut cache = CompileCache::default();

    for (path_template, raw_path_item) in paths {
        if !include_paths.is_empty() && !matches_any_path(path_template, &include_paths) {
            continue;
        }
        let Some(path_item) = resolve_ref(&root, raw_path_item, 0, &mut visited, &mut cache) else {
            continue;
        };
        let Some(path_obj) = path_item.as_object() else {
            continue;
        };
        let path_level_params =
            collect_parameters(&root, path_obj.get("parameters"), &mut visited, &mut cache);

        for method_str in HTTP_METHODS {
            let Some(op_obj) = path_obj.get(method_str).and_then(Value::as_object) else {
                continue;
            };
            let method_upper = method_str.to_ascii_uppercase();

            let op_tags: Vec<String> = op_obj
                .get("tags")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            if !include_tags.is_empty()
                && !op_tags
                    .iter()
                    .any(|t| include_tags.contains(&t.to_ascii_lowercase()))
            {
                continue;
            }

            if !allowed_methods.contains(method_upper.as_str()) {
                if !matches!(method_upper.as_str(), "GET" | "HEAD") {
                    report.filtered_write_ops += 1;
                }
                continue;
            }

            report.total_tools += 1;
            let op_loc = format!("{method_upper} {path_template}");
            let op_id = op_obj
                .get("operationId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());

            let base_kebab = derive_kebab_op(&server_cmd, method_str, path_template, op_id);
            let is_duplicate = used_kebab.contains(&base_kebab);
            let unique_kebab = deduplicate_name(&base_kebab, &mut used_kebab);
            let command = format!("{server_cmd} {unique_kebab}");

            if op_id.is_none() {
                report.push_issue(
                    "warning",
                    server_name,
                    op_loc.clone(),
                    format!("Operation is missing `operationId`; derived `{command}` from path"),
                    Some("Add a concise `operationId` for cleaner Nushell command names.".to_string()),
                );
            }
            if is_duplicate {
                report.push_issue(
                    "warning",
                    server_name,
                    op_loc.clone(),
                    format!(
                        "Duplicate command `{server_cmd} {base_kebab}` auto-deduplicated to `{command}`"
                    ),
                    Some("Give each operation a unique `operationId`.".to_string()),
                );
            }

            let op_level_params =
                collect_parameters(&root, op_obj.get("parameters"), &mut visited, &mut cache);
            let merged_params = merge_parameters(&path_level_params, &op_level_params);

            let mut used_flags: HashSet<String> = HashSet::with_capacity(merged_params.len() + 2);
            used_flags.insert("help".to_string());
            let mut declared_path_params: HashSet<String> = HashSet::new();

            for param_val in merged_params {
                let Some(pobj) = param_val.as_object() else {
                    continue;
                };
                let Some(raw_name) = pobj.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let Some(location) = pobj.get("in").and_then(Value::as_str) else {
                    continue;
                };
                if !matches!(location, "path" | "query" | "header") {
                    continue;
                }
                if location == "header" && is_sensitive_header_name(raw_name) {
                    continue;
                }
                if location == "path" {
                    declared_path_params.insert(raw_name.to_string());
                }
                let flag_base = to_kebab_case(raw_name);
                let flag_name = allocate_flag_name(&flag_base, location, &mut used_flags);
                if raw_name != flag_name {
                    report.camel_case_flags.push(FlagMapping {
                        server: server_name.to_string(),
                        command: command.clone(),
                        param: raw_name.to_string(),
                        flag: format!("--{flag_name}"),
                    });
                }
            }

            for placeholder in extract_path_placeholders(path_template) {
                if !declared_path_params.contains(&placeholder) {
                    let flag_base = to_kebab_case(&placeholder);
                    let flag_name = allocate_flag_name(&flag_base, "path", &mut used_flags);
                    report.push_issue(
                        "warning",
                        server_name,
                        op_loc.clone(),
                        format!(
                            "Undeclared path parameter `{{{placeholder}}}` in `{path_template}` (auto-synthesized as required --{flag_name})"
                        ),
                        Some(format!(
                            "Declare `name: \"{placeholder}\", in: \"path\", required: true` in parameters."
                        )),
                    );
                    if placeholder != flag_name {
                        report.camel_case_flags.push(FlagMapping {
                            server: server_name.to_string(),
                            command: command.clone(),
                            param: placeholder,
                            flag: format!("--{flag_name}"),
                        });
                    }
                }
            }
        }
    }

    if report.filtered_write_ops > 0 {
        report.push_issue(
            "info",
            server_name,
            "config",
            format!(
                "{} mutating operation(s) filtered out by read-only mode",
                report.filtered_write_ops
            ),
            Some(
                "Pass --allow-writes or set `read_only: false` / `allow_methods` to expose write operations."
                    .to_string(),
            ),
        );
    }

    report
}

/// Inspect a lightweight `"type": "rest"` configuration, returning structured issues,
/// filtered write-op counts, and camelCase -> `--kebab-case` flag mappings.
pub fn validate_rest_config(server_name: &str, config: &RestConfig) -> SpecValidationReport {
    let mut report = SpecValidationReport::empty();
    report.servers_checked = 1;

    let server_cmd = sanitize_server_name(server_name);
    let base_url = config.base_url.trim().trim_end_matches('/');
    if base_url.is_empty() {
        report.push_issue(
            "error",
            server_name,
            "base_url",
            "REST upstream `base_url` is empty",
            Some("Set `base_url` to an http:// or https:// API root.".to_string()),
        );
    } else if let Err(e) = validate_base_url_scheme(base_url) {
        report.push_issue(
            "error",
            server_name,
            "base_url",
            format!("{e:#}"),
            Some("Use an http:// or https:// URL for `base_url`.".to_string()),
        );
    }

    let (resolved_headers, secrets) = interpolate_env_headers(&config.headers);
    if let Err(e) = compile_static_headers(&resolved_headers) {
        report.push_issue(
            "error",
            server_name,
            "headers",
            redact_secrets(&format!("{e:#}"), &secrets),
            Some("Check static header names and values.".to_string()),
        );
    }

    if config.endpoints.is_empty() {
        report.push_issue(
            "warning",
            server_name,
            "endpoints",
            "REST upstream has no endpoints configured",
            Some(
                "Add entries like `\"search\": \"GET /search?query&hitsPerPage:int\"`.".to_string(),
            ),
        );
        return report;
    }

    let allowed_methods = build_allowed_methods_from(config.read_only, &config.allow_methods);
    let mut used_kebab: HashSet<String> = HashSet::with_capacity(config.endpoints.len());

    for (ep_name, raw_spec) in &config.endpoints {
        let parsed = match parse_rest_endpoint_spec(raw_spec) {
            Ok(p) => p,
            Err(e) => {
                report.push_issue(
                    "error",
                    server_name,
                    format!("endpoints.{ep_name}"),
                    format!("{e:#}"),
                    Some(
                        "Use format `<METHOD> /path/{param}?query&limit:int` (add `!` for required query params)."
                            .to_string(),
                    ),
                );
                continue;
            }
        };

        if !allowed_methods.contains(parsed.method.as_str()) {
            if !matches!(parsed.method.as_str(), "GET" | "HEAD") {
                report.filtered_write_ops += 1;
            }
            continue;
        }

        report.total_tools += 1;
        let base_kebab = {
            let k = to_kebab_case(ep_name);
            if k.is_empty() {
                parsed.method.to_ascii_lowercase()
            } else {
                k
            }
        };
        let is_duplicate = used_kebab.contains(&base_kebab);
        let unique_kebab = deduplicate_name(&base_kebab, &mut used_kebab);
        let command = format!("{server_cmd} {unique_kebab}");

        if is_duplicate {
            report.push_issue(
                "warning",
                server_name,
                format!("endpoints.{ep_name}"),
                format!(
                    "Duplicate command `{server_cmd} {base_kebab}` auto-deduplicated to `{command}`"
                ),
                None,
            );
        }

        let mut used_flags: HashSet<String> = HashSet::new();
        used_flags.insert("help".to_string());
        for pp in &parsed.path_params {
            let flag_base = to_kebab_case(&pp.raw_name);
            let flag_name = allocate_flag_name(&flag_base, "path", &mut used_flags);
            if pp.raw_name != flag_name {
                report.camel_case_flags.push(FlagMapping {
                    server: server_name.to_string(),
                    command: command.clone(),
                    param: pp.raw_name.clone(),
                    flag: format!("--{flag_name}"),
                });
            }
        }
        for qp in &parsed.query_params {
            let flag_base = to_kebab_case(&qp.raw_name);
            let flag_name = allocate_flag_name(&flag_base, "query", &mut used_flags);
            if qp.raw_name != flag_name {
                report.camel_case_flags.push(FlagMapping {
                    server: server_name.to_string(),
                    command: command.clone(),
                    param: qp.raw_name.clone(),
                    flag: format!("--{flag_name}"),
                });
            }
        }
    }

    if report.filtered_write_ops > 0 {
        report.push_issue(
            "info",
            server_name,
            "config",
            format!(
                "{} mutating endpoint(s) filtered out by read-only mode",
                report.filtered_write_ops
            ),
            Some(
                "Pass --allow-writes or set `read_only: false` / `allow_methods` to expose write endpoints."
                    .to_string(),
            ),
        );
    }

    report
}

fn matches_any_path(path: &str, patterns: &[&str]) -> bool {
    patterns.iter().any(|pat| {
        if pat.contains('*') {
            glob_match(pat, path)
        } else {
            path.starts_with(pat)
        }
    })
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

fn collect_parameters<'a>(
    root: &'a Value,
    params_val: Option<&'a Value>,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'a>,
) -> Vec<&'a Value> {
    let Some(arr) = params_val.and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|p| resolve_ref(root, p, 0, visited, cache))
        .collect()
}

fn merge_parameters<'a>(
    path_params: &[&'a Value],
    op_params: &[&'a Value],
) -> Vec<&'a Value> {
    let total = path_params.len() + op_params.len();
    let mut out: Vec<&'a Value> = Vec::with_capacity(total);
    let mut index_by_key: HashMap<(&'a str, &'a str), usize> = HashMap::with_capacity(total);

    for &p in path_params.iter().chain(op_params.iter()) {
        let Some(name) = p.get("name").and_then(Value::as_str) else {
            continue;
        };
        let Some(loc) = p.get("in").and_then(Value::as_str) else {
            continue;
        };
        let key = (name, loc);
        if let Some(&idx) = index_by_key.get(&key) {
            out[idx] = p;
        } else {
            index_by_key.insert(key, out.len());
            out.push(p);
        }
    }
    out
}

fn compile_request_body<'a>(
    root: &'a Value,
    raw_body: Option<&'a Value>,
    used_flags: &mut HashSet<String>,
    tool_params: &mut Vec<ToolParam>,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'a>,
) -> Option<CompiledBody> {
    let body_val = raw_body.and_then(|v| resolve_ref(root, v, 0, visited, cache))?;
    let body_obj = body_val.as_object()?;
    let content = body_obj.get("content").and_then(Value::as_object)?;
    let media = find_json_media_type(content)?;
    let required = body_obj
        .get("required")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut hit_cycle = false;
    let schema = media
        .get("schema")
        .map(|s| normalize_schema(root, s, 0, visited, cache, &mut hit_cycle))
        .unwrap_or_else(|| Cow::Owned(Value::Object(Map::new())));

    let mut flat_fields = Vec::new();
    if let Some(props) = schema.get("properties").and_then(Value::as_object) {
        if !props.is_empty() && props.len() <= MAX_FLAT_BODY_PROPS {
            let req_set: HashSet<&str> = schema
                .get("required")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();

            let mut candidate_flags: Vec<(String, String, &Value)> = Vec::with_capacity(props.len());
            let mut local_seen: HashSet<String> = HashSet::with_capacity(props.len());
            let mut collision = false;

            for (prop_name, prop_schema) in props {
                let flag = to_kebab_case(prop_name);
                if flag.is_empty()
                    || flag == "body"
                    || used_flags.contains(&flag)
                    || !local_seen.insert(flag.clone())
                {
                    collision = true;
                    break;
                }
                candidate_flags.push((prop_name.clone(), flag, prop_schema));
            }

            if !collision {
                for (prop_name, flag, prop_schema) in candidate_flags {
                    let mut prop_cycle = false;
                    let norm_prop =
                        normalize_schema(root, prop_schema, 0, visited, cache, &mut prop_cycle);
                    let kind = schema_to_param_kind(&norm_prop);
                    let prop_required = req_set.contains(prop_name.as_str());
                    let mut desc = norm_prop
                        .get("description")
                        .and_then(Value::as_str)
                        .map(compact_whitespace)
                        .unwrap_or_default();
                    if prop_required {
                        if desc.is_empty() {
                            desc = "Body field (required unless --body is provided).".to_string();
                        } else {
                            desc = format!("{desc} (required in body)");
                        }
                    }
                    used_flags.insert(flag.clone());
                    tool_params.push(ToolParam {
                        name: flag.clone(),
                        kind,
                        // Optional at the Nushell signature level so `--body {...}` also works seamlessly.
                        required: false,
                        desc,
                        arg_name: flag.clone(),
                        raw_schema: Some(compact_param_schema(&norm_prop)),
                    });
                    flat_fields.push(FlatBodyField {
                        raw_name: prop_name,
                        arg_name: flag,
                        required: prop_required,
                    });
                }
            }
        }
    }

    let body_flag = allocate_flag_name("body", "body", used_flags);
    let body_desc = body_obj
        .get("description")
        .and_then(Value::as_str)
        .map(compact_whitespace)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            if flat_fields.is_empty() {
                "JSON request body.".to_string()
            } else {
                "Full JSON request body (alternative to flat body flags).".to_string()
            }
        });

    tool_params.push(ToolParam {
        name: body_flag.clone(),
        kind: "any".to_string(),
        required: required && flat_fields.is_empty(),
        desc: body_desc,
        arg_name: body_flag.clone(),
        raw_schema: Some(compact_param_schema(&schema)),
    });

    Some(CompiledBody {
        required,
        body_arg_name: body_flag,
        flat_fields,
    })
}

fn find_json_media_type(content: &Map<String, Value>) -> Option<&Value> {
    if let Some(v) = content.get("application/json") {
        return Some(v);
    }
    for (mt, v) in content {
        let lower = mt.to_ascii_lowercase();
        if lower.starts_with("application/json") || lower.contains("+json") || lower.contains("json") {
            return Some(v);
        }
    }
    content.get("*/*")
}

fn extract_response_return_fields<'a>(
    root: &'a Value,
    responses_val: Option<&'a Value>,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'a>,
) -> Option<String> {
    let responses = responses_val?.as_object()?;
    let chosen = responses
        .get("200")
        .or_else(|| responses.get("201"))
        .or_else(|| responses.get("202"))
        .or_else(|| {
            responses
                .iter()
                .find(|(k, _)| k.starts_with('2') && k.as_str() != "204")
                .map(|(_, v)| v)
        })
        .or_else(|| responses.get("default"))?;

    // Fast path: memoize return field summary per `$ref` response pointer!
    let resp_ref_key = chosen.get("$ref").and_then(Value::as_str);
    if let Some(ptr) = resp_ref_key {
        if let Some(cached) = cache.response_returns.get(ptr) {
            return cached.clone();
        }
    }

    let computed = compute_response_return_fields(root, chosen, visited, cache);
    if let Some(ptr) = resp_ref_key {
        cache
            .response_returns
            .insert(ptr.to_string(), computed.clone());
    }
    computed
}

fn compute_response_return_fields<'a>(
    root: &'a Value,
    chosen: &'a Value,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'a>,
) -> Option<String> {
    let resp = resolve_ref(root, chosen, 0, visited, cache)?;
    let content = resp.get("content").and_then(Value::as_object)?;
    let media = find_json_media_type(content)?;
    let raw_schema = media.get("schema")?;

    // Also memoize when response wraps a direct schema `$ref` (e.g. `schema: { $ref: ... }`).
    let schema_ref_key = raw_schema.get("$ref").and_then(Value::as_str);
    if let Some(ptr) = schema_ref_key {
        if let Some(cached) = cache.response_returns.get(ptr) {
            return cached.clone();
        }
    }

    let mut hit_cycle = false;
    let schema = normalize_schema(root, raw_schema, 0, visited, cache, &mut hit_cycle);

    let result = if let Some(items) = schema.get("items") {
        // Case 1: top-level array -> inspect `items.properties`.
        let mut item_cycle = false;
        let item_schema = normalize_schema(root, items, 1, visited, cache, &mut item_cycle);
        let fields = collect_property_names(&item_schema, MAX_RETURN_FIELDS);
        if !fields.is_empty() {
            Some(format!("Returns: {}.", fields.join(", ")))
        } else {
            None
        }
    } else if let Some(props) = schema.get("properties").and_then(Value::as_object) {
        // Case 2: top-level object -> check for single/standard array wrapper (`data`/`items`/`results`).
        if props.is_empty() {
            None
        } else if props.len() <= 5 {
            if let Some((wrapper_key, inner_fields)) =
                detect_array_wrapper(root, props, visited, cache)
            {
                let mut summary = format!("{wrapper_key}[{}]", inner_fields.join(", "));
                let siblings: Vec<&str> = props
                    .keys()
                    .map(String::as_str)
                    .filter(|k| *k != wrapper_key.as_str())
                    .take(4)
                    .collect();
                if !siblings.is_empty() {
                    summary.push_str(", ");
                    summary.push_str(&siblings.join(", "));
                }
                Some(format!("Returns: {summary}."))
            } else {
                let fields = collect_property_names(&schema, MAX_RETURN_FIELDS);
                if !fields.is_empty() {
                    Some(format!("Returns: {}.", fields.join(", ")))
                } else {
                    None
                }
            }
        } else {
            let fields = collect_property_names(&schema, MAX_RETURN_FIELDS);
            if !fields.is_empty() {
                Some(format!("Returns: {}.", fields.join(", ")))
            } else {
                None
            }
        }
    } else {
        None
    };

    if let Some(ptr) = schema_ref_key {
        if !hit_cycle {
            cache
                .response_returns
                .insert(ptr.to_string(), result.clone());
        }
    }
    result
}

fn detect_array_wrapper<'root, 'node>(
    root: &'root Value,
    props: &'node Map<String, Value>,
    visited: &mut Vec<String>,
    cache: &mut CompileCache<'root>,
) -> Option<(String, Vec<String>)>
where
    'root: 'node,
{
    const WRAPPER_NAMES: [&str; 7] = [
        "data", "items", "results", "records", "entries", "rows", "nodes",
    ];

    for &name in &WRAPPER_NAMES {
        if let Some(prop_schema) = props.get(name) {
            let mut c1 = false;
            let norm = normalize_schema(root, prop_schema, 1, visited, cache, &mut c1);
            if let Some(items) = norm.get("items") {
                let mut c2 = false;
                let item_norm = normalize_schema(root, items, 2, visited, cache, &mut c2);
                let fields = collect_property_names(&item_norm, MAX_RETURN_FIELDS);
                if !fields.is_empty() {
                    return Some((name.to_string(), fields));
                }
            }
        }
    }

    // Also handle a single-property wrapper object like `{ "pets": [ ... ] }`.
    if props.len() == 1 {
        if let Some((key, prop_schema)) = props.iter().next() {
            let mut c1 = false;
            let norm = normalize_schema(root, prop_schema, 1, visited, cache, &mut c1);
            if let Some(items) = norm.get("items") {
                let mut c2 = false;
                let item_norm = normalize_schema(root, items, 2, visited, cache, &mut c2);
                let fields = collect_property_names(&item_norm, MAX_RETURN_FIELDS);
                if !fields.is_empty() {
                    return Some((key.clone(), fields));
                }
            }
        }
    }

    None
}

fn collect_property_names(schema: &Value, limit: usize) -> Vec<String> {
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return Vec::new();
    };
    let required: HashSet<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();

    let mut out = Vec::with_capacity(props.len().min(limit));
    // Priority keys first (id/name/title/status/state), then required fields, then remaining.
    const PRIORITY: [&str; 6] = ["id", "name", "title", "status", "state", "type"];
    for &key in &PRIORITY {
        if props.contains_key(key) && out.len() < limit {
            out.push(key.to_string());
        }
    }
    for key in props.keys() {
        if out.len() >= limit {
            break;
        }
        if required.contains(key.as_str()) && !out.iter().any(|k| k == key) {
            out.push(key.clone());
        }
    }
    for key in props.keys() {
        if out.len() >= limit {
            break;
        }
        if !out.iter().any(|k| k == key) {
            out.push(key.clone());
        }
    }
    out
}

fn schema_to_param_kind(schema: &Value) -> String {
    let kind = match schema.get("type") {
        Some(Value::String(s)) if s != "null" => Some(s.as_str()),
        Some(Value::Array(arr)) => arr.iter().filter_map(Value::as_str).find(|s| *s != "null"),
        _ => None,
    };
    match kind {
        Some("integer") => "int".to_string(),
        Some("number") => "float".to_string(),
        Some("boolean") => "bool".to_string(),
        Some("array") | Some("object") => "any".to_string(),
        Some("string") => "string".to_string(),
        None if schema.get("properties").is_some() || schema.get("items").is_some() => {
            "any".to_string()
        }
        _ => "string".to_string(),
    }
}

fn compact_param_schema(schema: &Value) -> Value {
    let Some(obj) = schema.as_object() else {
        return Value::Object(Map::new());
    };
    let mut out = Map::new();
    for key in ["type", "format", "enum", "default", "example", "items"] {
        if let Some(val) = obj.get(key) {
            if key == "items" {
                // Keep only item type to avoid bloating ToolParam with huge nested schemas.
                if let Some(item_type) = val.get("type") {
                    let mut item_map = Map::new();
                    item_map.insert("type".to_string(), item_type.clone());
                    out.insert("items".to_string(), Value::Object(item_map));
                } else {
                    out.insert("items".to_string(), Value::Object(Map::new()));
                }
            } else {
                out.insert(key.to_string(), val.clone());
            }
        }
    }
    Value::Object(out)
}

fn extract_param_desc(param_obj: &Map<String, Value>, schema: &Value, location: &str) -> String {
    let raw = param_obj
        .get("description")
        .and_then(Value::as_str)
        .or_else(|| schema.get("description").and_then(Value::as_str))
        .map(compact_whitespace)
        .unwrap_or_default();

    let mut desc = truncate_chars(&raw, 160);
    if let Some(enums) = schema.get("enum").and_then(Value::as_array) {
        if !enums.is_empty() && enums.len() <= 8 {
            let vals: Vec<String> = enums.iter().map(json_scalar_to_string).collect();
            let suffix = format!("[{}]", vals.join("|"));
            if !desc.contains(&suffix) {
                if !desc.is_empty() {
                    desc.push(' ');
                }
                desc.push_str(&suffix);
            }
        }
    }
    if desc.is_empty() && location == "header" {
        desc = "HTTP request header.".to_string();
    }
    desc
}

fn build_operation_description(
    op_obj: &Map<String, Value>,
    method_upper: &str,
    path_template: &str,
) -> String {
    let summary = op_obj
        .get("summary")
        .and_then(Value::as_str)
        .map(compact_whitespace)
        .filter(|s| !s.is_empty());
    let description = op_obj
        .get("description")
        .and_then(Value::as_str)
        .map(compact_whitespace)
        .filter(|s| !s.is_empty());

    let text = match (summary, description) {
        (Some(s), _) => truncate_chars(&s, 200),
        (None, Some(d)) => truncate_chars(&d, 200),
        (None, None) => format!("{method_upper} {path_template}"),
    };
    text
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
        if let Some(ex) = schema.get("example").and_then(json_value_as_nu_literal) {
            return ex;
        }
        if let Some(def) = schema.get("default").and_then(json_value_as_nu_literal) {
            return def;
        }
        if let Some(first_enum) = schema
            .get("enum")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(json_value_as_nu_literal)
        {
            return first_enum;
        }
        if param.kind == "any" {
            let stype = schema.get("type").and_then(Value::as_str);
            if stype == Some("array") || schema.get("items").is_some() {
                return "[]".to_string();
            }
            return "{}".to_string();
        }
    }

    match param.kind.as_str() {
        "int" | "integer" => {
            if param.name.contains("limit")
                || param.name.contains("size")
                || param.name.contains("count")
            {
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

fn push_unique_alias(out: &mut Vec<String>, s: String) {
    let s = s.trim().to_string();
    if !s.is_empty() && !out.iter().any(|existing| existing.eq_ignore_ascii_case(&s)) {
        out.push(s);
    }
}

fn build_aliases(
    server_cmd: &str,
    kebab_op: &str,
    op_id: Option<&str>,
    method_str: &str,
    tags: &[String],
    path_template: &str,
) -> Vec<String> {
    let mut out = Vec::new();

    push_unique_alias(&mut out, server_cmd.to_string());
    push_unique_alias(&mut out, kebab_op.to_string());
    if let Some(id) = op_id {
        push_unique_alias(&mut out, id.to_string());
    }
    push_unique_alias(&mut out, method_str.to_string());
    for tag in tags.iter().take(3) {
        push_unique_alias(&mut out, tag.clone());
    }
    for seg in path_template.split('/') {
        let seg = seg.trim();
        if seg.is_empty() || (seg.starts_with('{') && seg.ends_with('}')) {
            continue;
        }
        if out.len() >= 10 {
            break;
        }
        push_unique_alias(&mut out, seg.to_string());
    }
    out
}

// ---------------------------------------------------------------------------
// Naming & string helpers
// ---------------------------------------------------------------------------

fn derive_kebab_op(
    server_cmd: &str,
    method: &str,
    path_template: &str,
    op_id: Option<&str>,
) -> String {
    let raw = if let Some(id) = op_id.map(str::trim).filter(|s| !s.is_empty()) {
        let kebab = to_kebab_case(id);
        let prefix = format!("{server_cmd}-");
        if let Some(stripped) = kebab.strip_prefix(&prefix) {
            if !stripped.is_empty() {
                stripped.to_string()
            } else {
                kebab
            }
        } else {
            kebab
        }
    } else {
        let slug = path_to_slug(path_template);
        if slug.is_empty() {
            method.to_ascii_lowercase()
        } else {
            format!("{}-{slug}", method.to_ascii_lowercase())
        }
    };

    if raw.is_empty() {
        method.to_ascii_lowercase()
    } else {
        raw
    }
}

fn path_to_slug(path: &str) -> String {
    let mut parts = Vec::new();
    for seg in path.split('/') {
        let seg = seg.trim();
        if seg.is_empty() {
            continue;
        }
        let inner = seg
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .unwrap_or(seg);
        let kebab = to_kebab_case(inner);
        if !kebab.is_empty() {
            parts.push(kebab);
        }
    }
    parts.join("-")
}

fn to_kebab_case(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len() + 4);
    let mut prev_sep = true;

    if input.is_ascii() {
        for i in 0..bytes.len() {
            let b = bytes[i];
            if !b.is_ascii_alphanumeric() {
                if !prev_sep && !out.is_empty() {
                    out.push('-');
                    prev_sep = true;
                }
                continue;
            }
            if b.is_ascii_uppercase() {
                let prev_lower_or_digit = i > 0
                    && (bytes[i - 1].is_ascii_lowercase() || bytes[i - 1].is_ascii_digit());
                let next_lower = i + 1 < bytes.len() && bytes[i + 1].is_ascii_lowercase();
                let prev_upper = i > 0 && bytes[i - 1].is_ascii_uppercase();

                if !prev_sep
                    && !out.is_empty()
                    && (prev_lower_or_digit || (prev_upper && next_lower))
                {
                    out.push('-');
                }
                out.push(b.to_ascii_lowercase() as char);
                prev_sep = false;
            } else {
                out.push(b as char);
                prev_sep = false;
            }
        }
    } else {
        let chars: Vec<char> = input.chars().collect();
        for i in 0..chars.len() {
            let c = chars[i];
            if !c.is_ascii_alphanumeric() {
                if !prev_sep && !out.is_empty() {
                    out.push('-');
                    prev_sep = true;
                }
                continue;
            }
            if c.is_ascii_uppercase() {
                let prev_lower_or_digit = i > 0
                    && (chars[i - 1].is_ascii_lowercase() || chars[i - 1].is_ascii_digit());
                let next_lower = i + 1 < chars.len() && chars[i + 1].is_ascii_lowercase();
                let prev_upper = i > 0 && chars[i - 1].is_ascii_uppercase();

                if !prev_sep
                    && !out.is_empty()
                    && (prev_lower_or_digit || (prev_upper && next_lower))
                {
                    out.push('-');
                }
                out.push(c.to_ascii_lowercase());
                prev_sep = false;
            } else {
                out.push(c);
                prev_sep = false;
            }
        }
    }

    while out.ends_with('-') {
        out.pop();
    }
    out
}

fn sanitize_server_name(name: &str) -> String {
    let kebab = to_kebab_case(name);
    if kebab.is_empty() {
        "api".to_string()
    } else {
        kebab
    }
}

fn sanitize_ident(name: &str) -> String {
    let mut out: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    while out.contains("__") {
        out = out.replace("__", "_");
    }
    let trimmed = out.trim_matches('_').to_string();
    if trimmed.is_empty() {
        "api".to_string()
    } else {
        trimmed
    }
}

fn deduplicate_name(base: &str, used: &mut HashSet<String>) -> String {
    if used.insert(base.to_string()) {
        return base.to_string();
    }
    let sep = if base.contains('_') && !base.contains('-') {
        '_'
    } else {
        '-'
    };
    let mut n = 2usize;
    loop {
        let candidate = format!("{base}{sep}{n}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}

fn allocate_flag_name(base: &str, location: &str, used: &mut HashSet<String>) -> String {
    let clean = if base.is_empty() { "arg" } else { base };
    if used.insert(clean.to_string()) {
        return clean.to_string();
    }
    let with_loc = format!("{clean}-{location}");
    if used.insert(with_loc.clone()) {
        return with_loc;
    }
    let mut n = 2usize;
    loop {
        let candidate = format!("{clean}-{n}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}

fn extract_path_placeholders(path: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = path;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            break;
        };
        let name = after[..close].trim();
        if !name.is_empty() && !out.iter().any(|existing| existing == name) {
            out.push(name.to_string());
        }
        rest = &after[close + 1..];
    }
    out
}

fn json_scalar_to_cow(val: &Value) -> Cow<'_, str> {
    match val {
        Value::String(s) => Cow::Borrowed(s.as_str()),
        Value::Number(n) => Cow::Owned(n.to_string()),
        Value::Bool(true) => Cow::Borrowed("true"),
        Value::Bool(false) => Cow::Borrowed("false"),
        Value::Null => Cow::Borrowed(""),
        other => Cow::Owned(other.to_string()),
    }
}

fn json_scalar_to_string(val: &Value) -> String {
    json_scalar_to_cow(val).into_owned()
}

fn compact_whitespace(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut first = true;
    for part in s.split_whitespace() {
        if !first {
            out.push(' ');
        }
        first = false;
        out.push_str(part);
    }
    out
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut iter = s.chars();
    let collected: String = iter.by_ref().take(max_chars).collect();
    if iter.next().is_some() {
        format!("{collected}...")
    } else {
        collected
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write_temp_spec(name: &str, contents: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "nucage_openapi_test_{}_{}",
            std::process::id(),
            name
        ));
        let mut f = File::create(&path).unwrap();
        f.write_all(contents.as_bytes()).unwrap();
        path
    }

    #[test]
    fn kebab_and_server_prefix_stripping() {
        assert_eq!(to_kebab_case("listPets"), "list-pets");
        assert_eq!(to_kebab_case("get_pet_by_id"), "get-pet-by-id");
        assert_eq!(to_kebab_case("getHTTPResponse"), "get-http-response");
        assert_eq!(
            derive_kebab_op("petstore", "get", "/pets", Some("petstore_listPets")),
            "list-pets"
        );
        assert_eq!(
            derive_kebab_op("petstore", "get", "/pets/{petId}/toys", None),
            "get-pets-pet-id-toys"
        );
    }

    #[test]
    fn safe_path_segment_blocks_traversal() {
        assert_eq!(encode_path_segment("../../admin"), "%2E%2E%2F%2E%2E%2Fadmin");
        assert_eq!(encode_path_segment(".."), "%2E%2E");
        assert_eq!(encode_path_segment("."), "%2E");
        assert_eq!(encode_path_segment("a/b?c=1#d"), "a%2Fb%3Fc%3D1%23d");
        assert_eq!(encode_path_segment("v1.2.3"), "v1.2.3");
    }

    #[tokio::test]
    async fn build_request_url_rejects_bare_dot_segments() {
        let json = r##"{
            "openapi": "3.0.3",
            "info": {"title": "Users", "version": "1.0"},
            "servers": [{"url": "https://api.example.com"}],
            "paths": {
                "/users/{id}/orders": {
                    "get": {
                        "operationId": "getUserOrders",
                        "parameters": [
                            {"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}
                        ],
                        "responses": {"200": {"description": "ok"}}
                    }
                }
            }
        }"##;
        let path = write_temp_spec("dotseg.json", json);
        let cfg = OpenApiConfig::from_spec(path.to_string_lossy(), true);
        let compiled = CompiledOpenApi::compile(
            "users",
            &cfg,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .await
        .unwrap();
        let op = compiled.ops.get("users_get_user_orders").unwrap();

        for bad in ["..", "."] {
            let mut args = Map::new();
            args.insert("id".to_string(), Value::String(bad.to_string()));
            let err = compiled.build_request_url(op, &args).unwrap_err();
            assert!(err.contains("dot-segment traversal"), "{err}");
        }

        let mut args = Map::new();
        args.insert("id".to_string(), Value::String("../../admin".to_string()));
        let url = compiled.build_request_url(op, &args).unwrap();
        assert_eq!(url.path(), "/users/%2E%2E%2F%2E%2E%2Fadmin/orders");

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn ssrf_ip_classification() {
        let blocked = [
            "127.0.0.1",
            "127.99.0.1",
            "10.0.0.5",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "224.0.0.1",
            "::1",
            "::",
            "fe80::1",
            "fc00::1",
            "fd12:3456::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
        ];
        for ip in blocked {
            let parsed: IpAddr = ip.parse().unwrap();
            assert!(is_blocked_private_ip(parsed), "expected {ip} to be blocked");
        }

        let allowed = ["93.184.216.34", "1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"];
        for ip in allowed {
            let parsed: IpAddr = ip.parse().unwrap();
            assert!(
                !is_blocked_private_ip(parsed),
                "expected {ip} to be allowed"
            );
        }
    }

    #[test]
    fn secret_interpolation_and_redaction() {
        std::env::set_var("NUCAGE_UNIT_TEST_TOKEN", "sk-live-secret-9999");
        let mut headers = BTreeMap::new();
        headers.insert(
            "Authorization".to_string(),
            "Bearer ${NUCAGE_UNIT_TEST_TOKEN}".to_string(),
        );
        headers.insert("X-App".to_string(), "nucage".to_string());

        let (resolved, secrets) = interpolate_env_headers(&headers);
        assert!(resolved
            .iter()
            .any(|(k, v)| k == "Authorization" && v == "Bearer sk-live-secret-9999"));
        assert!(secrets.iter().any(|s| s == "sk-live-secret-9999"));

        let leaked = "Upstream failed for Bearer sk-live-secret-9999 (token=sk-live-secret-9999)";
        let redacted = redact_secrets(leaked, &secrets);
        assert!(!redacted.contains("sk-live-secret-9999"), "{redacted}");
        assert!(redacted.contains("[REDACTED]"), "{redacted}");
        std::env::remove_var("NUCAGE_UNIT_TEST_TOKEN");
    }

    #[tokio::test]
    async fn compiles_yaml_with_refs_allof_cycles_and_read_only_default() {
        let yaml = r#"
openapi: 3.0.3
info:
  title: Petstore
  version: 1.0.0
servers:
  - url: https://{env}.example.com/v1
    variables:
      env:
        default: api
paths:
  /pets:
    get:
      operationId: petstore_listPets
      tags: [pets]
      summary: List all pets
      parameters:
        - $ref: '#/components/parameters/LimitParam'
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                type: array
                items:
                  $ref: '#/components/schemas/Pet'
    post:
      operationId: createPet
      tags: [pets]
      summary: Create a pet
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [name]
              properties:
                name:
                  type: string
                tag:
                  type: string
      responses:
        '201':
          description: created
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Pet'
  /pets/{petId}:
    parameters:
      - name: petId
        in: path
        required: true
        schema:
          type: string
    get:
      operationId: getPet
      tags: [pets]
      summary: Get pet by id
      responses:
        '200':
          description: ok
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/CycleA'
components:
  parameters:
    LimitParam:
      name: limit
      in: query
      schema:
        type: integer
        default: 20
  schemas:
    BaseEntity:
      type: object
      required: [id]
      properties:
        id:
          type: string
    Pet:
      allOf:
        - $ref: '#/components/schemas/BaseEntity'
        - type: object
          properties:
            name:
              type: string
            status:
              type: string
    CycleA:
      type: object
      properties:
        id:
          type: string
        b:
          $ref: '#/components/schemas/CycleB'
    CycleB:
      type: object
      properties:
        a:
          $ref: '#/components/schemas/CycleA'
"#;

        let path = write_temp_spec("petstore.yaml", yaml);

        // Default config: read_only == true -> POST is excluded!
        let cfg_ro = OpenApiConfig::from_spec(path.to_string_lossy(), true);
        let compiled_ro = CompiledOpenApi::compile(
            "petstore",
            &cfg_ro,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .await
        .unwrap();

        assert_eq!(compiled_ro.base_url, "https://api.example.com/v1");
        assert_eq!(compiled_ro.tools().len(), 2);
        assert!(compiled_ro.tools().iter().all(|t| !t.mutating));
        let list_tool = compiled_ro
            .tools()
            .iter()
            .find(|t| t.command == "petstore list-pets")
            .expect("list-pets tool");
        assert!(
            list_tool.description.contains("Returns: id, name, status"),
            "{}",
            list_tool.description
        );

        // With read_only == false -> POST is included with flat flags + --body + mutating: true!
        let cfg_rw = OpenApiConfig::from_spec(path.to_string_lossy(), false);
        let compiled_rw = CompiledOpenApi::compile(
            "petstore",
            &cfg_rw,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .await
        .unwrap();

        assert_eq!(compiled_rw.tools().len(), 3);
        let create_tool = compiled_rw
            .tools()
            .iter()
            .find(|t| t.command == "petstore create-pet")
            .expect("create-pet tool");
        assert!(create_tool.mutating);
        assert!(create_tool.params.iter().any(|p| p.name == "name"));
        assert!(create_tool.params.iter().any(|p| p.name == "tag"));
        assert!(create_tool.params.iter().any(|p| p.name == "body"));

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn direct_circular_ref_does_not_hang() {
        let json = r##"{
            "openapi": "3.0.3",
            "info": {"title": "Cycle", "version": "1.0"},
            "servers": [{"url": "https://api.example.com"}],
            "paths": {
                "/loop": {
                    "get": {
                        "operationId": "getLoop",
                        "responses": {
                            "200": {
                                "description": "ok",
                                "content": {
                                    "application/json": {
                                        "schema": { "$ref": "#/components/schemas/A" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            "components": {
                "schemas": {
                    "A": { "$ref": "#/components/schemas/B" },
                    "B": { "$ref": "#/components/schemas/A" }
                }
            }
        }"##;
        let path = write_temp_spec("cycle.json", json);
        let cfg = OpenApiConfig::from_spec(path.to_string_lossy(), true);
        let compiled = CompiledOpenApi::compile(
            "cycle",
            &cfg,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .await
        .unwrap();
        assert_eq!(compiled.tools().len(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn config_defaults_to_read_only_and_private_net_blocked() {
        let cfg: OpenApiConfig = serde_json::from_str(r#"{"spec": "api.yaml"}"#).unwrap();
        assert!(cfg.read_only);
        assert!(!cfg.allow_private_net);
        assert!(cfg.allow_methods.is_empty());
        assert!(cfg.include_tags.is_empty());
        assert!(cfg.include_paths.is_empty());
    }

    #[tokio::test]
    async fn filters_methods_tags_paths_dedup_wrapper_returns_and_nullable_anyof() {
        let json = r##"{
            "openapi": "3.1.0",
            "info": {"title": "Shop", "version": "1.0"},
            "servers": [{"url": "https://shop.example.com/api"}],
            "paths": {
                "/v1/items": {
                    "get": {
                        "operationId": "listItems",
                        "tags": ["Catalog"],
                        "parameters": [
                            {
                                "name": "q",
                                "in": "query",
                                "schema": {
                                    "anyOf": [{"type": "string"}, {"type": "null"}],
                                    "example": "shoes"
                                }
                            }
                        ],
                        "responses": {
                            "200": {
                                "description": "ok",
                                "content": {
                                    "application/json": {
                                        "schema": {
                                            "type": "object",
                                            "properties": {
                                                "data": {
                                                    "type": "array",
                                                    "items": {
                                                        "type": "object",
                                                        "properties": {
                                                            "id": {"type": "string"},
                                                            "sku": {"type": "string"},
                                                            "price": {"type": "number"}
                                                        }
                                                    }
                                                },
                                                "total": {"type": "integer"}
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                    "post": {
                        "operationId": "listItems",
                        "tags": ["Catalog"],
                        "requestBody": {
                            "required": true,
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "f1": {"type": "string"},
                                            "f2": {"type": "string"},
                                            "f3": {"type": "string"},
                                            "f4": {"type": "string"},
                                            "f5": {"type": "string"},
                                            "f6": {"type": "string"},
                                            "f7": {"type": "string"}
                                        }
                                    }
                                }
                            }
                        },
                        "responses": {"201": {"description": "created"}}
                    }
                },
                "/v1/admin/users": {
                    "get": {
                        "operationId": "listAdminUsers",
                        "tags": ["Admin"],
                        "responses": {"200": {"description": "ok"}}
                    }
                }
            }
        }"##;
        let path = write_temp_spec("shop.json", json);

        let cfg = OpenApiConfig {
            spec: path.to_string_lossy().into_owned(),
            base_url: None,
            headers: BTreeMap::new(),
            read_only: true,
            allow_methods: vec!["get".to_string(), "POST".to_string()],
            include_tags: vec!["catalog".to_string()],
            include_paths: vec!["/v1/item*".to_string()],
            allow_private_net: false,
            timeout_ms: None,
            max_concurrency: None,
            max_retries: None,
            cache_ttl_secs: None,
        };
        let compiled = CompiledOpenApi::compile(
            "shop",
            &cfg,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .await
        .unwrap();

        assert_eq!(compiled.tools().len(), 2);
        let get_tool = &compiled.tools()[0];
        let post_tool = &compiled.tools()[1];

        assert_eq!(get_tool.command, "shop list-items");
        assert!(!get_tool.mutating);
        assert!(
            get_tool.description.contains("Returns: data[id, sku, price], total.")
                || get_tool.description.contains("Returns: data[id, price, sku], total."),
            "{}",
            get_tool.description
        );
        assert_eq!(get_tool.params[0].kind, "string");
        assert!(get_tool.example.contains("--q \"shoes\""), "{}", get_tool.example);

        // Collision deduplicated to `-2`, >6 props -> only `--body` exposed (required).
        assert_eq!(post_tool.command, "shop list-items-2");
        assert!(post_tool.mutating);
        assert_eq!(post_tool.params.len(), 1);
        assert_eq!(post_tool.params[0].name, "body");
        assert!(post_tool.params[0].required);

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn disk_cache_round_trip_never_persists_secrets() {
        let secret = "sk_live_cache_secret_must_never_hit_disk_42";
        std::env::set_var("NUCAGE_CACHE_TEST_TOKEN", secret);

        let json = r##"{
            "openapi": "3.0.3",
            "info": {"title": "CacheTest", "version": "1.0"},
            "servers": [{"url": "https://cache.example.com/v1"}],
            "paths": {
                "/widgets/{id}": {
                    "get": {
                        "operationId": "getWidget",
                        "parameters": [
                            {"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}
                        ],
                        "responses": {"200": {"description": "ok"}}
                    }
                }
            }
        }"##;
        let path = write_temp_spec("cache_test.json", json);
        let mut cfg = OpenApiConfig::from_spec(path.to_string_lossy(), true);
        cfg.headers.insert(
            "Authorization".to_string(),
            "Bearer ${NUCAGE_CACHE_TEST_TOKEN}".to_string(),
        );

        let meta = fs::metadata(&path).unwrap();
        let key = compute_local_cache_key(&path, &meta, "widgets", &cfg);
        let cache_file = openapi_cache_dir().join(format!("{key}.bin"));
        let _ = fs::remove_file(&cache_file);

        // First compile populates cache
        let first = CompiledOpenApi::compile("widgets", &cfg, Duration::from_secs(5), 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(first.tools().len(), 1);
        assert!(cache_file.exists(), "expected disk cache file to be created");

        // Verify secret NEVER appears anywhere in the on-disk cache file
        let disk_bytes = fs::read(&cache_file).unwrap();
        let disk_lossy = String::from_utf8_lossy(&disk_bytes);
        assert!(
            !disk_lossy.contains(secret),
            "secret leaked into disk cache!"
        );
        assert!(!disk_lossy.contains("Authorization"));

        // Second compile hits disk cache AND still re-interpolates headers from env
        let second = CompiledOpenApi::compile("widgets", &cfg, Duration::from_secs(5), 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(second.tools().len(), 1);
        assert_eq!(second.tools()[0].command, first.tools()[0].command);
        assert_eq!(
            second
                .same_origin_headers
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            format!("Bearer {secret}")
        );
        assert!(second.cross_origin_headers.get("authorization").is_none());

        let _ = fs::remove_file(&cache_file);
        let _ = fs::remove_file(&path);
        std::env::remove_var("NUCAGE_CACHE_TEST_TOKEN");
    }

    #[test]
    fn rest_config_parses_endpoints_types_required_and_read_only() {
        let json = r#"{
            "base_url": "https://hn.algolia.com/api/v1/",
            "endpoints": {
                "search": "GET /search?query!&tags&numericFilters&hitsPerPage:int&score:float&active:bool",
                "get_repo": "GET /repos/{owner}/{repo}",
                "create_item": "POST /items?dryRun:bool"
            }
        }"#;
        let cfg: RestConfig = serde_json::from_str(json).unwrap();
        assert!(cfg.read_only);
        assert!(!cfg.allow_private_net);

        let compiled =
            CompiledOpenApi::compile_rest("hn", &cfg, Duration::from_secs(5), 1024 * 1024).unwrap();
        assert_eq!(compiled.base_url, "https://hn.algolia.com/api/v1");
        // POST is filtered by read_only: true
        assert_eq!(compiled.tools().len(), 2);

        let search = compiled
            .tools()
            .iter()
            .find(|t| t.command == "hn search")
            .expect("hn search");
        let q = search.params.iter().find(|p| p.name == "query").unwrap();
        assert!(q.required);
        assert_eq!(q.kind, "string");
        let nf = search
            .params
            .iter()
            .find(|p| p.name == "numeric-filters")
            .unwrap();
        assert!(!nf.required);
        let hpp = search
            .params
            .iter()
            .find(|p| p.name == "hits-per-page")
            .unwrap();
        assert_eq!(hpp.kind, "int");
        let score = search.params.iter().find(|p| p.name == "score").unwrap();
        assert_eq!(score.kind, "float");
        let active = search.params.iter().find(|p| p.name == "active").unwrap();
        assert_eq!(active.kind, "bool");

        let get_repo = compiled
            .tools()
            .iter()
            .find(|t| t.command == "hn get-repo")
            .expect("hn get-repo");
        let required_params: Vec<_> = get_repo.params.iter().filter(|p| p.required).collect();
        assert_eq!(required_params.len(), 2);
        assert!(get_repo.params.iter().any(|p| p.name == "paginate" && p.kind == "bool" && !p.required));
        assert!(get_repo.params.iter().any(|p| p.name == "max-pages" && p.kind == "int" && !p.required));

        // Verify URL construction maps camelCase query params and blocks dot-segment traversal
        let search_op = compiled.ops.get("hn_search").unwrap();
        let mut args = Map::new();
        args.insert("query".to_string(), Value::String("rust".to_string()));
        args.insert(
            "numeric-filters".to_string(),
            Value::String("points>100".to_string()),
        );
        args.insert("hits-per-page".to_string(), Value::from(5));
        let url = compiled.build_request_url(search_op, &args).unwrap();
        assert_eq!(
            url.as_str(),
            "https://hn.algolia.com/api/v1/search?query=rust&numericFilters=points%3E100&hitsPerPage=5"
        );

        let repo_op = compiled.ops.get("hn_get_repo").unwrap();
        let mut bad_args = Map::new();
        bad_args.insert("owner".to_string(), Value::String("..".to_string()));
        bad_args.insert("repo".to_string(), Value::String("nucage".to_string()));
        let err = compiled.build_request_url(repo_op, &bad_args).unwrap_err();
        assert!(err.contains("dot-segment traversal"), "{err}");
    }

    #[test]
    fn rate_limit_header_parsing_and_structured_json() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("3"));
        headers.insert("x-ratelimit-remaining", HeaderValue::from_static("0"));
        let rl = parse_rate_limit_headers_at(&headers, 1_700_000_000);
        assert_eq!(rl.reset_in_secs, Some(3));
        assert_eq!(rl.remaining, Some(0));
        assert!(is_rate_limited_response(StatusCode::TOO_MANY_REQUESTS, &rl, ""));
        assert!(is_rate_limited_response(StatusCode::FORBIDDEN, &rl, ""));

        // HTTP-date Retry-After parsing (Wed, 21 Oct 2015 07:28:00 GMT == 1445412480)
        assert_eq!(
            parse_http_date_unix_secs("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(1_445_412_480)
        );
        assert_eq!(
            parse_retry_after_secs("Wed, 21 Oct 2015 07:28:00 GMT", 1_445_412_400),
            Some(80)
        );

        // GitHub-style 403 via X-RateLimit-Reset + body text
        let mut gh_headers = HeaderMap::new();
        gh_headers.insert("x-ratelimit-remaining", HeaderValue::from_static("0"));
        gh_headers.insert("x-ratelimit-reset", HeaderValue::from_static("1700001800"));
        let gh_rl = parse_rate_limit_headers_at(&gh_headers, 1_700_000_000);
        assert_eq!(gh_rl.reset_in_secs, Some(1800));
        assert_eq!(gh_rl.remaining, Some(0));
        assert!(is_rate_limited_response(
            StatusCode::FORBIDDEN,
            &gh_rl,
            "API rate limit exceeded"
        ));

        let formatted = format_rate_limited_error("github", 403, Some(1800), Some(0));
        let parsed: Value = serde_json::from_str(&formatted).unwrap();
        assert_eq!(parsed["kind"], "rate_limited");
        assert_eq!(parsed["upstream"], "github");
        assert_eq!(parsed["status"], 403);
        assert_eq!(parsed["reset_in_secs"], 1800);
        assert_eq!(parsed["remaining"], 0);
        assert!(parsed["hint"].as_str().unwrap().contains("Authorization"));
    }

    #[test]
    fn host_http_client_enforces_allowlist_and_scheme() {
        let client = HostHttpClient::new(
            vec!["api.example.com".to_string(), "127.0.0.1".to_string()],
            false,
            Duration::from_secs(2),
            1024 * 1024,
            4,
        )
        .unwrap();

        let err = client.get_raw("https://evil.example.org/secret").unwrap_err();
        assert!(err.starts_with("sandbox: "), "{err}");

        let scheme_err = client.get_raw("file:///etc/passwd").unwrap_err();
        assert!(scheme_err.starts_with("sandbox: "), "{scheme_err}");
    }

    #[test]
    fn validate_openapi_and_rest_reports_camel_case_and_issues() {
        let spec = r##"{
            "openapi": "3.0.3",
            "info": {"title": "Demo", "version": "1.0"},
            "servers": [{"url": "https://api.example.com"}],
            "paths": {
                "/items/{itemId}": {
                    "get": {
                        "parameters": [
                            {"name": "numericFilters", "in": "query", "schema": {"type": "string"}}
                        ],
                        "responses": {"200": {"description": "ok"}}
                    },
                    "post": {
                        "operationId": "createItem",
                        "responses": {"201": {"description": "created"}}
                    }
                }
            }
        }"##;
        let path = write_temp_spec("validate_test.json", spec);
        let cfg = OpenApiConfig::from_spec(path.to_string_lossy(), true);
        let report = validate_openapi_spec("demo", &cfg, 1024 * 1024);
        assert!(report.valid);
        assert_eq!(report.total_tools, 1);
        assert_eq!(report.filtered_write_ops, 1);
        assert!(report
            .camel_case_flags
            .iter()
            .any(|m| m.param == "numericFilters" && m.flag == "--numeric-filters"));
        assert!(report
            .issues
            .iter()
            .any(|i| i.severity == "warning" && i.message.contains("operationId")));
        assert!(report
            .issues
            .iter()
            .any(|i| i.severity == "warning" && i.message.contains("Undeclared path parameter")));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn gzip_decompression_roundtrip_and_bomb_protection() {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;

        // Default static headers include Accept-Encoding: gzip, unless overridden.
        let (same, cross) = build_static_header_maps(&[]);
        assert_eq!(same.get(ACCEPT_ENCODING).unwrap(), "gzip");
        assert_eq!(cross.get(ACCEPT_ENCODING).unwrap(), "gzip");

        let custom = vec![(ACCEPT_ENCODING, HeaderValue::from_static("identity"), false)];
        let (same_custom, cross_custom) = build_static_header_maps(&custom);
        assert_eq!(same_custom.get(ACCEPT_ENCODING).unwrap(), "identity");
        assert_eq!(cross_custom.get(ACCEPT_ENCODING).unwrap(), "identity");

        // Content-Encoding detection handles case & comma-separated tokens.
        let mut h = HeaderMap::new();
        h.insert(CONTENT_ENCODING, HeaderValue::from_static("br, GZip"));
        assert!(is_gzip_encoded(&h));
        let mut h_plain = HeaderMap::new();
        h_plain.insert(CONTENT_ENCODING, HeaderValue::from_static("identity"));
        assert!(!is_gzip_encoded(&h_plain));

        // Normal gzip roundtrip succeeds within max_bytes.
        let payload = br#"{"hello":"world","count":42}"#;
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(payload).unwrap();
        let compressed = enc.finish().unwrap();
        let decoded = decompress_gzip_bounded(&compressed, 1024).unwrap();
        assert_eq!(decoded, payload);

        // Gzip bomb (small compressed payload expanding past max_bytes) is cleanly rejected.
        let bomb_plain = vec![b'A'; 65_536];
        let mut bomb_enc = GzEncoder::new(Vec::new(), Compression::best());
        bomb_enc.write_all(&bomb_plain).unwrap();
        let bomb_gz = bomb_enc.finish().unwrap();
        assert!(bomb_gz.len() < 512, "compressed bomb should be tiny");
        let err = decompress_gzip_bounded(&bomb_gz, 4096).unwrap_err();
        assert!(err.contains("exceeded max size (4096 bytes)"), "{err}");
    }

    async fn spawn_mock_http_server<F>(handler: F) -> (String, tokio::task::JoinHandle<()>)
    where
        F: Fn(&str, &str, &[(String, String)]) -> (u16, Vec<(String, String)>, String)
            + Send
            + Sync
            + 'static,
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://127.0.0.1:{}", addr.port());
        let handler = Arc::new(handler);

        let handle = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    loop {
                        match socket.read(&mut tmp).await {
                            Ok(0) => break,
                            Ok(n) => {
                                buf.extend_from_slice(&tmp[..n]);
                                if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 65_536 {
                                    break;
                                }
                            }
                            Err(_) => return,
                        }
                    }
                    let req_text = String::from_utf8_lossy(&buf);
                    let mut lines = req_text.split("\r\n");
                    let first_line = lines.next().unwrap_or("");
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("GET");
                    let target = parts.next().unwrap_or("/");
                    let mut req_headers = Vec::new();
                    for line in lines {
                        if line.is_empty() {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':') {
                            req_headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
                        }
                    }
                    let (status, headers, body) = handler(method, target, &req_headers);
                    let reason = match status {
                        200 => "OK",
                        204 => "No Content",
                        404 => "Not Found",
                        500 => "Internal Server Error",
                        _ => "Status",
                    };
                    let mut resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                        body.len()
                    );
                    for (k, v) in headers {
                        resp.push_str(&format!("{k}: {v}\r\n"));
                    }
                    resp.push_str("\r\n");
                    resp.push_str(&body);
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });

        (base_url, handle)
    }

    #[tokio::test]
    async fn http_cache_hit_ttl_expiry_no_store_and_auth_disk_isolation() {
        use std::sync::atomic::AtomicUsize;

        let hits_public = Arc::new(AtomicUsize::new(0));
        let hits_nostore = Arc::new(AtomicUsize::new(0));
        let hits_private = Arc::new(AtomicUsize::new(0));
        let hits_auth = Arc::new(AtomicUsize::new(0));

        let hp = Arc::clone(&hits_public);
        let hn = Arc::clone(&hits_nostore);
        let hpr = Arc::clone(&hits_private);
        let ha = Arc::clone(&hits_auth);

        let (base_url, server_handle) = spawn_mock_http_server(move |_method, target, headers| {
            match target {
                "/public" => {
                    let n = hp.fetch_add(1, Ordering::SeqCst) + 1;
                    (200, vec![], format!(r#"{{"kind":"public","hit":{n}}}"#))
                }
                "/nostore" => {
                    let n = hn.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        200,
                        vec![("Cache-Control".to_string(), "no-store".to_string())],
                        format!(r#"{{"kind":"nostore","hit":{n}}}"#),
                    )
                }
                "/private" => {
                    let n = hpr.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        200,
                        vec![("Cache-Control".to_string(), "private, max-age=60".to_string())],
                        format!(r#"{{"kind":"private","hit":{n}}}"#),
                    )
                }
                "/auth" => {
                    let n = ha.fetch_add(1, Ordering::SeqCst) + 1;
                    let auth = headers
                        .iter()
                        .find(|(k, _)| k == "authorization")
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default();
                    (
                        200,
                        vec![],
                        format!(r#"{{"kind":"auth","hit":{n},"has_auth":{}}}"#, !auth.is_empty()),
                    )
                }
                _ => (404, vec![], r#"{"error":"not found"}"#.to_string()),
            }
        })
        .await;

        // 1) HostHttpClient: public GET cached in memory AND on disk with 0600 perms, expires after TTL
        let host_client = HostHttpClient::new(
            vec!["127.0.0.1".to_string()],
            true,
            Duration::from_secs(5),
            1024 * 1024,
            4,
        )
        .unwrap()
        .with_cache_ttl(Some(Duration::from_millis(150)));

        let public_url = format!("{base_url}/public");
        let pub_disk_key = HttpCacheKey::new("GET", &public_url, 0);
        let pub_disk_path = http_cache_dir().join(format!("{}.cache", pub_disk_key.disk_filename_hex()));
        let _ = fs::remove_file(&pub_disk_path);

        let r1 = tokio::task::spawn_blocking({
            let u = public_url.clone();
            let c = HostHttpClient::new(
                vec!["127.0.0.1".to_string()],
                true,
                Duration::from_secs(5),
                1024 * 1024,
                4,
            )
            .unwrap()
            .with_cache_ttl(Some(Duration::from_millis(200)));
            move || {
                let first = c.get_raw(&u).unwrap();
                let second = c.get_raw(&u).unwrap();
                (first, second)
            }
        })
        .await
        .unwrap();

        assert_eq!(hits_public.load(Ordering::SeqCst), 1, "second call must hit cache");
        let OpenApiResponse::JsonBytes(b1) = r1.0 else { panic!("expected json") };
        let OpenApiResponse::JsonBytes(b2) = r1.1 else { panic!("expected json") };
        assert_eq!(b1, b2);

        // Verify disk cache file exists with 0600 perms on Unix
        assert!(pub_disk_path.exists(), "public unauthenticated GET should write disk cache");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&pub_disk_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "disk cache file must have 0600 permissions");
        }

        // Wait for TTL expiry and verify fresh fetch occurs
        tokio::time::sleep(Duration::from_millis(260)).await;
        let _ = tokio::task::spawn_blocking(move || host_client.get_raw(&public_url).unwrap())
            .await
            .unwrap();
        assert_eq!(hits_public.load(Ordering::SeqCst), 2, "expired cache must re-fetch");
        let _ = fs::remove_file(&pub_disk_path);

        // 2) Cache-Control: no-store must NEVER cache (memory or disk)
        let nostore_url = format!("{base_url}/nostore");
        let nostore_disk = http_cache_dir().join(format!(
            "{}.cache",
            HttpCacheKey::new("GET", &nostore_url, 0).disk_filename_hex()
        ));
        let _ = fs::remove_file(&nostore_disk);
        tokio::task::spawn_blocking({
            let u = nostore_url.clone();
            move || {
                let c = HostHttpClient::new(
                    vec!["127.0.0.1".to_string()],
                    true,
                    Duration::from_secs(5),
                    1024 * 1024,
                    4,
                )
                .unwrap()
                .with_cache_ttl(Some(Duration::from_secs(60)));
                let _ = c.get_raw(&u).unwrap();
                let _ = c.get_raw(&u).unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(hits_nostore.load(Ordering::SeqCst), 2, "no-store must bypass cache");
        assert!(!nostore_disk.exists(), "no-store must never write disk cache");

        // 3) Cache-Control: private caches in memory for same client, NEVER writes to disk
        let private_url = format!("{base_url}/private");
        let private_disk = http_cache_dir().join(format!(
            "{}.cache",
            HttpCacheKey::new("GET", &private_url, 0).disk_filename_hex()
        ));
        let _ = fs::remove_file(&private_disk);
        tokio::task::spawn_blocking({
            let u = private_url.clone();
            move || {
                let c = HostHttpClient::new(
                    vec!["127.0.0.1".to_string()],
                    true,
                    Duration::from_secs(5),
                    1024 * 1024,
                    4,
                )
                .unwrap()
                .with_cache_ttl(Some(Duration::from_secs(60)));
                let _ = c.get_raw(&u).unwrap();
                let _ = c.get_raw(&u).unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(hits_private.load(Ordering::SeqCst), 1, "private may cache in-memory");
        assert!(!private_disk.exists(), "Cache-Control: private must never write disk cache");

        // 4) CompiledOpenApi authenticated GET: caches in memory by auth hash, NEVER writes disk cache
        let mut auth_headers = BTreeMap::new();
        auth_headers.insert(
            "Authorization".to_string(),
            "Bearer secret-token-never-disk-999".to_string(),
        );
        let mut endpoints = BTreeMap::new();
        endpoints.insert("get_auth".to_string(), "GET /auth".to_string());
        let auth_cfg = RestConfig {
            base_url: base_url.clone(),
            headers: auth_headers,
            read_only: true,
            allow_methods: Vec::new(),
            allow_private_net: true,
            timeout_ms: Some(5000),
            max_concurrency: None,
            max_retries: None,
            cache_ttl_secs: Some(60),
            endpoints,
        };
        let compiled_auth = CompiledOpenApi::compile_rest(
            "authtest",
            &auth_cfg,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .unwrap();

        let (auth_hash, is_sens) =
            compute_headers_cache_fingerprint(&compiled_auth.same_origin_headers, &[]);
        assert!(is_sens);
        assert_ne!(auth_hash, 0);
        let auth_url = format!("{base_url}/auth");
        let auth_disk = http_cache_dir().join(format!(
            "{}.cache",
            HttpCacheKey::new("GET", &auth_url, auth_hash).disk_filename_hex()
        ));
        let _ = fs::remove_file(&auth_disk);

        let _ = compiled_auth.call_owned("authtest_get_auth", Map::new()).await.unwrap();
        let _ = compiled_auth.call_owned("authtest_get_auth", Map::new()).await.unwrap();
        assert_eq!(hits_auth.load(Ordering::SeqCst), 1, "authenticated GET should hit in-memory cache");
        assert!(!auth_disk.exists(), "authenticated GET must NEVER write to disk cache");

        server_handle.abort();
    }

    #[tokio::test]
    async fn pagination_link_header_array_and_compiled_openapi_flags() {
        use std::sync::atomic::AtomicUsize;

        let req_count = Arc::new(AtomicUsize::new(0));
        let rc = Arc::clone(&req_count);
        let (base_url, server_handle) = spawn_mock_http_server(move |_method, target, _headers| {
            rc.fetch_add(1, Ordering::SeqCst);
            match target {
                "/items" | "/items?page=1" => (
                    200,
                    vec![("Link".to_string(), r#"</items?page=2>; rel="next", </items?page=3>; rel="last""#.to_string())],
                    r#"[{"id":1},{"id":2}]"#.to_string(),
                ),
                "/items?page=2" => (
                    200,
                    vec![("Link".to_string(), r#"</items?page=1>; rel="prev", </items?page=3>; rel="next""#.to_string())],
                    r#"[{"id":3},{"id":4}]"#.to_string(),
                ),
                "/items?page=3" => (
                    200,
                    vec![("Link".to_string(), r#"</items?page=2>; rel="prev""#.to_string())],
                    r#"[{"id":5}]"#.to_string(),
                ),
                _ => (404, vec![], "[]".to_string()),
            }
        })
        .await;

        // 1) HostHttpClient::get_raw_paginated follows Link rel="next" and merges JSON arrays
        let url = format!("{base_url}/items");
        let resp = tokio::task::spawn_blocking({
            let u = url.clone();
            move || {
                let c = HostHttpClient::new(
                    vec!["127.0.0.1".to_string()],
                    true,
                    Duration::from_secs(5),
                    1024 * 1024,
                    4,
                )
                .unwrap();
                c.get_raw_paginated(&u, 5).unwrap()
            }
        })
        .await
        .unwrap();

        let OpenApiResponse::JsonBytes(raw) = resp else { panic!("expected json") };
        let parsed: Value = serde_json::from_slice(&raw).unwrap();
        let arr = parsed.as_array().unwrap();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr[0]["id"], 1);
        assert_eq!(arr[4]["id"], 5);
        assert_eq!(req_count.load(Ordering::SeqCst), 3);

        // 2) CompiledOpenApi --paginate + --max-pages 2 + per-page caching
        let mut endpoints = BTreeMap::new();
        endpoints.insert("list_items".to_string(), "GET /items".to_string());
        let cfg = RestConfig {
            base_url: base_url.clone(),
            headers: BTreeMap::new(),
            read_only: true,
            allow_methods: Vec::new(),
            allow_private_net: true,
            timeout_ms: Some(5000),
            max_concurrency: None,
            max_retries: None,
            cache_ttl_secs: Some(60),
            endpoints,
        };
        let compiled = CompiledOpenApi::compile_rest(
            "demo",
            &cfg,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .unwrap();

        let mut args = Map::new();
        args.insert("paginate".to_string(), Value::Bool(true));
        args.insert("max-pages".to_string(), Value::from(2));
        let val1 = compiled.call_owned("demo_list_items", args.clone()).await.unwrap();
        assert_eq!(val1.as_array().unwrap().len(), 4, "max-pages=2 should fetch 2 pages (4 items)");
        let count_after_first = req_count.load(Ordering::SeqCst);
        assert_eq!(count_after_first, 5); // 3 from HostHttpClient + 2 from CompiledOpenApi

        // Second identical paginated call must serve both pages from HTTP cache (0 new requests!)
        let val2 = compiled.call_owned("demo_list_items", args).await.unwrap();
        assert_eq!(val1, val2);
        assert_eq!(
            req_count.load(Ordering::SeqCst),
            count_after_first,
            "cached paginated pages must not hit network again"
        );

        // Clean up disk cache files written for localhost test URLs
        for p in ["/items", "/items?page=2"] {
            let k = HttpCacheKey::new("GET", &format!("{base_url}{p}"), 0);
            let _ = fs::remove_file(http_cache_dir().join(format!("{}.cache", k.disk_filename_hex())));
        }

        server_handle.abort();
    }

    #[tokio::test]
    async fn pagination_json_cursor_merge_and_repeat_stop() {
        let (base_url, server_handle) = spawn_mock_http_server(move |_method, target, _headers| {
            if target == "/works?search=rust" || target == "/works?search=rust&cursor=*" {
                (
                    200,
                    vec![],
                    r#"{"meta":{"count":5,"next_cursor":"c2"},"results":[{"id":"w1"},{"id":"w2"}]}"#
                        .to_string(),
                )
            } else if target == "/works?search=rust&cursor=c2" {
                (
                    200,
                    vec![],
                    r#"{"meta":{"count":5,"next_cursor":"c3"},"results":[{"id":"w3"},{"id":"w4"}]}"#
                        .to_string(),
                )
            } else if target == "/works?search=rust&cursor=c3" {
                // Intentionally repeats cursor "c3" to verify loop protection stops cleanly!
                (
                    200,
                    vec![],
                    r#"{"meta":{"count":5,"next_cursor":"c3"},"results":[{"id":"w5"}]}"#
                        .to_string(),
                )
            } else {
                (404, vec![], r#"{"results":[]}"#.to_string())
            }
        })
        .await;

        let url = format!("{base_url}/works?search=rust&cursor=*");
        let resp = tokio::task::spawn_blocking(move || {
            let c = HostHttpClient::new(
                vec!["127.0.0.1".to_string()],
                true,
                Duration::from_secs(5),
                1024 * 1024,
                4,
            )
            .unwrap();
            c.get_raw_paginated(&url, 10).unwrap()
        })
        .await
        .unwrap();

        let OpenApiResponse::JsonBytes(raw) = resp else { panic!("expected json") };
        let parsed: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(parsed["_pages_fetched"], 3);
        assert_eq!(parsed["meta"]["count"], 5);
        let results = parsed["results"].as_array().unwrap();
        assert_eq!(results.len(), 5);
        assert_eq!(results[0]["id"], "w1");
        assert_eq!(results[4]["id"], "w5");

        server_handle.abort();
    }

    #[tokio::test]
    async fn pagination_blocks_cross_origin_and_ssrf_links() {
        let (evil_url, evil_handle) = spawn_mock_http_server(move |_method, _target, _headers| {
            (200, vec![], r#"[{"secret":"should-never-be-fetched"}]"#.to_string())
        })
        .await;

        let evil_next = format!("{evil_url}/steal");
        let (base_url, server_handle) = spawn_mock_http_server(move |_method, target, _headers| {
            match target {
                "/cross-origin-link" => (
                    200,
                    vec![("Link".to_string(), format!(r#"<{evil_next}>; rel="next""#))],
                    r#"[{"id":1}]"#.to_string(),
                ),
                "/metadata-next" => (
                    200,
                    vec![],
                    r#"{"items":[{"id":1}],"next":"http://169.254.169.254/latest/meta-data/"}"#
                        .to_string(),
                ),
                _ => (404, vec![], "[]".to_string()),
            }
        })
        .await;

        // 1) Cross-origin Link header blocked on HostHttpClient
        let u1 = format!("{base_url}/cross-origin-link");
        let err1 = tokio::task::spawn_blocking(move || {
            let c = HostHttpClient::new(
                vec!["127.0.0.1".to_string()],
                true,
                Duration::from_secs(5),
                1024 * 1024,
                4,
            )
            .unwrap();
            c.get_raw_paginated(&u1, 5).unwrap_err()
        })
        .await
        .unwrap();
        assert!(
            err1.contains("SSRF blocked") && err1.contains("cross-origin"),
            "expected cross-origin SSRF block, got: {err1}"
        );

        // 2) Cloud metadata IP in JSON `next` field blocked on CompiledOpenApi
        let mut endpoints = BTreeMap::new();
        endpoints.insert("meta_next".to_string(), "GET /metadata-next".to_string());
        let cfg = RestConfig {
            base_url: base_url.clone(),
            headers: BTreeMap::new(),
            read_only: true,
            allow_methods: Vec::new(),
            allow_private_net: true,
            timeout_ms: Some(5000),
            max_concurrency: None,
            max_retries: None,
            cache_ttl_secs: None,
            endpoints,
        };
        let compiled = CompiledOpenApi::compile_rest(
            "ssrf",
            &cfg,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .unwrap();
        let mut args = Map::new();
        args.insert("paginate".to_string(), Value::Bool(true));
        let err2 = compiled.call_owned("ssrf_meta_next", args).await.unwrap_err();
        assert!(
            err2.contains("SSRF blocked"),
            "expected SSRF block on metadata pagination link, got: {err2}"
        );

        server_handle.abort();
        evil_handle.abort();
    }

    #[test]
    fn pagination_flags_skip_colliding_operation_params() {
        let mut endpoints = BTreeMap::new();
        endpoints.insert(
            "custom".to_string(),
            "GET /items?paginate&max-pages:int".to_string(),
        );
        let cfg = RestConfig {
            base_url: "https://api.example.com".to_string(),
            headers: BTreeMap::new(),
            read_only: true,
            allow_methods: Vec::new(),
            allow_private_net: false,
            timeout_ms: None,
            max_concurrency: None,
            max_retries: None,
            cache_ttl_secs: None,
            endpoints,
        };
        let compiled = CompiledOpenApi::compile_rest(
            "col",
            &cfg,
            Duration::from_secs(5),
            1024 * 1024,
        )
        .unwrap();
        let tool = &compiled.tools()[0];
        // Must not duplicate paginate or max-pages flags when op already defines them.
        assert_eq!(tool.params.iter().filter(|p| p.name == "paginate").count(), 1);
        assert_eq!(tool.params.iter().filter(|p| p.name == "max-pages").count(), 1);
        let op = compiled.ops.get("col_custom").unwrap();
        assert!(!op.has_paginate_flag);
        assert!(!op.has_max_pages_flag);
    }
}
