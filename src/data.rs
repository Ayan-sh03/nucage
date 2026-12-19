use anyhow::{Context, Result};
use nu_protocol::{ListStream, PipelineData, Signals, Span, Value as NuValue};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

pub const MANIFEST_DIR: &str = env!("CARGO_MANIFEST_DIR");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Suite {
    #[default]
    Default,
    Real,
}

impl Suite {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "default" => Ok(Self::Default),
            "real" => Ok(Self::Real),
            other => anyhow::bail!("unknown suite `{other}` (use default or real)"),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Real => "real",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolParam {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub desc: String,
    /// Original upstream argument name when the Nushell flag had to be sanitized.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub arg_name: String,
    /// Full JSON Schema property definition preserved from upstream MCP tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_schema: Option<Value>,
}

impl ToolParam {
    pub fn argument_name(&self) -> &str {
        if self.arg_name.is_empty() {
            &self.name
        } else {
            &self.arg_name
        }
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDef {
    pub op: String,
    pub command: String,
    pub description: String,
    pub params: Vec<ToolParam>,
    #[serde(default)]
    pub example: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    /// True for mutating operations (e.g. POST/PUT/PATCH/DELETE in OpenAPI specs).
    #[serde(default, skip_serializing_if = "is_false")]
    pub mutating: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Catalog {
    pub tools: Vec<ToolDef>,
}

impl Catalog {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let text = fs::read_to_string(path.as_ref())
            .with_context(|| format!("reading {}", path.as_ref().display()))?;
        Ok(serde_json::from_str(&text)?)
    }

    pub fn default_path() -> String {
        Self::path_for_suite(Suite::Default)
    }

    pub fn path_for_suite(suite: Suite) -> String {
        match suite {
            Suite::Default => format!("{MANIFEST_DIR}/bench/data/tools.json"),
            Suite::Real => format!("{MANIFEST_DIR}/bench/data/real_tools.json"),
        }
    }

    pub fn direct_schema_json(&self) -> Value {
        json!({ "tools": self.tools })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectCall {
    pub tool: String,
    pub args: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub prompt: String,
    pub direct_calls: Vec<DirectCall>,
    pub nu_script: String,
    pub js_script: String,
    pub expected: Value,
}

#[derive(Default)]
struct NuDataIndex {
    collections: HashMap<String, NuCollection>,
}

struct NuCollection {
    /// Pre-converted Nushell `Value` rows. Each `Value::Record` wraps `SharedCow<Record>`,
    /// so cloning a row during streaming is an O(1) atomic refcount bump with zero copies.
    rows: Arc<Vec<NuValue>>,
    /// Row indices grouped by `"repo"` in insertion order.
    by_repo: HashMap<String, Arc<Vec<usize>>>,
    /// Canonical pre-sorted row indices, omitted (`None`) when natural order is already sorted.
    sorted_indices: Option<Arc<Vec<usize>>>,
    /// Row indices grouped by `"repo"` in canonical sorted order (populated only when `sorted_indices` is `Some`).
    by_repo_sorted: HashMap<String, Arc<Vec<usize>>>,
}

impl NuDataIndex {
    fn from_json(data: &Value) -> Self {
        let Some(obj) = data.as_object() else {
            return Self::default();
        };
        let mut collections = HashMap::with_capacity(obj.len());
        for (key, val) in obj {
            if let Some(items) = val.as_array() {
                collections.insert(key.clone(), NuCollection::from_json_rows(key, items));
            }
        }
        Self { collections }
    }
}

impl NuCollection {
    fn from_json_rows(key: &str, items: &[Value]) -> Self {
        let mut rows = Vec::with_capacity(items.len());
        for item in items {
            rows.push(crate::value::json_to_nu(item, Span::unknown()));
        }

        let has_repo_index = matches!(
            key,
            "issues"
                | "prs"
                | "commits"
                | "releases"
                | "code"
                | "ci_runs"
                | "flaky_tests"
                | "services"
        );

        let mut by_repo_raw: HashMap<String, Vec<usize>> = HashMap::new();
        if has_repo_index {
            for (idx, item) in items.iter().enumerate() {
                if let Some(repo) = item.get("repo").and_then(Value::as_str) {
                    by_repo_raw.entry(repo.to_string()).or_default().push(idx);
                }
            }
        }

        let sorted_vec = canonical_sorted_indices(key, items);
        let mut by_repo_sorted_raw: HashMap<String, Vec<usize>> = HashMap::new();
        if has_repo_index {
            if let Some(ref sorted) = sorted_vec {
                for &idx in sorted {
                    if let Some(repo) = items[idx].get("repo").and_then(Value::as_str) {
                        by_repo_sorted_raw
                            .entry(repo.to_string())
                            .or_default()
                            .push(idx);
                    }
                }
            }
        }

        let by_repo = by_repo_raw
            .into_iter()
            .map(|(k, v)| (k, Arc::new(v)))
            .collect();
        let by_repo_sorted = by_repo_sorted_raw
            .into_iter()
            .map(|(k, v)| (k, Arc::new(v)))
            .collect();

        Self {
            rows: Arc::new(rows),
            by_repo,
            sorted_indices: sorted_vec.map(Arc::new),
            by_repo_sorted,
        }
    }

    fn indices_for(&self, repo: Option<&str>, sorted: bool) -> Option<Arc<Vec<usize>>> {
        if let Some(r) = repo {
            let map = if sorted && self.sorted_indices.is_some() {
                &self.by_repo_sorted
            } else {
                &self.by_repo
            };
            Some(map.get(r).cloned().unwrap_or_else(|| Arc::new(Vec::new())))
        } else if sorted {
            self.sorted_indices.clone()
        } else {
            None
        }
    }
}

fn canonical_sorted_indices(key: &str, items: &[Value]) -> Option<Vec<usize>> {
    if items.len() <= 1 {
        return None;
    }
    let mut idxs: Vec<usize> = (0..items.len()).collect();
    match key {
        "issues" | "prs" => {
            idxs.sort_by_key(|&i| items[i]["number"].as_i64().unwrap_or(0));
        }
        "commits" => {
            idxs.sort_by(|&a, &b| {
                items[b]["date"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(items[a]["date"].as_str().unwrap_or(""))
            });
        }
        "releases" => {
            idxs.sort_by(|&a, &b| {
                items[b]["published_at"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(items[a]["published_at"].as_str().unwrap_or(""))
            });
        }
        "users" => {
            idxs.sort_by_key(|&i| items[i]["login"].as_str().unwrap_or("").to_ascii_lowercase());
        }
        "code" => {
            idxs.sort_by(|&a, &b| {
                let ka = (
                    items[a]["repo"].as_str().unwrap_or(""),
                    items[a]["path"].as_str().unwrap_or(""),
                    items[a]["line"].as_i64().unwrap_or(0),
                );
                let kb = (
                    items[b]["repo"].as_str().unwrap_or(""),
                    items[b]["path"].as_str().unwrap_or(""),
                    items[b]["line"].as_i64().unwrap_or(0),
                );
                ka.cmp(&kb)
            });
        }
        "tickets" => {
            idxs.sort_by(|&a, &b| {
                items[a]["id"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(items[b]["id"].as_str().unwrap_or(""))
            });
        }
        "ci_runs" => {
            idxs.sort_by(|&a, &b| {
                items[b]["created_at"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(items[a]["created_at"].as_str().unwrap_or(""))
            });
        }
        "incidents" => {
            idxs.sort_by(|&a, &b| {
                items[b]["started_at"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(items[a]["started_at"].as_str().unwrap_or(""))
            });
        }
        "services" => {
            idxs.sort_by(|&a, &b| {
                items[a]["name"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(items[b]["name"].as_str().unwrap_or(""))
            });
        }
        "deploys" => {
            idxs.sort_by(|&a, &b| {
                items[b]["deployed_at"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(items[a]["deployed_at"].as_str().unwrap_or(""))
            });
        }
        _ => return None,
    }
    if idxs.iter().enumerate().all(|(pos, &idx)| pos == idx) {
        None
    } else {
        Some(idxs)
    }
}

#[inline]
fn nu_str_eq(row: &NuValue, key: &str, expected: &str) -> bool {
    let NuValue::Record { val, .. } = row else {
        return false;
    };
    matches!(val.get(key), Some(NuValue::String { val: s, .. }) if s == expected)
}

#[inline]
fn nu_i64_eq(row: &NuValue, key: &str, expected: i64) -> bool {
    let NuValue::Record { val, .. } = row else {
        return false;
    };
    matches!(val.get(key), Some(NuValue::Int { val: n, .. }) if *n == expected)
}

#[inline]
fn nu_bool_eq(row: &NuValue, key: &str, expected: bool) -> bool {
    let NuValue::Record { val, .. } = row else {
        return false;
    };
    matches!(val.get(key), Some(NuValue::Bool { val: b, .. }) if *b == expected)
}

#[inline]
fn nu_has_label(row: &NuValue, expected: &str) -> bool {
    let NuValue::Record { val, .. } = row else {
        return false;
    };
    let Some(NuValue::List { vals, .. }) = val.get("labels") else {
        return false;
    };
    vals.iter()
        .any(|v| matches!(v, NuValue::String { val: s, .. } if s == expected))
}

#[inline]
fn ascii_contains_ignore_case(haystack: &str, needle_lower: &str) -> bool {
    let needle = needle_lower.as_bytes();
    if needle.is_empty() {
        return true;
    }
    haystack.as_bytes().windows(needle.len()).any(|window| {
        window
            .iter()
            .zip(needle.iter())
            .all(|(&a, &b)| a.to_ascii_lowercase() == b)
    })
}

#[inline]
fn nu_str_contains_ci(row: &NuValue, key: &str, needle_lower: &str) -> bool {
    let NuValue::Record { val, .. } = row else {
        return false;
    };
    let Some(NuValue::String { val: s, .. }) = val.get(key) else {
        return false;
    };
    ascii_contains_ignore_case(s, needle_lower)
}

fn stream_collection<F>(
    col: Option<&NuCollection>,
    repo: Option<&str>,
    sorted: bool,
    limit: Option<usize>,
    span: Span,
    signals: Signals,
    predicate: F,
) -> PipelineData
where
    F: Fn(&NuValue) -> bool + Send + 'static,
{
    let Some(col) = col else {
        return PipelineData::list_stream(ListStream::new(std::iter::empty(), span, signals), None);
    };
    let rows = Arc::clone(&col.rows);
    let indices = col.indices_for(repo, sorted);
    let max_yield = limit.unwrap_or(usize::MAX);
    let mut yielded = 0usize;

    match indices {
        None => {
            let mut pos = 0usize;
            let iter = std::iter::from_fn(move || {
                if yielded >= max_yield {
                    return None;
                }
                while let Some(row) = rows.get(pos) {
                    pos += 1;
                    if predicate(row) {
                        yielded += 1;
                        return Some(row.clone().with_span(span));
                    }
                }
                None
            });
            PipelineData::list_stream(ListStream::new(iter, span, signals), None)
        }
        Some(idxs) => {
            let mut pos = 0usize;
            let iter = std::iter::from_fn(move || {
                if yielded >= max_yield {
                    return None;
                }
                while let Some(&row_idx) = idxs.get(pos) {
                    pos += 1;
                    if let Some(row) = rows.get(row_idx) {
                        if predicate(row) {
                            yielded += 1;
                            return Some(row.clone().with_span(span));
                        }
                    }
                }
                None
            });
            PipelineData::list_stream(ListStream::new(iter, span, signals), None)
        }
    }
}

fn json_value_to_pipeline(value: Value, span: Span, signals: Signals) -> PipelineData {
    match value {
        Value::Array(items) => {
            let iter = items
                .into_iter()
                .map(move |item| crate::value::json_to_nu_owned(item, span));
            PipelineData::list_stream(ListStream::new(iter, span, signals), None)
        }
        other => PipelineData::value(crate::value::json_to_nu_owned(other, span), None),
    }
}

fn take_json_array(root: &mut Value, key: &str) -> Vec<Value> {
    root.get_mut(key)
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
        .unwrap_or_default()
}

pub struct ToolRegistry {
    data: Value,
    raw_json_fresh: Option<Arc<str>>,
    nu_index: Arc<NuDataIndex>,
    upstreams: Option<crate::upstream::Upstreams>,
    calls: AtomicUsize,
}

impl ToolRegistry {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let text = fs::read_to_string(path.as_ref())
            .with_context(|| format!("reading {}", path.as_ref().display()))?;
        let data: Value = serde_json::from_str(&text)?;
        Ok(Self::from_json_value(data))
    }

    /// Construct a registry from an in-memory JSON dataset, pre-converting and
    /// pre-indexing all collections once for zero-clone streaming `call_nu`.
    pub fn from_json_value(data: Value) -> Self {
        let nu_index = Arc::new(NuDataIndex::from_json(&data));
        Self {
            data,
            raw_json_fresh: None,
            nu_index,
            upstreams: None,
            calls: AtomicUsize::new(0),
        }
    }

    /// Construct a registry backed by raw JSON text that performs a fresh
    /// `serde_json::from_str` parse + lazy owned `json_to_nu_owned` streaming on
    /// every call (for realistic wire-JSON.parse benchmarks).
    pub fn from_raw_json_fresh(json: Arc<str>) -> Self {
        Self {
            data: Value::Null,
            raw_json_fresh: Some(json),
            nu_index: Arc::new(NuDataIndex::default()),
            upstreams: None,
            calls: AtomicUsize::new(0),
        }
    }

    /// Wrap an already-connected `Upstreams` instance into a `(ToolRegistry, Catalog)`.
    pub fn from_upstreams(upstreams: crate::upstream::Upstreams) -> (Self, Catalog) {
        let catalog = upstreams.catalog().clone();
        let registry = Self {
            data: Value::Null,
            raw_json_fresh: None,
            nu_index: Arc::new(NuDataIndex::default()),
            upstreams: Some(upstreams),
            calls: AtomicUsize::new(0),
        };
        (registry, catalog)
    }

    /// Load the mock backend, or connect to real upstream MCP servers.
    pub fn load_with_upstreams(upstreams: Option<&Path>) -> Result<(Self, Catalog)> {
        Self::load_for_suite(Suite::Default, upstreams)
    }

    /// Connect directly to a single OpenAPI spec (local file path or HTTP(S) URL;
    /// supports optional `name=spec` prefix when `name` is `None`).
    pub fn load_with_openapi(
        spec: &str,
        name: Option<&str>,
        read_only: bool,
    ) -> Result<(Self, Catalog)> {
        let upstreams = crate::upstream::Upstreams::connect_openapi(spec, name, read_only)?;
        Ok(Self::from_upstreams(upstreams))
    }

    /// Build an `UpstreamConfig` from optional upstream config file and/or
    /// OpenAPI spec paths/URLs, applying the `--allow-writes` (`!read_only`)
    /// override to both OpenAPI and REST servers. Returns `Ok(None)` when
    /// neither source is provided.
    pub fn load_upstream_config(
        upstreams: Option<&Path>,
        openapi_specs: &[String],
        read_only: bool,
    ) -> Result<Option<crate::upstream::UpstreamConfig>> {
        Self::load_upstream_config_full(upstreams, openapi_specs, &[], read_only, None)
    }

    pub fn load_upstream_config_full(
        upstreams: Option<&Path>,
        openapi_specs: &[String],
        presets: &[String],
        read_only: bool,
        cache_ttl_secs: Option<u64>,
    ) -> Result<Option<crate::upstream::UpstreamConfig>> {
        let parsed_presets = crate::presets::parse_preset_names(presets);
        if upstreams.is_none() && openapi_specs.is_empty() && parsed_presets.is_empty() {
            return Ok(None);
        }
        let mut config = match upstreams {
            Some(path) => crate::upstream::read_config(path)?,
            None => crate::upstream::UpstreamConfig::default(),
        };
        if !read_only {
            for server in config.servers.values_mut() {
                match server {
                    crate::upstream::ServerConfig::OpenApi(cfg) => cfg.read_only = false,
                    crate::upstream::ServerConfig::Rest(cfg) => cfg.read_only = false,
                    _ => {}
                }
            }
        }
        config.merge_openapi_specs(openapi_specs, read_only);
        config.merge_presets(&parsed_presets, cache_ttl_secs)?;
        config.apply_default_cache_ttl(cache_ttl_secs);
        Ok(Some(config))
    }

    /// Load from optional upstream config file and/or OpenAPI spec paths/URLs, or
    /// fall back to the named mock benchmark suite when neither is provided.
    ///
    /// When both `upstreams` and `openapi_specs` are specified, their server
    /// configs are merged into a single `UpstreamConfig`.
    pub fn load_with_sources(
        upstreams: Option<&Path>,
        openapi_specs: &[String],
        read_only: bool,
        suite: Suite,
    ) -> Result<(Self, Catalog)> {
        Self::load_with_all_sources(upstreams, openapi_specs, &[], read_only, None, suite)
    }

    pub fn load_with_all_sources(
        upstreams: Option<&Path>,
        openapi_specs: &[String],
        presets: &[String],
        read_only: bool,
        cache_ttl_secs: Option<u64>,
        suite: Suite,
    ) -> Result<(Self, Catalog)> {
        let Some(config) = Self::load_upstream_config_full(
            upstreams,
            openapi_specs,
            presets,
            read_only,
            cache_ttl_secs,
        )?
        else {
            return Self::load_for_suite(suite, None);
        };
        let connected = crate::upstream::Upstreams::connect_config(config)?;
        Ok(Self::from_upstreams(connected))
    }

    /// Load a named mock benchmark suite, or connect to real upstream MCP servers.
    pub fn load_for_suite(suite: Suite, upstreams: Option<&Path>) -> Result<(Self, Catalog)> {
        if let Some(path) = upstreams {
            let upstreams = crate::upstream::Upstreams::connect(path)?;
            return Ok(Self::from_upstreams(upstreams));
        }
        let registry = Self::load(Self::path_for_suite(suite))?;
        let catalog = Catalog::load(Catalog::path_for_suite(suite))?;
        Ok((registry, catalog))
    }

    pub fn default_path() -> String {
        Self::path_for_suite(Suite::Default)
    }

    pub fn path_for_suite(suite: Suite) -> String {
        match suite {
            Suite::Default => format!("{MANIFEST_DIR}/bench/data/github.json"),
            Suite::Real => format!("{MANIFEST_DIR}/bench/data/real_world.json"),
        }
    }

    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }

    pub fn reset_calls(&self) {
        self.calls.store(0, Ordering::Relaxed);
    }

    pub fn call(&self, op: &str, args: &Map<String, Value>) -> Result<Value, String> {
        let started = Instant::now();
        self.calls.fetch_add(1, Ordering::Relaxed);
        let result = self.call_impl(op, args);
        match &result {
            Ok(value) => {
                let rows = value.as_array().map_or(1, Vec::len);
                if tracing::enabled!(tracing::Level::TRACE) {
                    tracing::trace!(
                        tool = op,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        rows,
                        result_bytes = value.to_string().len(),
                        ok = true,
                        "tool call"
                    );
                } else {
                    tracing::info!(
                        tool = op,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        rows,
                        ok = true,
                        "tool call"
                    );
                }
            }
            Err(error) => tracing::warn!(
                tool = op,
                elapsed_ms = started.elapsed().as_millis() as u64,
                ok = false,
                error = %error,
                "tool call"
            ),
        }
        result
    }

    /// Zero-clone streaming Nushell fast path.
    ///
    /// - Local/mock datasets stream directly from pre-converted `Arc<Vec<NuValue>>` via
    ///   lazy `ListStream` (short-circuiting `| first N` in microseconds with zero row clones).
    /// - Live upstream MCP servers move owned `serde_json::Value` array items lazily through
    ///   `json_to_nu_owned` inside a `ListStream`.
    /// - Fresh-JSON registries parse raw JSON on demand and stream owned values lazily.
    pub fn call_nu(
        &self,
        op: &str,
        args: &Map<String, Value>,
        span: Span,
        signals: Signals,
    ) -> Result<PipelineData, String> {
        let started = Instant::now();
        self.calls.fetch_add(1, Ordering::Relaxed);
        let result = self.call_nu_impl(op, args, span, signals);
        match &result {
            Ok(_) => tracing::info!(
                tool = op,
                elapsed_us = started.elapsed().as_micros() as u64,
                ok = true,
                "tool call"
            ),
            Err(error) => tracing::warn!(
                tool = op,
                elapsed_us = started.elapsed().as_micros() as u64,
                ok = false,
                error = %error,
                "tool call"
            ),
        }
        result
    }

    fn call_nu_impl(
        &self,
        op: &str,
        args: &Map<String, Value>,
        span: Span,
        signals: Signals,
    ) -> Result<PipelineData, String> {
        if let Some(upstreams) = &self.upstreams {
            return upstreams.call_nu(op, args.clone(), span, signals);
        }

        if let Some(raw_json) = &self.raw_json_fresh {
            return self.call_nu_fresh(raw_json, op, args, span, signals);
        }

        if op.starts_with("github_")
            || op.starts_with("linear_")
            || op.starts_with("ci_")
            || op.starts_with("incidents_")
            || op.starts_with("cloud_")
        {
            return self.call_nu_real_op(op, args, span, signals);
        }

        let repo = args.get("repo").and_then(Value::as_str);
        let state = args.get("state").and_then(Value::as_str).map(str::to_string);
        let label = args.get("label").and_then(Value::as_str).map(str::to_string);
        let limit = args
            .get("limit")
            .and_then(Value::as_i64)
            .map(|n| n.max(0) as usize);

        match op {
            "list_issues" => Ok(stream_collection(
                self.nu_index.collections.get("issues"),
                repo,
                true,
                limit,
                span,
                signals,
                move |row| {
                    state.as_deref().map_or(true, |s| nu_str_eq(row, "state", s))
                        && label.as_deref().map_or(true, |l| nu_has_label(row, l))
                },
            )),
            "get_issue" => {
                let number = args.get("number").and_then(Value::as_i64);
                Ok(stream_collection(
                    self.nu_index.collections.get("issues"),
                    repo,
                    false,
                    limit,
                    span,
                    signals,
                    move |row| number.map_or(true, |n| nu_i64_eq(row, "number", n)),
                ))
            }
            "list_prs" => Ok(stream_collection(
                self.nu_index.collections.get("prs"),
                repo,
                false,
                limit,
                span,
                signals,
                move |row| state.as_deref().map_or(true, |s| nu_str_eq(row, "state", s)),
            )),
            "get_pr" => {
                let number = args.get("number").and_then(Value::as_i64);
                Ok(stream_collection(
                    self.nu_index.collections.get("prs"),
                    repo,
                    false,
                    limit,
                    span,
                    signals,
                    move |row| number.map_or(true, |n| nu_i64_eq(row, "number", n)),
                ))
            }
            "list_commits" => Ok(stream_collection(
                self.nu_index.collections.get("commits"),
                repo,
                true,
                limit,
                span,
                signals,
                |_| true,
            )),
            "list_releases" => Ok(stream_collection(
                self.nu_index.collections.get("releases"),
                repo,
                true,
                limit,
                span,
                signals,
                |_| true,
            )),
            "search_code" => {
                let query = args
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                Ok(stream_collection(
                    self.nu_index.collections.get("code"),
                    None,
                    true,
                    limit,
                    span,
                    signals,
                    move |row| {
                        nu_str_contains_ci(row, "text", &query)
                            || nu_str_contains_ci(row, "path", &query)
                    },
                ))
            }
            "get_user" => {
                let login = args.get("login").and_then(Value::as_str).map(str::to_string);
                Ok(stream_collection(
                    self.nu_index.collections.get("users"),
                    None,
                    false,
                    limit,
                    span,
                    signals,
                    move |row| login.as_deref().map_or(true, |l| nu_str_eq(row, "login", l)),
                ))
            }
            "list_users" => Ok(stream_collection(
                self.nu_index.collections.get("users"),
                None,
                true,
                limit,
                span,
                signals,
                |_| true,
            )),
            "repo_stats" => {
                let Some(repo) = repo else {
                    return Err("repo_stats requires --repo".into());
                };
                Ok(PipelineData::value(
                    crate::value::json_to_nu_owned(self.repo_stats(repo), span),
                    None,
                ))
            }
            other => Err(format!("unknown tool op: {other}")),
        }
    }

    fn call_nu_real_op(
        &self,
        op: &str,
        args: &Map<String, Value>,
        span: Span,
        signals: Signals,
    ) -> Result<PipelineData, String> {
        let str_arg = |k: &str| args.get(k).and_then(Value::as_str).map(str::to_string);
        let str_ref = |k: &str| args.get(k).and_then(Value::as_str);
        let bool_arg = |k: &str| args.get(k).and_then(Value::as_bool);
        let limit = args
            .get("limit")
            .and_then(Value::as_i64)
            .map(|n| n.max(0) as usize);
        let req_str = |k: &str| -> Result<&str, String> {
            str_ref(k).ok_or_else(|| format!("{op} requires --{k}"))
        };

        match op {
            "github_list_repos" => {
                let team = str_arg("team");
                Ok(stream_collection(
                    self.nu_index.collections.get("repos"),
                    None,
                    false,
                    limit,
                    span,
                    signals,
                    move |r| team.as_deref().map_or(true, |t| nu_str_eq(r, "team", t)),
                ))
            }
            "github_list_prs" => {
                let repo = str_ref("repo");
                let state = str_arg("state");
                let author = str_arg("author");
                let label = str_arg("label");
                Ok(stream_collection(
                    self.nu_index.collections.get("prs"),
                    repo,
                    true,
                    limit,
                    span,
                    signals,
                    move |p| {
                        state.as_deref().map_or(true, |s| nu_str_eq(p, "state", s))
                            && author.as_deref().map_or(true, |a| nu_str_eq(p, "author", a))
                            && label.as_deref().map_or(true, |l| nu_has_label(p, l))
                    },
                ))
            }
            "github_list_issues" => {
                let repo = str_ref("repo");
                let state = str_arg("state");
                let label = str_arg("label");
                let author = str_arg("author");
                let assignee = str_arg("assignee");
                Ok(stream_collection(
                    self.nu_index.collections.get("issues"),
                    repo,
                    true,
                    limit,
                    span,
                    signals,
                    move |i| {
                        state.as_deref().map_or(true, |s| nu_str_eq(i, "state", s))
                            && label.as_deref().map_or(true, |l| nu_has_label(i, l))
                            && author.as_deref().map_or(true, |a| nu_str_eq(i, "author", a))
                            && assignee
                                .as_deref()
                                .map_or(true, |a| nu_str_eq(i, "assignee", a))
                    },
                ))
            }
            "github_list_commits" => {
                let repo = str_ref("repo");
                let author = str_arg("author");
                let branch = str_arg("branch");
                Ok(stream_collection(
                    self.nu_index.collections.get("commits"),
                    repo,
                    true,
                    limit,
                    span,
                    signals,
                    move |c| {
                        author.as_deref().map_or(true, |a| nu_str_eq(c, "author", a))
                            && branch.as_deref().map_or(true, |b| nu_str_eq(c, "branch", b))
                    },
                ))
            }
            "github_list_releases" => {
                let repo = str_ref("repo");
                Ok(stream_collection(
                    self.nu_index.collections.get("releases"),
                    repo,
                    true,
                    limit,
                    span,
                    signals,
                    |_| true,
                ))
            }
            "github_search_code" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let repo = str_ref("repo");
                Ok(stream_collection(
                    self.nu_index.collections.get("code"),
                    repo,
                    false,
                    limit,
                    span,
                    signals,
                    move |h| nu_str_contains_ci(h, "text", &q) || nu_str_contains_ci(h, "path", &q),
                ))
            }
            "github_list_users" => {
                let team = str_arg("team");
                let role = str_arg("role");
                Ok(stream_collection(
                    self.nu_index.collections.get("users"),
                    None,
                    true,
                    limit,
                    span,
                    signals,
                    move |u| {
                        team.as_deref().map_or(true, |t| nu_str_eq(u, "team", t))
                            && role.as_deref().map_or(true, |r| nu_str_eq(u, "role", r))
                    },
                ))
            }
            "linear_list_tickets" => {
                let team = str_arg("team");
                let service = str_arg("service");
                let status = str_arg("status");
                let priority = str_arg("priority");
                let assignee = str_arg("assignee");
                Ok(stream_collection(
                    self.nu_index.collections.get("tickets"),
                    None,
                    true,
                    limit,
                    span,
                    signals,
                    move |t| {
                        team.as_deref().map_or(true, |x| nu_str_eq(t, "team", x))
                            && service
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(t, "service", x))
                            && status.as_deref().map_or(true, |x| nu_str_eq(t, "status", x))
                            && priority
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(t, "priority", x))
                            && assignee
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(t, "assignee", x))
                    },
                ))
            }
            "linear_search_tickets" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let team = str_arg("team");
                let status = str_arg("status");
                Ok(stream_collection(
                    self.nu_index.collections.get("tickets"),
                    None,
                    false,
                    limit,
                    span,
                    signals,
                    move |t| {
                        team.as_deref().map_or(true, |x| nu_str_eq(t, "team", x))
                            && status.as_deref().map_or(true, |x| nu_str_eq(t, "status", x))
                            && (nu_str_contains_ci(t, "title", &q)
                                || nu_str_contains_ci(t, "description", &q))
                    },
                ))
            }
            "linear_list_projects" => {
                let team = str_arg("team");
                let status = str_arg("status");
                Ok(stream_collection(
                    self.nu_index.collections.get("projects"),
                    None,
                    false,
                    limit,
                    span,
                    signals,
                    move |p| {
                        team.as_deref().map_or(true, |x| nu_str_eq(p, "team", x))
                            && status.as_deref().map_or(true, |x| nu_str_eq(p, "status", x))
                    },
                ))
            }
            "linear_list_cycles" => {
                let team = str_arg("team");
                let active = bool_arg("active");
                Ok(stream_collection(
                    self.nu_index.collections.get("cycles"),
                    None,
                    false,
                    None,
                    span,
                    signals,
                    move |c| {
                        team.as_deref().map_or(true, |x| nu_str_eq(c, "team", x))
                            && active.map_or(true, |a| nu_bool_eq(c, "active", a))
                    },
                ))
            }
            "linear_list_teams" => Ok(stream_collection(
                self.nu_index.collections.get("teams"),
                None,
                false,
                limit,
                span,
                signals,
                |_| true,
            )),
            "linear_list_blocked" => {
                let team = str_arg("team");
                let service = str_arg("service");
                Ok(stream_collection(
                    self.nu_index.collections.get("tickets"),
                    None,
                    false,
                    None,
                    span,
                    signals,
                    move |t| {
                        nu_str_eq(t, "status", "blocked")
                            && team.as_deref().map_or(true, |x| nu_str_eq(t, "team", x))
                            && service
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(t, "service", x))
                    },
                ))
            }
            "ci_list_runs" => {
                let repo = str_ref("repo");
                let workflow = str_arg("workflow");
                let branch = str_arg("branch");
                let status = str_arg("status");
                let commit_sha = str_arg("commit_sha");
                Ok(stream_collection(
                    self.nu_index.collections.get("ci_runs"),
                    repo,
                    true,
                    limit,
                    span,
                    signals,
                    move |r| {
                        workflow
                            .as_deref()
                            .map_or(true, |x| nu_str_eq(r, "workflow", x))
                            && branch.as_deref().map_or(true, |x| nu_str_eq(r, "branch", x))
                            && status.as_deref().map_or(true, |x| nu_str_eq(r, "status", x))
                            && commit_sha
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(r, "commit_sha", x))
                    },
                ))
            }
            "ci_list_failed_runs" => {
                let repo = str_ref("repo");
                let branch = str_arg("branch");
                let workflow = str_arg("workflow");
                Ok(stream_collection(
                    self.nu_index.collections.get("ci_runs"),
                    repo,
                    true,
                    limit,
                    span,
                    signals,
                    move |r| {
                        nu_str_eq(r, "status", "failure")
                            && branch.as_deref().map_or(true, |x| nu_str_eq(r, "branch", x))
                            && workflow
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(r, "workflow", x))
                    },
                ))
            }
            "ci_list_runners" => {
                let status = str_arg("status");
                Ok(stream_collection(
                    self.nu_index.collections.get("runners"),
                    None,
                    false,
                    None,
                    span,
                    signals,
                    move |r| status.as_deref().map_or(true, |s| nu_str_eq(r, "status", s)),
                ))
            }
            "ci_search_logs" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let repo = str_ref("repo");
                Ok(stream_collection(
                    self.nu_index.collections.get("ci_runs"),
                    repo,
                    false,
                    limit,
                    span,
                    signals,
                    move |r| nu_str_contains_ci(r, "log_excerpt", &q),
                ))
            }
            "ci_list_flaky_tests" => {
                let repo = str_ref("repo");
                Ok(stream_collection(
                    self.nu_index.collections.get("flaky_tests"),
                    repo,
                    false,
                    limit,
                    span,
                    signals,
                    |_| true,
                ))
            }
            "incidents_list" => {
                let service = str_arg("service");
                let severity = str_arg("severity");
                let status = str_arg("status");
                Ok(stream_collection(
                    self.nu_index.collections.get("incidents"),
                    None,
                    true,
                    limit,
                    span,
                    signals,
                    move |i| {
                        service
                            .as_deref()
                            .map_or(true, |x| nu_str_eq(i, "service", x))
                            && severity
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(i, "severity", x))
                            && status.as_deref().map_or(true, |x| nu_str_eq(i, "status", x))
                    },
                ))
            }
            "incidents_search" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let severity = str_arg("severity");
                Ok(stream_collection(
                    self.nu_index.collections.get("incidents"),
                    None,
                    false,
                    limit,
                    span,
                    signals,
                    move |i| {
                        severity
                            .as_deref()
                            .map_or(true, |s| nu_str_eq(i, "severity", s))
                            && (nu_str_contains_ci(i, "summary", &q)
                                || nu_str_contains_ci(i, "stack_trace", &q))
                    },
                ))
            }
            "incidents_list_alerts" => {
                let service = str_arg("service");
                let severity = str_arg("severity");
                let status = str_arg("status");
                Ok(stream_collection(
                    self.nu_index.collections.get("alerts"),
                    None,
                    false,
                    limit,
                    span,
                    signals,
                    move |a| {
                        service
                            .as_deref()
                            .map_or(true, |x| nu_str_eq(a, "service", x))
                            && severity
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(a, "severity", x))
                            && status.as_deref().map_or(true, |x| nu_str_eq(a, "status", x))
                    },
                ))
            }
            "cloud_list_services" => {
                let repo = str_ref("repo");
                let team = str_arg("team");
                let health = str_arg("health");
                let tier = str_arg("tier");
                Ok(stream_collection(
                    self.nu_index.collections.get("services"),
                    repo,
                    true,
                    limit,
                    span,
                    signals,
                    move |s| {
                        team.as_deref().map_or(true, |x| nu_str_eq(s, "team", x))
                            && health.as_deref().map_or(true, |x| nu_str_eq(s, "health", x))
                            && tier.as_deref().map_or(true, |x| nu_str_eq(s, "tier", x))
                    },
                ))
            }
            "cloud_list_deploys" => {
                let service = str_arg("service");
                let env = str_arg("env");
                let deployer = str_arg("deployer");
                Ok(stream_collection(
                    self.nu_index.collections.get("deploys"),
                    None,
                    true,
                    limit,
                    span,
                    signals,
                    move |d| {
                        service
                            .as_deref()
                            .map_or(true, |x| nu_str_eq(d, "service", x))
                            && env.as_deref().map_or(true, |x| nu_str_eq(d, "env", x))
                            && deployer
                                .as_deref()
                                .map_or(true, |x| nu_str_eq(d, "deployer", x))
                    },
                ))
            }
            "cloud_list_clusters" => {
                let env = str_arg("env");
                let region = str_arg("region");
                Ok(stream_collection(
                    self.nu_index.collections.get("clusters"),
                    None,
                    false,
                    None,
                    span,
                    signals,
                    move |c| {
                        env.as_deref().map_or(true, |x| nu_str_eq(c, "env", x))
                            && region.as_deref().map_or(true, |x| nu_str_eq(c, "region", x))
                    },
                ))
            }
            "cloud_list_slos" => {
                let service = str_arg("service");
                let team = str_arg("team");
                Ok(stream_collection(
                    self.nu_index.collections.get("slos"),
                    None,
                    false,
                    None,
                    span,
                    signals,
                    move |s| {
                        service
                            .as_deref()
                            .map_or(true, |x| nu_str_eq(s, "service", x))
                            && team.as_deref().map_or(true, |x| nu_str_eq(s, "team", x))
                    },
                ))
            }
            _ => {
                let value = self.call_real_op(op, args)?;
                Ok(json_value_to_pipeline(value, span, signals))
            }
        }
    }

    fn call_nu_fresh(
        &self,
        raw_json: &str,
        op: &str,
        args: &Map<String, Value>,
        span: Span,
        signals: Signals,
    ) -> Result<PipelineData, String> {
        let mut root: Value =
            serde_json::from_str(raw_json).map_err(|e| format!("parsing fresh dataset JSON: {e}"))?;
        let repo = args.get("repo").and_then(Value::as_str).map(str::to_string);
        let state = args.get("state").and_then(Value::as_str).map(str::to_string);
        let label = args.get("label").and_then(Value::as_str).map(str::to_string);
        let limit = args
            .get("limit")
            .and_then(Value::as_i64)
            .map(|n| n.max(0) as usize);
        let max_yield = limit.unwrap_or(usize::MAX);

        match op {
            "list_prs" => {
                let items = take_json_array(&mut root, "prs");
                let iter = items
                    .into_iter()
                    .filter(move |p| {
                        repo.as_deref().map_or(true, |r| p["repo"] == r)
                            && state.as_deref().map_or(true, |s| p["state"] == s)
                    })
                    .take(max_yield)
                    .map(move |item| crate::value::json_to_nu_owned(item, span));
                Ok(PipelineData::list_stream(
                    ListStream::new(iter, span, signals),
                    None,
                ))
            }
            "get_pr" => {
                let number = args.get("number").and_then(Value::as_i64);
                let items = take_json_array(&mut root, "prs");
                let iter = items
                    .into_iter()
                    .filter(move |p| {
                        repo.as_deref().map_or(true, |r| p["repo"] == r)
                            && number.map_or(true, |n| p["number"] == n)
                    })
                    .take(max_yield)
                    .map(move |item| crate::value::json_to_nu_owned(item, span));
                Ok(PipelineData::list_stream(
                    ListStream::new(iter, span, signals),
                    None,
                ))
            }
            "list_issues" => {
                let mut rows = take_json_array(&mut root, "issues");
                rows.retain(|i| {
                    repo.as_deref().map_or(true, |r| i["repo"] == r)
                        && state.as_deref().map_or(true, |s| i["state"] == s)
                        && label.as_deref().map_or(true, |l| {
                            i["labels"]
                                .as_array()
                                .is_some_and(|ls| ls.iter().any(|v| v == l))
                        })
                });
                rows.sort_by_key(|v| v["number"].as_i64().unwrap_or(0));
                if let Some(n) = limit {
                    rows.truncate(n);
                }
                Ok(json_value_to_pipeline(Value::Array(rows), span, signals))
            }
            "get_issue" => {
                let number = args.get("number").and_then(Value::as_i64);
                let items = take_json_array(&mut root, "issues");
                let iter = items
                    .into_iter()
                    .filter(move |i| {
                        repo.as_deref().map_or(true, |r| i["repo"] == r)
                            && number.map_or(true, |n| i["number"] == n)
                    })
                    .take(max_yield)
                    .map(move |item| crate::value::json_to_nu_owned(item, span));
                Ok(PipelineData::list_stream(
                    ListStream::new(iter, span, signals),
                    None,
                ))
            }
            "list_commits" => {
                let mut rows = take_json_array(&mut root, "commits");
                rows.retain(|c| repo.as_deref().map_or(true, |r| c["repo"] == r));
                rows.sort_by(|a, b| {
                    b["date"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["date"].as_str().unwrap_or(""))
                });
                if let Some(n) = limit {
                    rows.truncate(n);
                }
                Ok(json_value_to_pipeline(Value::Array(rows), span, signals))
            }
            "list_releases" => {
                let mut rows = take_json_array(&mut root, "releases");
                rows.retain(|r| repo.as_deref().map_or(true, |x| r["repo"] == x));
                rows.sort_by(|a, b| {
                    b["published_at"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["published_at"].as_str().unwrap_or(""))
                });
                if let Some(n) = limit {
                    rows.truncate(n);
                }
                Ok(json_value_to_pipeline(Value::Array(rows), span, signals))
            }
            "search_code" => {
                let query = args
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let mut rows = take_json_array(&mut root, "code");
                rows.retain(|h| {
                    h["text"]
                        .as_str()
                        .is_some_and(|t| ascii_contains_ignore_case(t, &query))
                        || h["path"]
                            .as_str()
                            .is_some_and(|p| ascii_contains_ignore_case(p, &query))
                });
                rows.sort_by(|a, b| {
                    let ka = (
                        a["repo"].as_str().unwrap_or(""),
                        a["path"].as_str().unwrap_or(""),
                        a["line"].as_i64().unwrap_or(0),
                    );
                    let kb = (
                        b["repo"].as_str().unwrap_or(""),
                        b["path"].as_str().unwrap_or(""),
                        b["line"].as_i64().unwrap_or(0),
                    );
                    ka.cmp(&kb)
                });
                if let Some(n) = limit {
                    rows.truncate(n);
                }
                Ok(json_value_to_pipeline(Value::Array(rows), span, signals))
            }
            "get_user" => {
                let login = args.get("login").and_then(Value::as_str).map(str::to_string);
                let items = take_json_array(&mut root, "users");
                let iter = items
                    .into_iter()
                    .filter(move |u| login.as_deref().map_or(true, |l| u["login"] == l))
                    .take(max_yield)
                    .map(move |item| crate::value::json_to_nu_owned(item, span));
                Ok(PipelineData::list_stream(
                    ListStream::new(iter, span, signals),
                    None,
                ))
            }
            "list_users" => {
                let mut rows = take_json_array(&mut root, "users");
                rows.sort_by_key(|v| v["login"].as_str().unwrap_or("").to_ascii_lowercase());
                if let Some(n) = limit {
                    rows.truncate(n);
                }
                Ok(json_value_to_pipeline(Value::Array(rows), span, signals))
            }
            _ => {
                let temp = Self {
                    data: root,
                    raw_json_fresh: None,
                    nu_index: Arc::new(NuDataIndex::default()),
                    upstreams: None,
                    calls: AtomicUsize::new(0),
                };
                let value = temp.call_impl(op, args)?;
                Ok(json_value_to_pipeline(value, span, signals))
            }
        }
    }

    fn call_impl(&self, op: &str, args: &Map<String, Value>) -> Result<Value, String> {
        if let Some(upstreams) = &self.upstreams {
            return upstreams.call(op, args);
        }
        if let Some(raw_json) = &self.raw_json_fresh {
            let parsed: Value = serde_json::from_str(raw_json)
                .map_err(|e| format!("parsing fresh dataset JSON: {e}"))?;
            let temp = Self {
                data: parsed,
                raw_json_fresh: None,
                nu_index: Arc::new(NuDataIndex::default()),
                upstreams: None,
                calls: AtomicUsize::new(0),
            };
            return temp.call_impl(op, args);
        }
        if op.starts_with("github_")
            || op.starts_with("linear_")
            || op.starts_with("ci_")
            || op.starts_with("incidents_")
            || op.starts_with("cloud_")
        {
            return self.call_real_op(op, args);
        }

        let repo = args.get("repo").and_then(Value::as_str);
        let state = args.get("state").and_then(Value::as_str);
        let label = args.get("label").and_then(Value::as_str);
        let limit = args
            .get("limit")
            .and_then(Value::as_i64)
            .map(|n| n.max(0) as usize);

        let mut rows: Vec<Value> = match op {
            "list_issues" => self
                .issues()
                .iter()
                .filter(|i| {
                    repo.map_or(true, |r| i["repo"] == r)
                        && state.map_or(true, |s| i["state"] == s)
                        && label.map_or(true, |l| {
                            i["labels"]
                                .as_array()
                                .is_some_and(|ls| ls.iter().any(|v| v == l))
                        })
                })
                .cloned()
                .collect(),
            "get_issue" => {
                let number = args.get("number").and_then(Value::as_i64);
                self.issues()
                    .iter()
                    .filter(|i| {
                        repo.map_or(true, |r| i["repo"] == r)
                            && number.map_or(true, |n| i["number"] == n)
                    })
                    .cloned()
                    .collect()
            }
            "list_prs" => self
                .prs()
                .iter()
                .filter(|p| {
                    repo.map_or(true, |r| p["repo"] == r) && state.map_or(true, |s| p["state"] == s)
                })
                .cloned()
                .collect(),
            "get_pr" => {
                let number = args.get("number").and_then(Value::as_i64);
                self.prs()
                    .iter()
                    .filter(|p| {
                        repo.map_or(true, |r| p["repo"] == r)
                            && number.map_or(true, |n| p["number"] == n)
                    })
                    .cloned()
                    .collect()
            }
            "list_commits" => self
                .commits()
                .iter()
                .filter(|c| repo.map_or(true, |r| c["repo"] == r))
                .cloned()
                .collect(),
            "list_releases" => self
                .releases()
                .iter()
                .filter(|r| repo.map_or(true, |x| r["repo"] == x))
                .cloned()
                .collect(),
            "search_code" => {
                let query = args
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                self.code()
                    .iter()
                    .filter(|h| {
                        h["text"]
                            .as_str()
                            .is_some_and(|t| t.to_ascii_lowercase().contains(&query))
                            || h["path"]
                                .as_str()
                                .is_some_and(|p| p.to_ascii_lowercase().contains(&query))
                    })
                    .cloned()
                    .collect()
            }
            "get_user" => {
                let login = args.get("login").and_then(Value::as_str);
                self.users()
                    .iter()
                    .filter(|u| login.map_or(true, |l| u["login"] == l))
                    .cloned()
                    .collect()
            }
            "list_users" => self.users().to_vec(),
            "repo_stats" => {
                let Some(repo) = repo else {
                    return Err("repo_stats requires --repo".into());
                };
                return Ok(self.repo_stats(repo));
            }
            other => return Err(format!("unknown tool op: {other}")),
        };

        match op {
            "list_issues" => rows.sort_by_key(|v| v["number"].as_i64().unwrap_or(0)),
            "list_commits" => rows.sort_by(|a, b| {
                b["date"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(a["date"].as_str().unwrap_or(""))
            }),
            "list_releases" => rows.sort_by(|a, b| {
                b["published_at"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(a["published_at"].as_str().unwrap_or(""))
            }),
            "list_users" => {
                rows.sort_by_key(|v| v["login"].as_str().unwrap_or("").to_ascii_lowercase())
            }
            "search_code" => rows.sort_by(|a, b| {
                let ka = (
                    a["repo"].as_str().unwrap_or(""),
                    a["path"].as_str().unwrap_or(""),
                    a["line"].as_i64().unwrap_or(0),
                );
                let kb = (
                    b["repo"].as_str().unwrap_or(""),
                    b["path"].as_str().unwrap_or(""),
                    b["line"].as_i64().unwrap_or(0),
                );
                ka.cmp(&kb)
            }),
            _ => {}
        }

        if let Some(limit) = limit {
            rows.truncate(limit);
        }

        // Historical convention: list/get ops return a table (array), single-fetch ops
        // still return an array for predictability. repo_stats returns one object.
        Ok(Value::Array(rows))
    }

    pub fn repo_stats(&self, repo: &str) -> Value {
        let issues: Vec<&Value> = self.issues().iter().filter(|i| i["repo"] == repo).collect();
        let prs: Vec<&Value> = self.prs().iter().filter(|p| p["repo"] == repo).collect();
        json!({
            "repo": repo,
            "open_issues": issues.iter().filter(|i| i["state"] == "open").count(),
            "closed_issues": issues.iter().filter(|i| i["state"] == "closed").count(),
            "open_prs": prs.iter().filter(|p| p["state"] == "open").count(),
            "commits": self.commits().iter().filter(|c| c["repo"] == repo).count(),
        })
    }

    fn slice(&self, key: &str) -> &[Value] {
        self.data
            .get(key)
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    fn call_real_op(&self, op: &str, args: &Map<String, Value>) -> Result<Value, String> {
        let str_arg = |k: &str| args.get(k).and_then(Value::as_str);
        let int_arg = |k: &str| args.get(k).and_then(Value::as_i64);
        let bool_arg = |k: &str| args.get(k).and_then(Value::as_bool);
        let limit = int_arg("limit").map(|n| n.max(0) as usize);
        let apply_limit = |mut rows: Vec<Value>| -> Value {
            if let Some(n) = limit {
                rows.truncate(n);
            }
            Value::Array(rows)
        };
        let req_str = |k: &str| -> Result<&str, String> {
            str_arg(k).ok_or_else(|| format!("{op} requires --{k}"))
        };
        let req_int = |k: &str| -> Result<i64, String> {
            int_arg(k).ok_or_else(|| format!("{op} requires --{k}"))
        };
        let has_label = |v: &Value, lbl: &str| -> bool {
            v.get("labels")
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|x| x.as_str() == Some(lbl)))
        };

        match op {
            // ---------------- github (14) ----------------
            "github_list_repos" => {
                let team = str_arg("team");
                let rows = self
                    .slice("repos")
                    .iter()
                    .filter(|r| team.map_or(true, |t| r["team"] == t))
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }
            "github_get_repo" => {
                let repo = req_str("repo")?;
                let base = self
                    .slice("repos")
                    .iter()
                    .find(|r| r["repo"] == repo)
                    .cloned()
                    .ok_or_else(|| format!("repo not found: {repo}"))?;
                let mut obj = base.as_object().cloned().unwrap_or_default();
                let open_issues = self
                    .slice("issues")
                    .iter()
                    .filter(|i| i["repo"] == repo && i["state"] == "open")
                    .count();
                let open_prs = self
                    .slice("prs")
                    .iter()
                    .filter(|p| p["repo"] == repo && p["state"] == "open")
                    .count();
                let commits = self
                    .slice("commits")
                    .iter()
                    .filter(|c| c["repo"] == repo)
                    .count();
                obj.insert("open_issues".into(), json!(open_issues));
                obj.insert("open_prs".into(), json!(open_prs));
                obj.insert("commits".into(), json!(commits));
                Ok(Value::Object(obj))
            }
            "github_list_prs" => {
                let repo = str_arg("repo");
                let state = str_arg("state");
                let author = str_arg("author");
                let label = str_arg("label");
                let mut rows: Vec<Value> = self
                    .slice("prs")
                    .iter()
                    .filter(|p| {
                        repo.map_or(true, |r| p["repo"] == r)
                            && state.map_or(true, |s| p["state"] == s)
                            && author.map_or(true, |a| p["author"] == a)
                            && label.map_or(true, |l| has_label(p, l))
                    })
                    .cloned()
                    .collect();
                rows.sort_by_key(|v| v["number"].as_i64().unwrap_or(0));
                Ok(apply_limit(rows))
            }
            "github_get_pr" => {
                let repo = req_str("repo")?;
                let number = req_int("number")?;
                self.slice("prs")
                    .iter()
                    .find(|p| p["repo"] == repo && p["number"] == number)
                    .cloned()
                    .ok_or_else(|| format!("PR not found: {repo}#{number}"))
            }
            "github_list_pr_reviews" => {
                let repo = req_str("repo")?;
                let number = req_int("number")?;
                let pr = self
                    .slice("prs")
                    .iter()
                    .find(|p| p["repo"] == repo && p["number"] == number)
                    .ok_or_else(|| format!("PR not found: {repo}#{number}"))?;
                Ok(pr.get("comments").cloned().unwrap_or_else(|| json!([])))
            }
            "github_list_issues" => {
                let repo = str_arg("repo");
                let state = str_arg("state");
                let label = str_arg("label");
                let author = str_arg("author");
                let assignee = str_arg("assignee");
                let mut rows: Vec<Value> = self
                    .slice("issues")
                    .iter()
                    .filter(|i| {
                        repo.map_or(true, |r| i["repo"] == r)
                            && state.map_or(true, |s| i["state"] == s)
                            && label.map_or(true, |l| has_label(i, l))
                            && author.map_or(true, |a| i["author"] == a)
                            && assignee.map_or(true, |a| i["assignee"] == a)
                    })
                    .cloned()
                    .collect();
                rows.sort_by_key(|v| v["number"].as_i64().unwrap_or(0));
                Ok(apply_limit(rows))
            }
            "github_get_issue" => {
                let repo = req_str("repo")?;
                let number = req_int("number")?;
                self.slice("issues")
                    .iter()
                    .find(|i| i["repo"] == repo && i["number"] == number)
                    .cloned()
                    .ok_or_else(|| format!("issue not found: {repo}#{number}"))
            }
            "github_list_commits" => {
                let repo = str_arg("repo");
                let author = str_arg("author");
                let branch = str_arg("branch");
                let mut rows: Vec<Value> = self
                    .slice("commits")
                    .iter()
                    .filter(|c| {
                        repo.map_or(true, |r| c["repo"] == r)
                            && author.map_or(true, |a| c["author"] == a)
                            && branch.map_or(true, |b| c["branch"] == b)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    b["date"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["date"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "github_get_commit" => {
                let repo = req_str("repo")?;
                let sha = req_str("sha")?;
                self.slice("commits")
                    .iter()
                    .find(|c| c["repo"] == repo && c["sha"] == sha)
                    .cloned()
                    .ok_or_else(|| format!("commit not found: {repo}@{sha}"))
            }
            "github_list_branches" => {
                let repo = req_str("repo")?;
                let main_sha = self
                    .slice("commits")
                    .iter()
                    .find(|c| c["repo"] == repo)
                    .and_then(|c| c["sha"].as_str())
                    .unwrap_or("000000000000");
                let mut rows = vec![json!({
                    "repo": repo,
                    "name": "main",
                    "head_sha": main_sha,
                    "protected": true
                })];
                let mut seen = HashSet::new();
                seen.insert("main".to_string());
                for pr in self.slice("prs").iter().filter(|p| p["repo"] == repo && p["state"] == "open") {
                    if let Some(branch) = pr["branch"].as_str() {
                        if seen.insert(branch.to_string()) {
                            rows.push(json!({
                                "repo": repo,
                                "name": branch,
                                "head_sha": pr["head_sha"],
                                "protected": false
                            }));
                        }
                    }
                }
                Ok(Value::Array(rows))
            }
            "github_list_releases" => {
                let repo = str_arg("repo");
                let mut rows: Vec<Value> = self
                    .slice("releases")
                    .iter()
                    .filter(|r| repo.map_or(true, |x| r["repo"] == x))
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    b["published_at"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["published_at"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "github_search_code" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let repo = str_arg("repo");
                let rows = self
                    .slice("code")
                    .iter()
                    .filter(|h| {
                        repo.map_or(true, |r| h["repo"] == r)
                            && (h["text"]
                                .as_str()
                                .is_some_and(|t| t.to_ascii_lowercase().contains(&q))
                                || h["path"]
                                    .as_str()
                                    .is_some_and(|p| p.to_ascii_lowercase().contains(&q)))
                    })
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }
            "github_list_users" => {
                let team = str_arg("team");
                let role = str_arg("role");
                let mut rows: Vec<Value> = self
                    .slice("users")
                    .iter()
                    .filter(|u| {
                        team.map_or(true, |t| u["team"] == t)
                            && role.map_or(true, |r| u["role"] == r)
                    })
                    .cloned()
                    .collect();
                rows.sort_by_key(|v| v["login"].as_str().unwrap_or("").to_ascii_lowercase());
                Ok(apply_limit(rows))
            }
            "github_get_user" => {
                let login = req_str("login")?;
                self.slice("users")
                    .iter()
                    .find(|u| u["login"] == login)
                    .cloned()
                    .ok_or_else(|| format!("user not found: {login}"))
            }

            // ---------------- linear (12) ----------------
            "linear_list_tickets" => {
                let team = str_arg("team");
                let service = str_arg("service");
                let status = str_arg("status");
                let priority = str_arg("priority");
                let assignee = str_arg("assignee");
                let mut rows: Vec<Value> = self
                    .slice("tickets")
                    .iter()
                    .filter(|t| {
                        team.map_or(true, |x| t["team"] == x)
                            && service.map_or(true, |x| t["service"] == x)
                            && status.map_or(true, |x| t["status"] == x)
                            && priority.map_or(true, |x| t["priority"] == x)
                            && assignee.map_or(true, |x| t["assignee"] == x)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    a["id"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(b["id"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "linear_get_ticket" => {
                let id = req_str("id")?;
                self.slice("tickets")
                    .iter()
                    .find(|t| t["id"] == id)
                    .cloned()
                    .ok_or_else(|| format!("ticket not found: {id}"))
            }
            "linear_search_tickets" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let team = str_arg("team");
                let status = str_arg("status");
                let rows = self
                    .slice("tickets")
                    .iter()
                    .filter(|t| {
                        team.map_or(true, |x| t["team"] == x)
                            && status.map_or(true, |x| t["status"] == x)
                            && (t["title"]
                                .as_str()
                                .is_some_and(|s| s.to_ascii_lowercase().contains(&q))
                                || t["description"]
                                    .as_str()
                                    .is_some_and(|s| s.to_ascii_lowercase().contains(&q)))
                    })
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }
            "linear_list_comments" => {
                let id = req_str("ticket_id")?;
                let tk = self
                    .slice("tickets")
                    .iter()
                    .find(|t| t["id"] == id)
                    .ok_or_else(|| format!("ticket not found: {id}"))?;
                Ok(tk.get("comments").cloned().unwrap_or_else(|| json!([])))
            }
            "linear_list_projects" => {
                let team = str_arg("team");
                let status = str_arg("status");
                let rows = self
                    .slice("projects")
                    .iter()
                    .filter(|p| {
                        team.map_or(true, |x| p["team"] == x)
                            && status.map_or(true, |x| p["status"] == x)
                    })
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }
            "linear_get_project" => {
                let id = req_str("id")?;
                self.slice("projects")
                    .iter()
                    .find(|p| p["id"] == id)
                    .cloned()
                    .ok_or_else(|| format!("project not found: {id}"))
            }
            "linear_list_cycles" => {
                let team = str_arg("team");
                let active = bool_arg("active");
                let rows = self
                    .slice("cycles")
                    .iter()
                    .filter(|c| {
                        team.map_or(true, |x| c["team"] == x)
                            && active.map_or(true, |a| c["active"].as_bool() == Some(a))
                    })
                    .cloned()
                    .collect();
                Ok(Value::Array(rows))
            }
            "linear_list_teams" => Ok(apply_limit(self.slice("teams").to_vec())),
            "linear_get_team" => {
                let team = req_str("team")?;
                self.slice("teams")
                    .iter()
                    .find(|t| t["key"] == team)
                    .cloned()
                    .ok_or_else(|| format!("team not found: {team}"))
            }
            "linear_list_labels" => {
                let team = str_arg("team");
                let mut counts: BTreeMap<String, usize> = BTreeMap::new();
                for t in self
                    .slice("tickets")
                    .iter()
                    .filter(|t| team.map_or(true, |x| t["team"] == x))
                {
                    if let Some(arr) = t["labels"].as_array() {
                        for l in arr {
                            if let Some(s) = l.as_str() {
                                *counts.entry(s.to_string()).or_insert(0) += 1;
                            }
                        }
                    }
                }
                let mut rows: Vec<(String, usize)> = counts.into_iter().collect();
                rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                Ok(Value::Array(
                    rows.into_iter()
                        .map(|(label, count)| json!({"label": label, "count": count}))
                        .collect(),
                ))
            }
            "linear_list_blocked" => {
                let team = str_arg("team");
                let service = str_arg("service");
                let rows = self
                    .slice("tickets")
                    .iter()
                    .filter(|t| {
                        t["status"] == "blocked"
                            && team.map_or(true, |x| t["team"] == x)
                            && service.map_or(true, |x| t["service"] == x)
                    })
                    .cloned()
                    .collect();
                Ok(Value::Array(rows))
            }
            "linear_team_backlog_stats" => {
                let team = req_str("team")?;
                let tks: Vec<&Value> = self
                    .slice("tickets")
                    .iter()
                    .filter(|t| t["team"] == team)
                    .collect();
                Ok(json!({
                    "team": team,
                    "total": tks.len(),
                    "open": tks.iter().filter(|t| t["status"] == "open").count(),
                    "in_progress": tks.iter().filter(|t| t["status"] == "in_progress").count(),
                    "blocked": tks.iter().filter(|t| t["status"] == "blocked").count(),
                    "done": tks.iter().filter(|t| t["status"] == "done").count(),
                    "urgent": tks.iter().filter(|t| t["priority"] == "urgent").count(),
                    "high": tks.iter().filter(|t| t["priority"] == "high").count(),
                }))
            }

            // ---------------- ci (12) ----------------
            "ci_list_runs" => {
                let repo = str_arg("repo");
                let workflow = str_arg("workflow");
                let branch = str_arg("branch");
                let status = str_arg("status");
                let commit_sha = str_arg("commit_sha");
                let mut rows: Vec<Value> = self
                    .slice("ci_runs")
                    .iter()
                    .filter(|r| {
                        repo.map_or(true, |x| r["repo"] == x)
                            && workflow.map_or(true, |x| r["workflow"] == x)
                            && branch.map_or(true, |x| r["branch"] == x)
                            && status.map_or(true, |x| r["status"] == x)
                            && commit_sha.map_or(true, |x| r["commit_sha"] == x)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    b["created_at"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["created_at"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "ci_get_run" => {
                let id = req_str("id")?;
                self.slice("ci_runs")
                    .iter()
                    .find(|r| r["id"] == id)
                    .cloned()
                    .ok_or_else(|| format!("CI run not found: {id}"))
            }
            "ci_get_run_logs" => {
                let id = req_str("id")?;
                let run = self
                    .slice("ci_runs")
                    .iter()
                    .find(|r| r["id"] == id)
                    .ok_or_else(|| format!("CI run not found: {id}"))?;
                Ok(json!({
                    "id": run["id"],
                    "repo": run["repo"],
                    "workflow": run["workflow"],
                    "status": run["status"],
                    "failed_job": run["failed_job"],
                    "log_excerpt": run["log_excerpt"],
                }))
            }
            "ci_list_jobs" => {
                let run_id = req_str("run_id")?;
                let run = self
                    .slice("ci_runs")
                    .iter()
                    .find(|r| r["id"] == run_id)
                    .ok_or_else(|| format!("CI run not found: {run_id}"))?;
                let dur = run["duration_sec"].as_i64().unwrap_or(120);
                let failed_job = run["failed_job"].as_str();
                let mut jobs = vec![
                    json!({"run_id": run_id, "job": "checkout-and-build", "status": "success", "duration_sec": dur / 3}),
                    json!({"run_id": run_id, "job": "lint", "status": "success", "duration_sec": dur / 6}),
                ];
                if let Some(fj) = failed_job {
                    jobs.push(json!({"run_id": run_id, "job": fj, "status": "failure", "duration_sec": dur / 2}));
                } else {
                    jobs.push(json!({"run_id": run_id, "job": "test-suite", "status": run["status"], "duration_sec": dur / 2}));
                }
                Ok(Value::Array(jobs))
            }
            "ci_list_workflows" => {
                let repo = str_arg("repo");
                let mut stats: BTreeMap<String, (usize, usize)> = BTreeMap::new();
                for r in self
                    .slice("ci_runs")
                    .iter()
                    .filter(|r| repo.map_or(true, |x| r["repo"] == x))
                {
                    if let Some(wf) = r["workflow"].as_str() {
                        let entry = stats.entry(wf.to_string()).or_insert((0, 0));
                        entry.0 += 1;
                        if r["status"] == "success" {
                            entry.1 += 1;
                        }
                    }
                }
                let rows = stats
                    .into_iter()
                    .map(|(workflow, (total, ok))| {
                        let pass_rate = if total == 0 {
                            0.0
                        } else {
                            ((ok as f64 / total as f64) * 1000.0).round() / 10.0
                        };
                        json!({"workflow": workflow, "total_runs": total, "pass_rate": pass_rate})
                    })
                    .collect();
                Ok(Value::Array(rows))
            }
            "ci_get_latest_run" => {
                let repo = str_arg("repo");
                let commit_sha = str_arg("commit_sha");
                let branch = str_arg("branch");
                let workflow = str_arg("workflow");
                let latest = self
                    .slice("ci_runs")
                    .iter()
                    .filter(|r| {
                        repo.map_or(true, |x| r["repo"] == x)
                            && commit_sha.map_or(true, |x| r["commit_sha"] == x)
                            && branch.map_or(true, |x| r["branch"] == x)
                            && workflow.map_or(true, |x| r["workflow"] == x)
                    })
                    .max_by(|a, b| {
                        a["created_at"]
                            .as_str()
                            .unwrap_or("")
                            .cmp(b["created_at"].as_str().unwrap_or(""))
                    })
                    .cloned()
                    .unwrap_or(Value::Null);
                Ok(latest)
            }
            "ci_list_failed_runs" => {
                let repo = str_arg("repo");
                let branch = str_arg("branch");
                let workflow = str_arg("workflow");
                let mut rows: Vec<Value> = self
                    .slice("ci_runs")
                    .iter()
                    .filter(|r| {
                        r["status"] == "failure"
                            && repo.map_or(true, |x| r["repo"] == x)
                            && branch.map_or(true, |x| r["branch"] == x)
                            && workflow.map_or(true, |x| r["workflow"] == x)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    b["created_at"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["created_at"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "ci_list_artifacts" => {
                let run_id = req_str("run_id")?;
                let run = self
                    .slice("ci_runs")
                    .iter()
                    .find(|r| r["id"] == run_id)
                    .ok_or_else(|| format!("CI run not found: {run_id}"))?;
                let mut arts = vec![json!({"run_id": run_id, "name": "test-results.xml", "size_kb": 184})];
                if run["status"] == "failure" {
                    arts.push(json!({"run_id": run_id, "name": "failure-diagnostics.tar.gz", "size_kb": 2410}));
                }
                Ok(Value::Array(arts))
            }
            "ci_list_runners" => {
                let status = str_arg("status");
                let rows = self
                    .slice("runners")
                    .iter()
                    .filter(|r| status.map_or(true, |s| r["status"] == s))
                    .cloned()
                    .collect();
                Ok(Value::Array(rows))
            }
            "ci_search_logs" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let repo = str_arg("repo");
                let rows = self
                    .slice("ci_runs")
                    .iter()
                    .filter(|r| {
                        repo.map_or(true, |x| r["repo"] == x)
                            && r["log_excerpt"]
                                .as_str()
                                .is_some_and(|l| l.to_ascii_lowercase().contains(&q))
                    })
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }
            "ci_workflow_stats" => {
                let workflow = req_str("workflow")?;
                let branch = str_arg("branch");
                let runs: Vec<&Value> = self
                    .slice("ci_runs")
                    .iter()
                    .filter(|r| {
                        r["workflow"] == workflow && branch.map_or(true, |b| r["branch"] == b)
                    })
                    .collect();
                let total = runs.len();
                let success = runs.iter().filter(|r| r["status"] == "success").count();
                let failure = runs.iter().filter(|r| r["status"] == "failure").count();
                let avg_duration = if total == 0 {
                    0
                } else {
                    let sum: i64 = runs
                        .iter()
                        .filter_map(|r| r["duration_sec"].as_i64())
                        .sum();
                    ((sum as f64) / (total as f64)).round() as i64
                };
                Ok(json!({
                    "workflow": workflow,
                    "total_runs": total,
                    "success_runs": success,
                    "failure_runs": failure,
                    "avg_duration_sec": avg_duration,
                }))
            }
            "ci_list_flaky_tests" => {
                let repo = str_arg("repo");
                let rows = self
                    .slice("flaky_tests")
                    .iter()
                    .filter(|t| repo.map_or(true, |r| t["repo"] == r))
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }

            // ---------------- incidents (11) ----------------
            "incidents_list" => {
                let service = str_arg("service");
                let severity = str_arg("severity");
                let status = str_arg("status");
                let mut rows: Vec<Value> = self
                    .slice("incidents")
                    .iter()
                    .filter(|i| {
                        service.map_or(true, |x| i["service"] == x)
                            && severity.map_or(true, |x| i["severity"] == x)
                            && status.map_or(true, |x| i["status"] == x)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    b["started_at"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["started_at"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "incidents_get" => {
                let id = req_str("id")?;
                self.slice("incidents")
                    .iter()
                    .find(|i| i["id"] == id)
                    .cloned()
                    .ok_or_else(|| format!("incident not found: {id}"))
            }
            "incidents_search" => {
                let q = req_str("query")?.to_ascii_lowercase();
                let severity = str_arg("severity");
                let rows = self
                    .slice("incidents")
                    .iter()
                    .filter(|i| {
                        severity.map_or(true, |s| i["severity"] == s)
                            && (i["summary"]
                                .as_str()
                                .is_some_and(|s| s.to_ascii_lowercase().contains(&q))
                                || i["stack_trace"]
                                    .as_str()
                                    .is_some_and(|s| s.to_ascii_lowercase().contains(&q)))
                    })
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }
            "incidents_get_timeline" => {
                let id = req_str("id")?;
                let inc = self
                    .slice("incidents")
                    .iter()
                    .find(|i| i["id"] == id)
                    .ok_or_else(|| format!("incident not found: {id}"))?;
                let mut events = vec![json!({
                    "timestamp": inc["started_at"],
                    "actor": "pager-bot",
                    "note": format!("Incident {} opened on {} ({})", id, inc["service"].as_str().unwrap_or(""), inc["severity"].as_str().unwrap_or(""))
                })];
                events.push(json!({
                    "timestamp": inc["started_at"],
                    "actor": inc["commander"],
                    "note": "Incident commander acknowledged and began triage"
                }));
                if let Some(res) = inc["resolved_at"].as_str() {
                    events.push(json!({
                        "timestamp": res,
                        "actor": inc["commander"],
                        "note": "Service recovered and incident marked resolved"
                    }));
                }
                Ok(json!({"id": id, "events": events}))
            }
            "incidents_list_postmortems" => {
                let service = str_arg("service");
                let severity = str_arg("severity");
                let rows = self
                    .slice("incidents")
                    .iter()
                    .filter(|i| {
                        i["status"] == "resolved"
                            && service.map_or(true, |x| i["service"] == x)
                            && severity.map_or(true, |x| i["severity"] == x)
                    })
                    .map(|i| {
                        json!({
                            "incident_id": i["id"],
                            "service": i["service"],
                            "severity": i["severity"],
                            "duration_min": i["duration_min"],
                            "root_cause": i["summary"],
                        })
                    })
                    .collect();
                Ok(apply_limit(rows))
            }
            "incidents_list_alerts" => {
                let service = str_arg("service");
                let severity = str_arg("severity");
                let status = str_arg("status");
                let rows = self
                    .slice("alerts")
                    .iter()
                    .filter(|a| {
                        service.map_or(true, |x| a["service"] == x)
                            && severity.map_or(true, |x| a["severity"] == x)
                            && status.map_or(true, |x| a["status"] == x)
                    })
                    .cloned()
                    .collect();
                Ok(apply_limit(rows))
            }
            "incidents_get_oncall" => {
                let team = str_arg("team");
                let service = str_arg("service");
                let rows = self
                    .slice("services")
                    .iter()
                    .filter(|s| {
                        team.map_or(true, |x| s["team"] == x)
                            && service.map_or(true, |x| s["name"] == x)
                    })
                    .map(|s| json!({"service": s["name"], "team": s["team"], "oncall": s["oncall"]}))
                    .collect();
                Ok(Value::Array(rows))
            }
            "incidents_list_schedules" => {
                let team = str_arg("team");
                let rows = self
                    .slice("teams")
                    .iter()
                    .filter(|t| team.map_or(true, |x| t["key"] == x))
                    .map(|t| {
                        let key = t["key"].as_str().unwrap_or("");
                        let members: Vec<&str> = self
                            .slice("users")
                            .iter()
                            .filter(|u| u["team"] == key)
                            .filter_map(|u| u["login"].as_str())
                            .collect();
                        json!({
                            "team": key,
                            "primary": members.first().copied().unwrap_or(""),
                            "secondary": members.get(1).copied().unwrap_or(""),
                            "slack_channel": t["slack_channel"],
                        })
                    })
                    .collect();
                Ok(Value::Array(rows))
            }
            "incidents_list_escalations" => {
                let service = str_arg("service");
                let rows = self
                    .slice("services")
                    .iter()
                    .filter(|s| service.map_or(true, |x| s["name"] == x))
                    .map(|s| {
                        let team = s["team"].as_str().unwrap_or("");
                        let lead = self
                            .slice("teams")
                            .iter()
                            .find(|t| t["key"] == team)
                            .and_then(|t| t["lead"].as_str())
                            .unwrap_or("");
                        json!({
                            "service": s["name"],
                            "team": team,
                            "tier": s["tier"],
                            "primary": s["oncall"],
                            "lead": lead,
                        })
                    })
                    .collect();
                Ok(Value::Array(rows))
            }
            "incidents_service_metrics" => {
                let service = req_str("service")?;
                let incs: Vec<&Value> = self
                    .slice("incidents")
                    .iter()
                    .filter(|i| i["service"] == service)
                    .collect();
                let total = incs.len();
                let p1_p2_count = incs
                    .iter()
                    .filter(|i| i["severity"] == "P1" || i["severity"] == "P2")
                    .count();
                let open_count = incs
                    .iter()
                    .filter(|i| i["status"] == "open" || i["status"] == "investigating")
                    .count();
                let avg_duration_min = if total == 0 {
                    0.0
                } else {
                    let sum: i64 = incs
                        .iter()
                        .filter_map(|i| i["duration_min"].as_i64())
                        .sum();
                    ((sum as f64 / total as f64) * 10.0).round() / 10.0
                };
                Ok(json!({
                    "service": service,
                    "total": total,
                    "p1_p2_count": p1_p2_count,
                    "open_count": open_count,
                    "avg_duration_min": avg_duration_min,
                }))
            }
            "incidents_list_severities" => {
                let rows = ["P1", "P2", "P3", "P4"]
                    .iter()
                    .map(|sev| {
                        let matching: Vec<&Value> = self
                            .slice("incidents")
                            .iter()
                            .filter(|i| i["severity"] == *sev)
                            .collect();
                        let open = matching
                            .iter()
                            .filter(|i| i["status"] == "open" || i["status"] == "investigating")
                            .count();
                        json!({
                            "severity": sev,
                            "total": matching.len(),
                            "open": open,
                            "resolved": matching.len().saturating_sub(open),
                        })
                    })
                    .collect();
                Ok(Value::Array(rows))
            }

            // ---------------- cloud (11) ----------------
            "cloud_list_services" => {
                let team = str_arg("team");
                let health = str_arg("health");
                let tier = str_arg("tier");
                let repo = str_arg("repo");
                let mut rows: Vec<Value> = self
                    .slice("services")
                    .iter()
                    .filter(|s| {
                        team.map_or(true, |x| s["team"] == x)
                            && health.map_or(true, |x| s["health"] == x)
                            && tier.map_or(true, |x| s["tier"] == x)
                            && repo.map_or(true, |x| s["repo"] == x)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    a["name"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(b["name"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "cloud_get_service" => {
                let service = req_str("service")?;
                self.slice("services")
                    .iter()
                    .find(|s| s["name"] == service)
                    .cloned()
                    .ok_or_else(|| format!("service not found: {service}"))
            }
            "cloud_list_deploys" => {
                let service = str_arg("service");
                let env = str_arg("env");
                let deployer = str_arg("deployer");
                let mut rows: Vec<Value> = self
                    .slice("deploys")
                    .iter()
                    .filter(|d| {
                        service.map_or(true, |x| d["service"] == x)
                            && env.map_or(true, |x| d["env"] == x)
                            && deployer.map_or(true, |x| d["deployer"] == x)
                    })
                    .cloned()
                    .collect();
                rows.sort_by(|a, b| {
                    b["deployed_at"]
                        .as_str()
                        .unwrap_or("")
                        .cmp(a["deployed_at"].as_str().unwrap_or(""))
                });
                Ok(apply_limit(rows))
            }
            "cloud_get_deploy" => {
                let id = req_str("id")?;
                self.slice("deploys")
                    .iter()
                    .find(|d| d["id"] == id)
                    .cloned()
                    .ok_or_else(|| format!("deploy not found: {id}"))
            }
            "cloud_list_environments" => {
                let _service = str_arg("service");
                let mut by_env: BTreeMap<String, Vec<String>> = BTreeMap::new();
                for c in self.slice("clusters") {
                    if let (Some(env), Some(region)) = (c["env"].as_str(), c["region"].as_str()) {
                        by_env
                            .entry(env.to_string())
                            .or_default()
                            .push(region.to_string());
                    }
                }
                let rows = by_env
                    .into_iter()
                    .map(|(env, regions)| {
                        json!({"env": env, "clusters": regions.len(), "regions": regions})
                    })
                    .collect();
                Ok(Value::Array(rows))
            }
            "cloud_get_service_health" => {
                let service = req_str("service")?;
                let svc = self
                    .slice("services")
                    .iter()
                    .find(|s| s["name"] == service)
                    .ok_or_else(|| format!("service not found: {service}"))?;
                Ok(json!({
                    "name": svc["name"],
                    "team": svc["team"],
                    "health": svc["health"],
                    "cpu_pct": svc["cpu_pct"],
                    "mem_pct": svc["mem_pct"],
                    "region": svc["region"],
                }))
            }
            "cloud_list_clusters" => {
                let env = str_arg("env");
                let region = str_arg("region");
                let rows = self
                    .slice("clusters")
                    .iter()
                    .filter(|c| {
                        env.map_or(true, |x| c["env"] == x)
                            && region.map_or(true, |x| c["region"] == x)
                    })
                    .cloned()
                    .collect();
                Ok(Value::Array(rows))
            }
            "cloud_list_slos" => {
                let service = str_arg("service");
                let team = str_arg("team");
                let rows = self
                    .slice("slos")
                    .iter()
                    .filter(|s| {
                        service.map_or(true, |x| s["service"] == x)
                            && team.map_or(true, |x| s["team"] == x)
                    })
                    .cloned()
                    .collect();
                Ok(Value::Array(rows))
            }
            "cloud_get_metrics" => {
                let service = req_str("service")?;
                let svc = self
                    .slice("services")
                    .iter()
                    .find(|s| s["name"] == service)
                    .ok_or_else(|| format!("service not found: {service}"))?;
                let slo = self.slice("slos").iter().find(|s| s["service"] == service);
                Ok(json!({
                    "service": service,
                    "health": svc["health"],
                    "cpu_pct": svc["cpu_pct"],
                    "mem_pct": svc["mem_pct"],
                    "slo_current_pct": slo.map(|s| s["current_pct"].clone()).unwrap_or(Value::Null),
                    "error_budget_remaining_pct": slo.map(|s| s["error_budget_remaining_pct"].clone()).unwrap_or(Value::Null),
                }))
            }
            "cloud_list_configs" => {
                let service = req_str("service")?;
                let env = str_arg("env").unwrap_or("prod");
                Ok(json!([
                    {"service": service, "env": env, "key": "LOG_LEVEL", "value": if env == "prod" { "info" } else { "debug" }},
                    {"service": service, "env": env, "key": "MAX_CONCURRENCY", "value": "256"},
                    {"service": service, "env": env, "key": "REQUEST_TIMEOUT_MS", "value": "5000"},
                ]))
            }
            "cloud_list_dependencies" => {
                let service = str_arg("service");
                let rows = self
                    .slice("services")
                    .iter()
                    .filter(|s| service.map_or(true, |x| s["name"] == x))
                    .map(|s| {
                        let name = s["name"].as_str().unwrap_or("");
                        let deps: Vec<&str> = match name {
                            "auth-gateway" | "secret-vault" => vec![],
                            "edge-proxy" => vec!["auth-gateway", "rate-limiter"],
                            "checkout-svc" => vec!["auth-gateway", "ledger-core", "tax-engine"],
                            "web-app" | "admin-portal" => vec!["edge-proxy", "user-profile"],
                            _ => vec!["auth-gateway", "config-hub"],
                        };
                        json!({"service": name, "depends_on": deps})
                    })
                    .collect();
                Ok(Value::Array(rows))
            }

            other => Err(format!("unknown tool op: {other}")),
        }
    }

    fn issues(&self) -> &[Value] {
        self.slice("issues")
    }
    fn prs(&self) -> &[Value] {
        self.slice("prs")
    }
    fn commits(&self) -> &[Value] {
        self.slice("commits")
    }
    fn releases(&self) -> &[Value] {
        self.slice("releases")
    }
    fn code(&self) -> &[Value] {
        self.slice("code")
    }
    fn users(&self) -> &[Value] {
        self.slice("users")
    }
}

pub fn load_tasks() -> Result<Vec<Task>> {
    load_tasks_for_suite(Suite::Default)
}

pub fn load_tasks_for_suite(suite: Suite) -> Result<Vec<Task>> {
    let path = match suite {
        Suite::Default => format!("{MANIFEST_DIR}/bench/tasks.json"),
        Suite::Real => format!("{MANIFEST_DIR}/bench/real_tasks.json"),
    };
    let text = fs::read_to_string(&path).with_context(|| format!("reading {path}"))?;
    Ok(serde_json::from_str(&text)?)
}

/// Concise cheat sheet covering the sandboxed Nushell subset.
pub const NU_CHEAT_SHEET: &str = "\
Quote strings (\"acme/api\"); lists [\"a\" \"b\"], records {a: 1}, let x = (...), pipe | ($in).
Batch: use par-each for independent API calls (default 10s timeout); each {|r| ...} | flatten.
Verbs: where, select, get, reject, sort-by -r, first (1 item) / first N (list) / last / take / skip, group-by, items, uniq-by, reduce, join, math, str, into, length.
where: bare column names (where draft == false) or closure (where {|r| $r.x > 1}); never $in inside where.
Guards: if ($x | is-empty) { 0 } else { $x | math sum }; optional missing fields: $r.col? | default 0.
Flags: camelCase query params map to --kebab-case (e.g. numericFilters -> --numeric-filters).
Multi-key sort-by: chain columns (sort-by name | sort-by count --reverse); no closures.
Cache: pipe large results to `cache set <key>` (returns schema/preview); reuse across turns via `$cache.<key>`, `cache get <key>`, `cache list`.
Paginate: pass `--paginate --max-pages N` (default 5, max 20) to `http get` or GET tools to follow Link/cursor pages automatically.
Filter, aggregate, and select only needed fields in Nu; return final value; no OS commands.";

/// Shared description for the `search_tools` meta-tool.
pub const SEARCH_TOOLS_DESCRIPTION: &str =
    "Returns top matching commands with flags and return fields (up to 8). Pass detail: true only if you need full JSON schemas for top 3 matches.";

/// Concise usage note for JS Code Mode (apples-to-apples counterpart to `NU_CHEAT_SHEET`).
pub const JS_USAGE_NOTE: &str = "\
Call tools via `await tools.<ns>.<fn>({...})`. Batch with `await Promise.all([...])`.
Filter/aggregate in JS (`.filter`, `.map`, `.reduce`, `.sort`) and `return` the final JSON value; no fs/network/require.";

/// Build the `execute_nu` description. Small catalogs inline every signature so
/// the agent can skip the discovery turn. Large catalogs inline only namespaces.
pub fn execute_nu_description(catalog: &Catalog) -> String {
    let header = if catalog.tools.len() > 30 {
        format!(
            "Tools ({} across namespaces — call search_tools with a namespace or keyword first to get exact flags and return fields):",
            catalog.tools.len()
        )
    } else {
        format!("Tools ({}):", catalog.tools.len())
    };
    format!(
        "Run one Nushell pipeline calling tools; returns final value as JSON.\n{}\n{}\n{}",
        NU_CHEAT_SHEET,
        header,
        catalog_index(catalog)
    )
}

/// Build the `execute_js` description (apples-to-apples counterpart to `execute_nu_description`).
pub fn execute_js_description(catalog: &Catalog) -> String {
    let header = if catalog.tools.len() > 30 {
        format!(
            "Tools ({} across namespaces — call search_tools with a namespace or keyword first to get exact params and return fields):",
            catalog.tools.len()
        )
    } else {
        format!("Tools ({}):", catalog.tools.len())
    };
    format!(
        "Run one async JS function body calling tools; returns final value as JSON.\n{}\n{}\n{}",
        JS_USAGE_NOTE,
        header,
        js_catalog_index(catalog)
    )
}

/// Two meta-tools, exactly like the Cloudflare/Code-Mode shape. Token overhead is tiny
/// compared to shipping every upstream tool schema.
pub fn meta_tools_json(language: &str, catalog: Option<&Catalog>) -> Value {
    let execute_name = if language == "nu" {
        "execute_nu"
    } else {
        "execute_js"
    };
    let description = if language == "nu" {
        catalog.map(execute_nu_description).unwrap_or_else(|| {
            "Run one Nushell pipeline calling tools; returns final value as JSON.".to_string()
        })
    } else {
        catalog.map(execute_js_description).unwrap_or_else(|| {
            "Run one async JS function body calling tools (`await tools.<ns>.<fn>({...})`); returns final value as JSON.".to_string()
        })
    };
    json!({
        "tools": [
            {
                "name": "search_tools",
                "description": SEARCH_TOOLS_DESCRIPTION,
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string" },
                        "detail": { "type": "boolean", "description": "Return full JSON schemas for top 3 matches" }
                    },
                    "required": ["query"]
                }
            },
            {
                "name": execute_name,
                "description": description,
                "inputSchema": {
                    "type": "object",
                    "properties": { "code": { "type": "string" } },
                    "required": ["code"]
                }
            }
        ]
    })
}

const SEARCH_MAX_MATCHES: usize = 8;
const SEARCH_MAX_DETAIL_TOOLS: usize = 3;
const SEARCH_STOPWORDS: &[&str] = &[
    "list", "get", "show", "fetch", "search", "find", "all", "for", "the", "with", "from", "by",
    "of", "to", "in", "on", "and", "or",
];

pub fn search_catalog(catalog: &Catalog, query: &str, detail: bool) -> Value {
    let query_norm = normalize_command_query(query);
    let query_tokens = tokenize(query);
    let mut significant: HashSet<&str> = HashSet::new();
    let mut stopwords: HashSet<&str> = HashSet::new();
    for tok in &query_tokens {
        if is_stopword(tok) {
            stopwords.insert(tok.as_str());
        } else {
            significant.insert(tok.as_str());
        }
    }

    let mut scratch = ScoreScratch::default();
    let mut scored: Vec<(usize, &ToolDef)> = if query_tokens.is_empty() {
        catalog.tools.iter().map(|tool| (0, tool)).collect()
    } else {
        catalog
            .tools
            .iter()
            .filter_map(|tool| {
                let score = score_tool(
                    tool,
                    &query_norm,
                    &significant,
                    &stopwords,
                    &mut scratch,
                );
                (score > 0).then_some((score, tool))
            })
            .collect()
    };

    // Never dead-end: unknown queries get a compact slice of the catalog so the model can
    // pick a command instead of searching again.
    let fallback = scored.is_empty();
    if fallback {
        scored = catalog.tools.iter().map(|tool| (0, tool)).collect();
    }

    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.command.cmp(&b.1.command)));

    // When there is a strong/exact match, drop weak 1-token hits instead of padding.
    if !fallback && !query_tokens.is_empty() {
        if let Some(&(top_score, _)) = scored.first() {
            let has_exact = top_score >= 100;
            let clear_lead = scored
                .get(1)
                .is_some_and(|&(second, _)| top_score > 20 && top_score >= second.saturating_mul(2));
            if has_exact || top_score > 20 {
                let threshold = top_score.div_ceil(2);
                scored.retain(|&(score, _)| score >= threshold);
            }
            if has_exact || clear_lead {
                scored.truncate(5);
            }
        }
    }

    let total_matches = if fallback { 0 } else { scored.len() };
    scored.truncate(SEARCH_MAX_MATCHES);

    let matches: Vec<String> = scored
        .iter()
        .map(|(_, tool)| compact_tool_line(tool))
        .collect();
    let mut out = json!({
        "query": query,
        "count": matches.len(),
        "total_matches": total_matches,
        "fallback": fallback,
        "matches": matches,
    });

    if catalog.tools.len() > 30 && (query_tokens.is_empty() || fallback) {
        let namespaces: Vec<String> = catalog_index(catalog)
            .lines()
            .map(str::to_string)
            .collect();
        out["namespaces"] = json!(namespaces);
    }

    // Full schemas only when the query is unambiguous or detail is requested,
    // capped to at most 3 top matches.
    if detail || (!fallback && scored.len() == 1) {
        let tools: Vec<&ToolDef> = scored
            .iter()
            .take(SEARCH_MAX_DETAIL_TOOLS)
            .map(|(_, tool)| *tool)
            .collect();
        out["tools"] = serde_json::to_value(tools).unwrap_or(Value::Null);
    }
    out
}

pub fn compact_tool_line(tool: &ToolDef) -> String {
    let mut line = tool.command.clone();
    for param in &tool.params {
        if param.required {
            line.push_str(&format!(" --{} {}", param.name, param.kind));
        } else {
            line.push_str(&format!(" [--{} {}]", param.name, param.kind));
        }
    }
    line.push_str(" - ");
    if tool.mutating {
        line.push_str("[write] ");
    }
    line.push_str(&short_description(&tool.description));
    line
}

pub fn compact_js_tool_line(tool: &ToolDef) -> String {
    let (ns, method) = js_tool_path(tool);
    let params = tool
        .params
        .iter()
        .map(|p| {
            let opt = if p.required { "" } else { "?" };
            format!("{}{}: {}", p.argument_name(), opt, js_param_type(&p.kind))
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "tools.{ns}.{method}({{{params}}}) - {}",
        short_description(&tool.description)
    )
}

fn js_tool_path(tool: &ToolDef) -> (String, String) {
    let ns = tool
        .command
        .split_whitespace()
        .next()
        .unwrap_or("tools")
        .replace('-', "_");
    let prefix = format!("{ns}_");
    let method = tool
        .op
        .strip_prefix(&prefix)
        .unwrap_or(&tool.op)
        .to_string();
    (ns, method)
}

fn js_param_type(kind: &str) -> &str {
    match kind {
        "int" | "integer" | "float" | "number" => "number",
        "bool" | "boolean" => "boolean",
        "any" => "any",
        _ => "string",
    }
}

fn short_description(text: &str) -> String {
    const MAX_CHARS: usize = 240;
    let one_line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if one_line.chars().count() <= MAX_CHARS {
        one_line
    } else {
        let mut cut: String = one_line.chars().take(MAX_CHARS - 1).collect();
        cut.push('…');
        cut
    }
}

/// Inline index for `execute_nu`. Small catalogs get every signature so the
/// agent does not need a discovery turn. Large catalogs get namespaces only.
pub fn catalog_index(catalog: &Catalog) -> String {
    const INLINE_LIMIT: usize = 30;
    if catalog.tools.len() <= INLINE_LIMIT {
        return catalog
            .tools
            .iter()
            .map(compact_tool_line)
            .collect::<Vec<_>>()
            .join("\n");
    }

    let mut groups: BTreeMap<String, Vec<&ToolDef>> = BTreeMap::new();
    for tool in &catalog.tools {
        let mut parts = tool.command.split_whitespace();
        let namespace = parts.next().unwrap_or("tools").to_string();
        groups.entry(namespace).or_default().push(tool);
    }

    groups
        .into_iter()
        .map(|(namespace, tools)| {
            let names: Vec<String> = tools
                .iter()
                .take(14)
                .map(|tool| {
                    let sub = tool
                        .command
                        .split_whitespace()
                        .skip(1)
                        .collect::<Vec<_>>()
                        .join(" ");
                    if sub.is_empty() {
                        tool.op.clone()
                    } else {
                        sub
                    }
                })
                .collect();
            let suffix = if tools.len() > 14 { ", …" } else { "" };
            format!(
                "{} ({}): {}{}",
                namespace,
                tools.len(),
                names.join(", "),
                suffix
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Inline index for `execute_js` (apples-to-apples counterpart to `catalog_index`).
pub fn js_catalog_index(catalog: &Catalog) -> String {
    const INLINE_LIMIT: usize = 30;
    if catalog.tools.len() <= INLINE_LIMIT {
        return catalog
            .tools
            .iter()
            .map(compact_js_tool_line)
            .collect::<Vec<_>>()
            .join("\n");
    }

    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for tool in &catalog.tools {
        let (ns, method) = js_tool_path(tool);
        groups.entry(ns).or_default().push(method);
    }

    groups
        .into_iter()
        .map(|(ns, methods)| {
            let shown: Vec<&str> = methods.iter().take(12).map(String::as_str).collect();
            let suffix = if methods.len() > 12 { ", …" } else { "" };
            format!(
                "tools.{} ({}): {}{}",
                ns,
                methods.len(),
                shown.join(", "),
                suffix
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn normalize_command_query(query: &str) -> String {
    query
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn is_stopword(token: &str) -> bool {
    SEARCH_STOPWORDS.contains(&token)
}

#[derive(Default)]
struct ScoreScratch {
    names: HashSet<String>,
    aliases: HashSet<String>,
    description: HashSet<String>,
    ns_tokens: Vec<String>,
}

fn score_tool(
    tool: &ToolDef,
    query_norm: &str,
    significant: &HashSet<&str>,
    stopwords: &HashSet<&str>,
    scratch: &mut ScoreScratch,
) -> usize {
    if significant.is_empty() && stopwords.is_empty() {
        return 0;
    }

    scratch.names.clear();
    tokenize_into(&tool.op, &mut scratch.names);
    tokenize_into(&tool.command, &mut scratch.names);

    scratch.aliases.clear();
    for alias in &tool.aliases {
        tokenize_into(alias, &mut scratch.aliases);
    }

    scratch.description.clear();
    tokenize_into(&tool.description, &mut scratch.description);
    tokenize_into(&tool.example, &mut scratch.description);
    for param in &tool.params {
        tokenize_into(&param.name, &mut scratch.description);
        tokenize_into(&param.desc, &mut scratch.description);
    }

    let sig_matched = significant
        .iter()
        .filter(|&&t| {
            scratch.names.contains(t)
                || scratch.aliases.contains(t)
                || scratch.description.contains(t)
        })
        .count();

    if !significant.is_empty() && sig_matched == 0 {
        return 0;
    }

    let mut score = 0usize;

    // Strong bonuses for exact command or op matches.
    if !query_norm.is_empty() {
        if query_norm.eq_ignore_ascii_case(&tool.command) {
            score += 100;
        }
        if query_norm.eq_ignore_ascii_case(&tool.op) {
            score += 100;
        }
    }

    // Namespace match bonus (first word of `command`).
    if let Some(ns_word) = tool.command.split_whitespace().next() {
        scratch.ns_tokens.clear();
        tokenize_into_vec(ns_word, &mut scratch.ns_tokens);
        if scratch
            .ns_tokens
            .iter()
            .any(|t| significant.contains(t.as_str()))
        {
            score += 10;
        }
    }

    // Bonus for matching every non-stopword query token.
    if !significant.is_empty() && sig_matched == significant.len() {
        score += 25;
    }

    for &tok in significant {
        if scratch.names.contains(tok) {
            score += 3;
        }
        if scratch.aliases.contains(tok) {
            score += 2;
        }
        if scratch.description.contains(tok) {
            score += 1;
        }
    }

    // Stopwords only act as gentle tie-breakers (or fallback when query has only stopwords).
    for &tok in stopwords {
        if scratch.names.contains(tok) {
            score += 1;
        } else if significant.is_empty()
            && (scratch.aliases.contains(tok) || scratch.description.contains(tok))
        {
            score += 1;
        }
    }

    score
}

fn normalize_token(raw: &str) -> String {
    let token = raw.to_ascii_lowercase();
    if token == "prs" {
        return "pr".to_string();
    }
    let trim = token.len() > 3
        && token.ends_with('s')
        && !token.ends_with("ss")
        && !token.ends_with("us");
    if trim {
        token[..token.len() - 1].to_string()
    } else {
        token
    }
}

fn visit_tokens(text: &str, mut emit: impl FnMut(String)) {
    for segment in text.split(|c: char| !c.is_alphanumeric()) {
        if segment.is_empty() {
            continue;
        }
        if segment.is_ascii() {
            let bytes = segment.as_bytes();
            let mut start = 0usize;
            for i in 1..bytes.len() {
                let prev = bytes[i - 1];
                let curr = bytes[i];
                let next = bytes.get(i + 1).copied();
                let split_here = (prev.is_ascii_lowercase() && curr.is_ascii_uppercase())
                    || (prev.is_ascii_uppercase()
                        && curr.is_ascii_uppercase()
                        && next.is_some_and(|n| n.is_ascii_lowercase()));
                if split_here {
                    emit(normalize_token(&segment[start..i]));
                    start = i;
                }
            }
            emit(normalize_token(&segment[start..]));
        } else {
            emit(normalize_token(segment));
        }
    }
}

fn tokenize_into(text: &str, out: &mut HashSet<String>) {
    visit_tokens(text, |tok| {
        out.insert(tok);
    });
}

fn tokenize_into_vec(text: &str, out: &mut Vec<String>) {
    visit_tokens(text, |tok| {
        out.push(tok);
    });
}

fn tokenize(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    tokenize_into_vec(text, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> Catalog {
        Catalog::load(Catalog::default_path()).unwrap()
    }

    #[test]
    fn search_never_dead_ends() {
        let out = search_catalog(&catalog(), "zzzz nonsense unknown", false);
        assert_eq!(out["fallback"], true);
        assert!(out["count"].as_u64().unwrap() > 0);
        assert_eq!(
            out["matches"].as_array().unwrap().len(),
            catalog().tools.len().min(SEARCH_MAX_MATCHES)
        );
    }

    #[test]
    fn multi_word_queries_score_across_tokens() {
        for query in [
            "github issues list repo",
            "code search index",
            "github release",
            "count issues by label",
        ] {
            let out = search_catalog(&catalog(), query, false);
            assert_eq!(out["fallback"], false, "{query}");
            assert!(out["count"].as_u64().unwrap() > 0, "{query}");
        }
    }

    #[test]
    fn compact_by_default_detail_on_request() {
        let out = search_catalog(&catalog(), "issue", false);
        assert!(out["matches"].as_array().unwrap().len() > 1);
        assert!(out.get("tools").is_none());

        let detailed = search_catalog(&catalog(), "issue", true);
        assert!(detailed["tools"].as_array().unwrap().len() > 1);
    }

    #[test]
    fn single_match_returns_full_schema() {
        let out = search_catalog(&catalog(), "release", false);
        assert_eq!(out["count"], 1);
        assert_eq!(out["tools"].as_array().unwrap().len(), 1);
    }
}

#[cfg(test)]
mod catalog_index_tests {
    use super::*;

    fn cat() -> Catalog {
        Catalog::load(Catalog::default_path()).unwrap()
    }

    #[test]
    fn small_catalog_inlines_signatures() {
        let index = catalog_index(&cat());
        assert!(index.contains("--repo string"));
        assert!(
            index.contains("Returns sha, message, author and date."),
            "{index}"
        );
    }

    #[test]
    fn js_meta_tools_include_catalog_index() {
        let meta = meta_tools_json("js", Some(&cat()));
        let desc = meta["tools"][1]["description"].as_str().unwrap();
        assert!(desc.contains("tools.github.list_issues("), "{desc}");
        assert!(desc.contains("Returns sha, message, author and date."), "{desc}");
    }

    #[test]
    fn large_catalog_inlines_namespaces_only() {
        let mut catalog = cat();
        for i in 0..25 {
            let mut tool = catalog.tools[i % 10].clone();
            tool.op = format!("{}_{i}", tool.op);
            tool.command = format!("bulk bulk-{i}");
            catalog.tools.push(tool);
        }
        assert!(catalog.tools.len() > 30);
        let index = catalog_index(&catalog);
        assert!(index.contains("github (10):"), "{index}");
        assert!(index.contains("bulk (25):"), "{index}");
        assert!(!index.contains("--repo string"), "{index}");

        let js_index = js_catalog_index(&catalog);
        assert!(js_index.contains("tools.github (10):"), "{js_index}");
        assert!(js_index.contains("tools.bulk (25):"), "{js_index}");
        assert!(!js_index.contains("repo: string"), "{js_index}");
    }

    #[test]
    fn tool_def_mutating_serde_backwards_compat() {
        let legacy = json!({
            "op": "petstore_list_pets",
            "command": "petstore list-pets",
            "description": "List pets",
            "params": []
        });
        let tool: ToolDef = serde_json::from_value(legacy).unwrap();
        assert!(!tool.mutating);
        let serialized = serde_json::to_value(&tool).unwrap();
        assert!(serialized.get("mutating").is_none());

        let mut mutating_tool = tool;
        mutating_tool.mutating = true;
        let serialized = serde_json::to_value(&mutating_tool).unwrap();
        assert_eq!(serialized.get("mutating"), Some(&json!(true)));
        assert!(compact_tool_line(&mutating_tool).contains("[write]"));
    }

    #[test]
    fn search_catalog_scales_to_500_openapi_tools() {
        let mut tools = Vec::with_capacity(500);
        for i in 0..500 {
            let domain = ["pets", "orders", "users", "billing", "inventory"][i % 5];
            tools.push(ToolDef {
                op: format!("api_get_{domain}_{i}"),
                command: format!("api get-{domain}-{i}"),
                description: format!("Fetch {domain} item #{i} (getItemDetails). Returns: id, name"),
                params: vec![ToolParam {
                    name: "item-id".to_string(),
                    kind: "string".to_string(),
                    required: true,
                    desc: format!("camelCase identifier itemId for {domain}"),
                    arg_name: "itemId".to_string(),
                    raw_schema: None,
                }],
                example: format!("api get-{domain}-{i} --item-id \"1\""),
                aliases: vec!["api".to_string(), domain.to_string(), "GET".to_string()],
                mutating: false,
            });
        }
        let catalog = Catalog { tools };

        // Empty query returns top-8 + total_matches + namespace summary.
        let empty = search_catalog(&catalog, "", false);
        assert_eq!(empty["count"], 8);
        assert_eq!(empty["total_matches"], 500);
        assert!(empty["namespaces"].as_array().unwrap().iter().any(|n| n.as_str().unwrap().contains("api (500):")));

        // Exact command match ranks #1.
        let exact = search_catalog(&catalog, "api get-orders-421", false);
        assert_eq!(exact["fallback"], false);
        assert!(exact["matches"][0].as_str().unwrap().starts_with("api get-orders-421 "));

        // camelCase query matches camelCase description/param tokens.
        let camel = search_catalog(&catalog, "billing itemId", false);
        assert_eq!(camel["fallback"], false);
        assert_eq!(camel["count"], 8);
        assert!(camel["matches"][0].as_str().unwrap().contains("billing"));
    }
}
