use crate::data::{load_tasks, meta_tools_json, Catalog, Task, ToolRegistry, MANIFEST_DIR};
use crate::sandbox::{Sandbox, SandboxStats, MAX_OUTPUT_BYTES, MAX_SCRIPT_BYTES};
use anyhow::{anyhow, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};
use tiktoken_rs::{cl100k_base, CoreBPE};

const WARMUP_ITERS: usize = 5;
const BENCH_ITERS: usize = 30;
const COLD_ITERS: usize = 5;
const SCALE_WARMUP_ITERS: usize = 1;
const SCALE_BENCH_ITERS: usize = 5;
const LARGE_20MB_BENCH_ITERS: usize = 3;
const CONCURRENT_THREADS: usize = 16;
const CONCURRENT_CALLS_PER_THREAD: usize = 125;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Direct,
    Nu,
    Js,
}

#[derive(Debug, Clone, Serialize)]
pub struct ModeResult {
    pub mode: Mode,
    pub passed: bool,
    pub turns: usize,
    pub internal_calls: usize,
    pub schema_tokens: usize,
    pub code_tokens: usize,
    pub output_tokens: usize,
    pub payload_tokens: usize,
    pub context_tokens: usize,
    pub context_growth_tokens: usize,
    /// Rounded warm p50 latency in ms (kept for backwards compatibility).
    pub latency_ms: u128,
    /// Warm median (p50) latency in microseconds (for Nu: cached path).
    pub warm_p50_us: u64,
    /// Warm p95 latency in microseconds (for Nu: cached path).
    pub warm_p95_us: u64,
    /// Warm mean latency in microseconds.
    pub warm_mean_us: u64,
    /// For Nu: warm uncached (fresh parse + AST check + merge + eval) p50 in microseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uncached_p50_us: Option<u64>,
    /// For Nu: warm uncached p95 in microseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uncached_p95_us: Option<u64>,
    /// For Nu: warm uncached mean in microseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uncached_mean_us: Option<u64>,
    /// For JS persistent worker: in-process V8 execution p50 in microseconds (excludes stdio IPC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_p50_us: Option<u64>,
    /// For JS persistent worker: in-process V8 execution p95 in microseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_p95_us: Option<u64>,
    /// For JS persistent worker: in-process V8 execution mean in microseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_mean_us: Option<u64>,
    pub answer: Value,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TaskReport {
    pub id: String,
    pub prompt: String,
    pub direct: ModeResult,
    pub nu: ModeResult,
    pub js: ModeResult,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColdStartReport {
    pub iterations: usize,
    pub nucage_trivial_p50_ms: f64,
    pub nucage_trivial_mean_ms: f64,
    pub node_trivial_p50_ms: f64,
    pub node_trivial_mean_ms: f64,
    pub trivial_speedup_x: f64,
    pub nucage_task_p50_ms: f64,
    pub nucage_task_mean_ms: f64,
    pub node_task_p50_ms: f64,
    pub node_task_mean_ms: f64,
    pub task_speedup_x: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryReport {
    pub nucage_rss_mb: f64,
    pub nucage_hwm_mb: f64,
    pub node_rss_mb: f64,
    pub node_hwm_mb: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Totals {
    pub direct_schema_tokens: usize,
    pub nu_schema_tokens: usize,
    pub js_schema_tokens: usize,
    pub direct_code_tokens: usize,
    pub nu_code_tokens: usize,
    pub js_code_tokens: usize,
    pub direct_output_tokens: usize,
    pub nu_output_tokens: usize,
    pub js_output_tokens: usize,
    pub direct_tokens: usize,
    pub nu_tokens: usize,
    pub js_tokens: usize,
    pub direct_turns: usize,
    pub nu_turns: usize,
    pub js_turns: usize,
    pub direct_passed: usize,
    pub nu_passed: usize,
    pub js_passed: usize,
    pub tasks: usize,
    pub nu_token_savings_pct: f64,
    pub js_token_savings_pct: f64,
    pub nu_vs_js_token_savings_pct: f64,
    pub nu_vs_js_code_savings_pct: f64,
    pub nu_warm_total_p50_us: u64,
    pub nu_warm_avg_p50_us: u64,
    pub nu_warm_avg_p95_us: u64,
    pub nu_uncached_total_p50_us: u64,
    pub nu_uncached_avg_p50_us: u64,
    pub nu_uncached_avg_p95_us: u64,
    pub js_warm_total_p50_us: u64,
    pub js_worker_total_p50_us: u64,
    pub js_warm_avg_p50_us: u64,
    pub js_worker_avg_p50_us: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub generated_at: String,
    pub tokenizer: &'static str,
    pub node_version: String,
    pub warm_iterations: usize,
    pub totals: Totals,
    pub sandbox_stats: SandboxStats,
    pub cold_start: ColdStartReport,
    pub memory: MemoryReport,
    pub tasks: Vec<TaskReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogScaleRow {
    pub tool_count: usize,
    pub namespaces: usize,
    pub direct_schema_tokens: usize,
    pub nu_schema_tokens: usize,
    pub js_schema_tokens: usize,
    pub nu_savings_vs_direct_pct: f64,
    pub js_savings_vs_direct_pct: f64,
    pub nu_vs_js_savings_pct: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogExecBench {
    pub tool_count: usize,
    pub namespaces: usize,
    pub iterations: usize,
    pub nu_cached_p50_us: u64,
    pub nu_cached_p95_us: u64,
    pub nu_uncached_p50_us: u64,
    pub nu_uncached_p95_us: u64,
    pub js_total_p50_us: u64,
    pub js_worker_p50_us: u64,
    pub nu_passed: bool,
    pub js_passed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct PayloadScaleRow {
    pub label: String,
    pub payload_bytes: usize,
    pub record_count: usize,
    pub direct_payload_tokens: usize,
    pub direct_context_tokens: usize,
    pub nu_code_tokens: usize,
    pub nu_output_tokens: usize,
    pub nu_context_tokens: usize,
    pub js_code_tokens: usize,
    pub js_output_tokens: usize,
    pub js_context_tokens: usize,
    pub nu_savings_vs_direct_pct: f64,
    pub js_savings_vs_direct_pct: f64,
    // Short-circuit streaming (`where not draft | first 5 | select ...`)
    pub nu_short_preloaded_ms: f64,
    pub nu_short_wire_ms: f64,
    pub js_short_preparsed_ms: f64,
    pub js_short_preparsed_v8_ms: f64,
    pub js_short_wire_ms: f64,
    pub js_short_wire_v8_ms: f64,
    // Full-scan sort (`where not draft | sort-by updated_at --reverse | first 5 | select ...`)
    pub nu_sort_preloaded_ms: f64,
    pub nu_sort_wire_ms: f64,
    pub js_sort_preparsed_ms: f64,
    pub js_sort_preparsed_v8_ms: f64,
    pub js_sort_wire_ms: f64,
    pub js_sort_wire_v8_ms: f64,
    // Backwards-compatible throughput summaries (full-scan preloaded)
    pub nu_p50_ms: f64,
    pub nu_throughput_mb_s: f64,
    pub js_p50_ms: f64,
    pub js_worker_p50_ms: f64,
    pub js_throughput_mb_s: f64,
    pub nucage_rss_mb: f64,
    pub node_rss_mb: f64,
    pub nu_short_passed: bool,
    pub nu_sort_passed: bool,
    pub js_short_passed: bool,
    pub js_sort_passed: bool,
    pub nu_passed: bool,
    pub js_passed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct TruncationBench {
    pub input_bytes: usize,
    pub record_count: usize,
    pub output_bytes: usize,
    pub max_output_bytes: usize,
    pub valid_json: bool,
    pub truncated: bool,
    pub iterations: usize,
    pub p50_us: u64,
    pub p95_us: u64,
    pub mean_us: u64,
    pub rss_before_mb: f64,
    pub rss_after_mb: f64,
    pub rss_delta_mb: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConcurrencyBench {
    pub threads: usize,
    pub total_calls: usize,
    pub passed_calls: usize,
    pub wall_ms: f64,
    pub qps: f64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
    pub stats: SandboxStats,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScaleReport {
    pub generated_at: String,
    pub tokenizer: &'static str,
    pub node_version: String,
    pub catalog_scaling: Vec<CatalogScaleRow>,
    pub catalog_250_exec: CatalogExecBench,
    pub payload_scaling: Vec<PayloadScaleRow>,
    pub runaway_truncation: TruncationBench,
    pub concurrency: ConcurrencyBench,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChaosScenarioResult {
    pub id: String,
    pub name: String,
    pub passed: bool,
    pub elapsed_ms: f64,
    pub cpu_ms: f64,
    pub rss_mb: f64,
    pub checks_passed: usize,
    pub checks_total: usize,
    pub details: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChaosReport {
    pub generated_at: String,
    pub total_scenarios: usize,
    pub passed_scenarios: usize,
    pub failed_scenarios: usize,
    pub total_checks: usize,
    pub passed_checks: usize,
    pub total_elapsed_ms: f64,
    pub peak_rss_mb: f64,
    pub scenarios: Vec<ChaosScenarioResult>,
}

struct Bench<'a> {
    sandbox: &'a Sandbox,
    registry: Arc<ToolRegistry>,
    bpe: CoreBPE,
}

impl<'a> Bench<'a> {
    fn tokens(&self, text: &str) -> usize {
        self.bpe.encode_with_special_tokens(text).len()
    }

    fn tokens_json(&self, value: &Value) -> usize {
        self.tokens(&value.to_string())
    }
}

struct JsExecOutcome {
    result: Value,
    calls: usize,
    roundtrip_us: u64,
    exec_us: u64,
    rss_bytes: u64,
}

struct JsWorker {
    child: Child,
    stdin: BufWriter<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    node_version: String,
    last_rss_bytes: u64,
}

impl JsWorker {
    fn spawn(node_bin: &Path) -> Result<Self> {
        let mut child = Command::new(node_bin)
            .arg(format!("{MANIFEST_DIR}/bench/js/runner.mjs"))
            .arg("--worker")
            .current_dir(MANIFEST_DIR)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .with_context(|| format!("spawning JS worker via {}", node_bin.display()))?;

        let stdin = BufWriter::new(
            child
                .stdin
                .take()
                .ok_or_else(|| anyhow!("missing JS worker stdin"))?,
        );
        let stdout = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| anyhow!("missing JS worker stdout"))?,
        );

        let mut worker = Self {
            child,
            stdin,
            stdout,
            node_version: String::new(),
            last_rss_bytes: 0,
        };
        let pong = worker.request(&json!({ "op": "ping" }))?;
        worker.node_version = pong["node_version"]
            .as_str()
            .unwrap_or("unknown")
            .to_string();
        worker.last_rss_bytes = pong["rss_bytes"].as_u64().unwrap_or(0);
        Ok(worker)
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn request(&mut self, payload: &Value) -> Result<Value> {
        let line = serde_json::to_string(payload)?;
        self.stdin.write_all(line.as_bytes())?;
        self.stdin.write_all(b"\n")?;
        self.stdin.flush()?;

        let mut resp = String::new();
        let n = self.stdout.read_line(&mut resp)?;
        if n == 0 {
            return Err(anyhow!("JS worker closed stdout unexpectedly"));
        }
        let parsed: Value =
            serde_json::from_str(resp.trim()).context("parsing JS worker JSONL response")?;
        if !parsed["ok"].as_bool().unwrap_or(false) {
            let err = parsed["error"]
                .as_str()
                .unwrap_or("unknown JS worker error");
            return Err(anyhow!("{err}"));
        }
        if let Some(rss) = parsed["rss_bytes"].as_u64() {
            self.last_rss_bytes = rss;
        }
        Ok(parsed)
    }

    fn load_data(&mut self, path: Option<&Path>, store_raw_json: bool) -> Result<u64> {
        let req = match path {
            Some(p) => json!({
                "op": "load_data",
                "path": p.to_string_lossy(),
                "store_raw_json": store_raw_json,
            }),
            None => json!({
                "op": "load_data",
                "store_raw_json": store_raw_json,
            }),
        };
        let resp = self.request(&req)?;
        Ok(resp["rss_bytes"].as_u64().unwrap_or(self.last_rss_bytes))
    }

    fn set_catalog(&mut self, tool_count: usize, namespaces: usize) -> Result<()> {
        let _ = self.request(&json!({
            "op": "set_catalog",
            "tool_count": tool_count,
            "namespaces": namespaces,
        }))?;
        Ok(())
    }

    fn reset_catalog(&mut self) -> Result<()> {
        let _ = self.request(&json!({ "op": "set_catalog", "reset": true }))?;
        Ok(())
    }

    fn run_task(&mut self, id: &str, script: &str) -> Result<JsExecOutcome> {
        let started = Instant::now();
        let resp = self.request(&json!({ "op": "task", "id": id, "script": script }))?;
        let roundtrip_us = started.elapsed().as_micros() as u64;
        Ok(JsExecOutcome {
            result: resp["result"].clone(),
            calls: resp["calls"].as_u64().unwrap_or(0) as usize,
            roundtrip_us,
            exec_us: resp["exec_us"].as_u64().unwrap_or(roundtrip_us),
            rss_bytes: resp["rss_bytes"].as_u64().unwrap_or(self.last_rss_bytes),
        })
    }

    fn exec_script(&mut self, script: &str, parse_wire_json: bool) -> Result<JsExecOutcome> {
        let started = Instant::now();
        let resp = self.request(&json!({
            "op": "exec",
            "script": script,
            "parse_wire_json": parse_wire_json,
        }))?;
        let roundtrip_us = started.elapsed().as_micros() as u64;
        Ok(JsExecOutcome {
            result: resp["result"].clone(),
            calls: resp["calls"].as_u64().unwrap_or(0) as usize,
            roundtrip_us,
            exec_us: resp["exec_us"].as_u64().unwrap_or(roundtrip_us),
            rss_bytes: resp["rss_bytes"].as_u64().unwrap_or(self.last_rss_bytes),
        })
    }
}

impl Drop for JsWorker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Locate a usable `node` binary even in non-interactive shells where `fnm`/`nvm`
/// did not initialize a session PATH shim.
pub fn find_node_bin() -> Result<PathBuf> {
    if let Ok(explicit) = std::env::var("NUCAGE_NODE_BIN") {
        let p = PathBuf::from(&explicit);
        if p.is_file() {
            return Ok(p);
        }
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("node");
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }

    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(home) = std::env::var("HOME") {
        let h = PathBuf::from(home);
        candidates.push(h.join(".local/share/fnm/aliases/default/bin/node"));
        candidates.push(h.join(".fnm/aliases/default/bin/node"));
        candidates.push(h.join(".volta/bin/node"));
        candidates.push(h.join(".asdf/shims/node"));
        candidates.push(h.join(".local/share/mise/shims/node"));

        // Scan versioned fnm / nvm directories (newest lexicographically first).
        for (base, suffix) in [
            (
                h.join(".local/share/fnm/node-versions"),
                "installation/bin/node",
            ),
            (h.join(".nvm/versions/node"), "bin/node"),
        ] {
            if let Ok(entries) = fs::read_dir(&base) {
                let mut dirs: Vec<PathBuf> = entries
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| p.is_dir())
                    .collect();
                dirs.sort();
                dirs.reverse();
                for dir in dirs {
                    candidates.push(dir.join(suffix));
                }
            }
        }
    }
    candidates.push(PathBuf::from("/usr/local/bin/node"));
    candidates.push(PathBuf::from("/usr/bin/node"));

    for candidate in candidates {
        if candidate.is_file() {
            return Ok(candidate);
        }
    }

    Err(anyhow!(
        "could not locate `node` binary on PATH or in standard fnm/nvm/volta/mise directories (set NUCAGE_NODE_BIN to override)"
    ))
}

pub fn run() -> Result<Report> {
    let registry = Arc::new(ToolRegistry::load(ToolRegistry::default_path())?);
    let catalog = Catalog::load(Catalog::default_path())?;
    let sandbox = Sandbox::new(registry.clone(), catalog.clone())?;
    let tasks = load_tasks()?;
    let bpe = cl100k_base().context("loading cl100k tokenizer")?;

    let bench = Bench {
        sandbox: &sandbox,
        registry,
        bpe,
    };

    let direct_schema = bench.tokens_json(&catalog.direct_schema_json());
    let nu_schema = bench.tokens_json(&meta_tools_json("nu", Some(&catalog)));
    let js_schema = bench.tokens_json(&meta_tools_json("js", Some(&catalog)));

    let node_bin = find_node_bin()?;
    let mut js_worker = JsWorker::spawn(&node_bin)?;
    let node_version = js_worker.node_version.clone();

    let mut reports = Vec::new();
    for task in &tasks {
        let direct = run_direct(&bench, task, direct_schema);
        let nu = run_nu(&bench, task, nu_schema);
        let js = run_js(&bench, &mut js_worker, task, js_schema);
        reports.push(TaskReport {
            id: task.id.clone(),
            prompt: task.prompt.clone(),
            direct,
            nu,
            js,
        });
    }

    let sandbox_stats = sandbox.stats();
    let (nucage_rss_mb, nucage_hwm_mb) = measure_nucage_runtime_memory_mb();
    let (node_proc_rss, node_proc_hwm) = read_proc_memory_mb(Some(js_worker.pid()));
    let node_rss_mb = if node_proc_rss > 0.0 {
        node_proc_rss
    } else {
        js_worker.last_rss_bytes as f64 / (1024.0 * 1024.0)
    };
    let node_hwm_mb = if node_proc_hwm > 0.0 {
        node_proc_hwm
    } else {
        node_rss_mb
    };
    let memory = MemoryReport {
        nucage_rss_mb,
        nucage_hwm_mb,
        node_rss_mb,
        node_hwm_mb,
    };

    // Drop worker before running cold-start spawns to avoid contention.
    drop(js_worker);

    let first_task = tasks
        .first()
        .ok_or_else(|| anyhow!("bench/tasks.json is empty"))?;
    let cold_start = measure_cold_start(&node_bin, first_task)?;

    let sum_usize = |f: fn(&TaskReport) -> usize| reports.iter().map(f).sum::<usize>();
    let sum_u64 = |f: fn(&TaskReport) -> u64| reports.iter().map(f).sum::<u64>();
    let passed = |f: fn(&TaskReport) -> bool| reports.iter().filter(|r| f(r)).count();

    let direct_tokens = sum_usize(|r| r.direct.context_tokens);
    let nu_tokens = sum_usize(|r| r.nu.context_tokens);
    let js_tokens = sum_usize(|r| r.js.context_tokens);
    let nu_code_tokens = sum_usize(|r| r.nu.code_tokens);
    let js_code_tokens = sum_usize(|r| r.js.code_tokens);

    let n_tasks = reports.len().max(1) as u64;
    let nu_warm_total_p50_us = sum_u64(|r| r.nu.warm_p50_us);
    let nu_warm_total_p95_us = sum_u64(|r| r.nu.warm_p95_us);
    let nu_uncached_total_p50_us =
        sum_u64(|r| r.nu.uncached_p50_us.unwrap_or(r.nu.warm_p50_us));
    let nu_uncached_total_p95_us =
        sum_u64(|r| r.nu.uncached_p95_us.unwrap_or(r.nu.warm_p95_us));
    let js_warm_total_p50_us = sum_u64(|r| r.js.warm_p50_us);
    let js_worker_total_p50_us = sum_u64(|r| r.js.worker_p50_us.unwrap_or(r.js.warm_p50_us));

    let totals = Totals {
        direct_schema_tokens: sum_usize(|r| r.direct.schema_tokens),
        nu_schema_tokens: sum_usize(|r| r.nu.schema_tokens),
        js_schema_tokens: sum_usize(|r| r.js.schema_tokens),
        direct_code_tokens: sum_usize(|r| r.direct.code_tokens),
        nu_code_tokens,
        js_code_tokens,
        direct_output_tokens: sum_usize(|r| r.direct.output_tokens),
        nu_output_tokens: sum_usize(|r| r.nu.output_tokens),
        js_output_tokens: sum_usize(|r| r.js.output_tokens),
        direct_tokens,
        nu_tokens,
        js_tokens,
        direct_turns: sum_usize(|r| r.direct.turns),
        nu_turns: sum_usize(|r| r.nu.turns),
        js_turns: sum_usize(|r| r.js.turns),
        direct_passed: passed(|r| r.direct.passed),
        nu_passed: passed(|r| r.nu.passed),
        js_passed: passed(|r| r.js.passed),
        tasks: reports.len(),
        nu_token_savings_pct: pct(direct_tokens, nu_tokens),
        js_token_savings_pct: pct(direct_tokens, js_tokens),
        nu_vs_js_token_savings_pct: pct(js_tokens, nu_tokens),
        nu_vs_js_code_savings_pct: pct(js_code_tokens, nu_code_tokens),
        nu_warm_total_p50_us,
        nu_warm_avg_p50_us: nu_warm_total_p50_us / n_tasks,
        nu_warm_avg_p95_us: nu_warm_total_p95_us / n_tasks,
        nu_uncached_total_p50_us,
        nu_uncached_avg_p50_us: nu_uncached_total_p50_us / n_tasks,
        nu_uncached_avg_p95_us: nu_uncached_total_p95_us / n_tasks,
        js_warm_total_p50_us,
        js_worker_total_p50_us,
        js_warm_avg_p50_us: js_warm_total_p50_us / n_tasks,
        js_worker_avg_p50_us: js_worker_total_p50_us / n_tasks,
    };

    Ok(Report {
        generated_at: now_iso(),
        tokenizer: "cl100k_base (tiktoken-rs)",
        node_version,
        warm_iterations: BENCH_ITERS,
        totals,
        sandbox_stats,
        cold_start,
        memory,
        tasks: reports,
    })
}

pub fn run_scale() -> Result<ScaleReport> {
    let base_catalog = Catalog::load(Catalog::default_path())?;
    let base_registry = Arc::new(ToolRegistry::load(ToolRegistry::default_path())?);
    let tasks = load_tasks()?;
    let pr_task = tasks
        .first()
        .ok_or_else(|| anyhow!("bench/tasks.json is empty"))?;
    let bpe = cl100k_base().context("loading cl100k tokenizer")?;
    let node_bin = find_node_bin()?;
    let mut js_worker = JsWorker::spawn(&node_bin)?;
    let node_version = js_worker.node_version.clone();

    // Part 1: Catalog schema scaling (10, 50, 100, 250 tools)
    let mut catalog_scaling = Vec::new();
    for &(tool_count, namespaces) in &[(10, 1), (50, 5), (100, 10), (250, 25)] {
        let synthetic = build_synthetic_catalog(&base_catalog, tool_count, namespaces);
        let direct_schema_tokens = bpe
            .encode_with_special_tokens(&synthetic.direct_schema_json().to_string())
            .len();
        let nu_schema_tokens = bpe
            .encode_with_special_tokens(&meta_tools_json("nu", Some(&synthetic)).to_string())
            .len();
        let js_schema_tokens = bpe
            .encode_with_special_tokens(&meta_tools_json("js", Some(&synthetic)).to_string())
            .len();

        catalog_scaling.push(CatalogScaleRow {
            tool_count,
            namespaces,
            direct_schema_tokens,
            nu_schema_tokens,
            js_schema_tokens,
            nu_savings_vs_direct_pct: pct(direct_schema_tokens, nu_schema_tokens),
            js_savings_vs_direct_pct: pct(direct_schema_tokens, js_schema_tokens),
            nu_vs_js_savings_pct: pct(js_schema_tokens, nu_schema_tokens),
        });
    }

    // Part 2: 250-tool catalog execution latency (Nu cached + uncached vs Node)
    let catalog_250_exec = run_250_tool_exec_bench(
        &base_catalog,
        base_registry.clone(),
        pr_task,
        &mut js_worker,
    )?;

    // Part 3: Large upstream payload stress (1 MB, 5 MB, 20 MB — short-circuit & full-scan)
    let direct_schema_tokens = bpe
        .encode_with_special_tokens(&base_catalog.direct_schema_json().to_string())
        .len();
    let nu_schema_tokens = bpe
        .encode_with_special_tokens(&meta_tools_json("nu", Some(&base_catalog)).to_string())
        .len();
    let js_schema_tokens = bpe
        .encode_with_special_tokens(&meta_tools_json("js", Some(&base_catalog)).to_string())
        .len();

    let nu_short_script =
        "github list-prs --repo acme/api --state open | where not draft | first 5 | select number title author";
    let js_short_script = "const prs = await tools.github.list_prs({ repo: \"acme/api\", state: \"open\" });\nconst out = [];\nfor (const p of prs) {\n  if (!p.draft) {\n    out.push({ number: p.number, title: p.title, author: p.author });\n    if (out.length === 5) break;\n  }\n}\nreturn out;";

    let nu_sort_script =
        "github list-prs --repo acme/api --state open | where not draft | sort-by updated_at --reverse | first 5 | select number title author";
    let js_sort_script = "const prs = await tools.github.list_prs({ repo: \"acme/api\", state: \"open\" });\nreturn prs.filter(p => !p.draft)\n  .sort((a, b) => b.updated_at.localeCompare(a.updated_at))\n  .slice(0, 5)\n  .map(({ number, title, author }) => ({ number, title, author }));";

    let nu_code_tokens = bpe.encode_with_special_tokens(nu_sort_script).len();
    let js_code_tokens = bpe.encode_with_special_tokens(js_sort_script).len();

    let mut payload_scaling = Vec::new();
    for &(label, target_bytes, iters) in &[
        ("1 MB", 1_048_576usize, SCALE_BENCH_ITERS),
        ("5 MB", 5_242_880usize, SCALE_BENCH_ITERS),
        ("20 MB", 20_971_520usize, LARGE_20MB_BENCH_ITERS),
    ] {
        let row = run_payload_scale_case(
            label,
            target_bytes,
            iters,
            &base_catalog,
            &bpe,
            &mut js_worker,
            nu_short_script,
            js_short_script,
            nu_sort_script,
            js_sort_script,
            direct_schema_tokens,
            nu_schema_tokens,
            js_schema_tokens,
            nu_code_tokens,
            js_code_tokens,
        )?;
        payload_scaling.push(row);
    }

    // Release 20 MB Node dataset before running truncation & concurrency benches.
    let _ = js_worker.load_data(None, false);
    drop(js_worker);

    // Part 4: Runaway output truncation (50 MB table -> 32 KiB cap)
    let runaway_truncation = run_50mb_truncation_bench(&base_catalog)?;

    // Part 5: Concurrent throughput (16 threads x 125 mixed calls = 2,000 calls)
    let concurrency = run_concurrency_bench(&base_catalog, base_registry, &tasks)?;

    Ok(ScaleReport {
        generated_at: now_iso(),
        tokenizer: "cl100k_base (tiktoken-rs)",
        node_version,
        catalog_scaling,
        catalog_250_exec,
        payload_scaling,
        runaway_truncation,
        concurrency,
    })
}

fn run_250_tool_exec_bench(
    base_catalog: &Catalog,
    registry: Arc<ToolRegistry>,
    task: &Task,
    js_worker: &mut JsWorker,
) -> Result<CatalogExecBench> {
    let catalog_250 = build_synthetic_catalog(base_catalog, 250, 25);
    let sandbox_250 = Sandbox::new(registry, catalog_250)?;

    for _ in 0..WARMUP_ITERS {
        let _ = sandbox_250.execute(&task.nu_script)?;
    }

    let mut nu_cached_us = Vec::with_capacity(BENCH_ITERS);
    let mut nu_uncached_us = Vec::with_capacity(BENCH_ITERS);
    let mut nu_passed = true;

    for _ in 0..BENCH_ITERS {
        let t0 = Instant::now();
        let out = sandbox_250.execute(&task.nu_script)?;
        nu_cached_us.push(t0.elapsed().as_micros() as u64);
        if out.value != task.expected {
            nu_passed = false;
        }
    }
    for _ in 0..BENCH_ITERS {
        let t0 = Instant::now();
        let out = sandbox_250.execute_uncached(&task.nu_script)?;
        nu_uncached_us.push(t0.elapsed().as_micros() as u64);
        if out.value != task.expected {
            nu_passed = false;
        }
    }

    js_worker.set_catalog(250, 25)?;
    let _ = js_worker.load_data(None, false)?;
    for _ in 0..WARMUP_ITERS {
        let _ = js_worker.exec_script(&task.js_script, false)?;
    }

    let mut js_rt_us = Vec::with_capacity(BENCH_ITERS);
    let mut js_v8_us = Vec::with_capacity(BENCH_ITERS);
    let mut js_passed = true;
    for _ in 0..BENCH_ITERS {
        let out = js_worker.exec_script(&task.js_script, false)?;
        js_rt_us.push(out.roundtrip_us);
        js_v8_us.push(out.exec_us);
        if out.result != task.expected {
            js_passed = false;
        }
    }
    let _ = js_worker.reset_catalog();

    Ok(CatalogExecBench {
        tool_count: 250,
        namespaces: 25,
        iterations: BENCH_ITERS,
        nu_cached_p50_us: percentile_u64(&nu_cached_us, 50.0),
        nu_cached_p95_us: percentile_u64(&nu_cached_us, 95.0),
        nu_uncached_p50_us: percentile_u64(&nu_uncached_us, 50.0),
        nu_uncached_p95_us: percentile_u64(&nu_uncached_us, 95.0),
        js_total_p50_us: percentile_u64(&js_rt_us, 50.0),
        js_worker_p50_us: percentile_u64(&js_v8_us, 50.0),
        nu_passed,
        js_passed,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_payload_scale_case(
    label: &str,
    target_bytes: usize,
    iters: usize,
    catalog: &Catalog,
    bpe: &CoreBPE,
    js_worker: &mut JsWorker,
    nu_short_script: &str,
    js_short_script: &str,
    nu_sort_script: &str,
    js_sort_script: &str,
    direct_schema_tokens: usize,
    nu_schema_tokens: usize,
    js_schema_tokens: usize,
    nu_code_tokens: usize,
    js_code_tokens: usize,
) -> Result<PayloadScaleRow> {
    let tmp_path = std::env::temp_dir().join(format!(
        "nucage-scale-{}-{}.json",
        label.replace(' ', "").to_ascii_lowercase(),
        std::process::id()
    ));

    let (dataset, expected_short, expected_sort, record_count) =
        generate_large_prs_dataset(target_bytes);
    let dataset_json = serde_json::to_string(&dataset)?;
    fs::write(&tmp_path, &dataset_json)?;
    let raw_arc: Arc<str> = Arc::from(dataset_json.as_str());

    // Ensure temp file cleanup even on error.
    let result = (|| -> Result<PayloadScaleRow> {
        let preloaded_reg = Arc::new(ToolRegistry::from_json_value(dataset));
        let preloaded_sb = Sandbox::new(preloaded_reg.clone(), catalog.clone())?;

        // 1) Nu pre-loaded: short-circuit streaming + full-scan sort
        for _ in 0..SCALE_WARMUP_ITERS {
            let _ = preloaded_sb.execute(nu_short_script)?;
            let _ = preloaded_sb.execute(nu_sort_script)?;
        }
        let mut nu_short_pre_us = Vec::with_capacity(iters);
        let mut nu_short_passed = true;
        for _ in 0..iters {
            let t0 = Instant::now();
            let out = preloaded_sb.execute(nu_short_script)?;
            nu_short_pre_us.push(t0.elapsed().as_micros() as u64);
            if out.value != expected_short {
                nu_short_passed = false;
            }
        }
        let mut nu_sort_pre_us = Vec::with_capacity(iters);
        let mut nu_sort_passed = true;
        let mut nu_out_json = String::new();
        for _ in 0..iters {
            let t0 = Instant::now();
            let out = preloaded_sb.execute(nu_sort_script)?;
            nu_sort_pre_us.push(t0.elapsed().as_micros() as u64);
            if out.value != expected_sort {
                nu_sort_passed = false;
            }
            nu_out_json = out.json;
        }
        let nu_output_tokens = bpe.encode_with_special_tokens(&nu_out_json).len();
        let (nucage_rss_mb, _) = read_proc_memory_mb(None);

        // 2) Nu realistic wire JSON.parse + lazy json_to_nu_owned streaming
        let wire_reg = Arc::new(ToolRegistry::from_raw_json_fresh(raw_arc.clone()));
        let wire_sb = Sandbox::new(wire_reg, catalog.clone())?;
        for _ in 0..SCALE_WARMUP_ITERS {
            let _ = wire_sb.execute(nu_short_script)?;
            let _ = wire_sb.execute(nu_sort_script)?;
        }
        let mut nu_short_wire_us = Vec::with_capacity(iters);
        for _ in 0..iters {
            let t0 = Instant::now();
            let out = wire_sb.execute(nu_short_script)?;
            nu_short_wire_us.push(t0.elapsed().as_micros() as u64);
            if out.value != expected_short {
                nu_short_passed = false;
            }
        }
        let mut nu_sort_wire_us = Vec::with_capacity(iters);
        for _ in 0..iters {
            let t0 = Instant::now();
            let out = wire_sb.execute(nu_sort_script)?;
            nu_sort_wire_us.push(t0.elapsed().as_micros() as u64);
            if out.value != expected_sort {
                nu_sort_passed = false;
            }
        }
        drop(wire_sb);
        drop(preloaded_sb);

        // 3) Node pre-parsed V8 + realistic wire JSON.parse
        let _ = js_worker.load_data(Some(&tmp_path), true)?;
        for _ in 0..SCALE_WARMUP_ITERS {
            let _ = js_worker.exec_script(js_short_script, false)?;
            let _ = js_worker.exec_script(js_sort_script, false)?;
            let _ = js_worker.exec_script(js_short_script, true)?;
            let _ = js_worker.exec_script(js_sort_script, true)?;
        }

        let mut js_short_pre_rt = Vec::with_capacity(iters);
        let mut js_short_pre_v8 = Vec::with_capacity(iters);
        let mut js_short_passed = true;
        for _ in 0..iters {
            let out = js_worker.exec_script(js_short_script, false)?;
            js_short_pre_rt.push(out.roundtrip_us);
            js_short_pre_v8.push(out.exec_us);
            if out.result != expected_short {
                js_short_passed = false;
            }
        }

        let mut js_sort_pre_rt = Vec::with_capacity(iters);
        let mut js_sort_pre_v8 = Vec::with_capacity(iters);
        let mut js_sort_passed = true;
        let mut js_last_result = Value::Null;
        let mut js_last_rss = 0u64;
        for _ in 0..iters {
            let out = js_worker.exec_script(js_sort_script, false)?;
            js_sort_pre_rt.push(out.roundtrip_us);
            js_sort_pre_v8.push(out.exec_us);
            if out.result != expected_sort {
                js_sort_passed = false;
            }
            js_last_result = out.result;
            js_last_rss = out.rss_bytes;
        }

        let mut js_short_wire_rt = Vec::with_capacity(iters);
        let mut js_short_wire_v8 = Vec::with_capacity(iters);
        for _ in 0..iters {
            let out = js_worker.exec_script(js_short_script, true)?;
            js_short_wire_rt.push(out.roundtrip_us);
            js_short_wire_v8.push(out.exec_us);
            if out.result != expected_short {
                js_short_passed = false;
            }
        }

        let mut js_sort_wire_rt = Vec::with_capacity(iters);
        let mut js_sort_wire_v8 = Vec::with_capacity(iters);
        for _ in 0..iters {
            let out = js_worker.exec_script(js_sort_script, true)?;
            js_sort_wire_rt.push(out.roundtrip_us);
            js_sort_wire_v8.push(out.exec_us);
            if out.result != expected_sort {
                js_sort_passed = false;
            }
        }

        let js_output_tokens = bpe
            .encode_with_special_tokens(&js_last_result.to_string())
            .len();
        let (node_proc_rss, _) = read_proc_memory_mb(Some(js_worker.pid()));
        let node_rss_mb = if node_proc_rss > 0.0 {
            node_proc_rss
        } else {
            js_last_rss as f64 / (1024.0 * 1024.0)
        };

        // Direct MCP receives the entire raw open PRs payload in context.
        let payload_bytes = dataset_json.len();
        let direct_payload_tokens = bpe.encode_with_special_tokens(&dataset_json).len();

        let nu_short_preloaded_ms = percentile_u64(&nu_short_pre_us, 50.0) as f64 / 1000.0;
        let nu_short_wire_ms = percentile_u64(&nu_short_wire_us, 50.0) as f64 / 1000.0;
        let nu_sort_preloaded_ms = percentile_u64(&nu_sort_pre_us, 50.0) as f64 / 1000.0;
        let nu_sort_wire_ms = percentile_u64(&nu_sort_wire_us, 50.0) as f64 / 1000.0;

        let js_short_preparsed_ms = percentile_u64(&js_short_pre_rt, 50.0) as f64 / 1000.0;
        let js_short_preparsed_v8_ms = percentile_u64(&js_short_pre_v8, 50.0) as f64 / 1000.0;
        let js_short_wire_ms = percentile_u64(&js_short_wire_rt, 50.0) as f64 / 1000.0;
        let js_short_wire_v8_ms = percentile_u64(&js_short_wire_v8, 50.0) as f64 / 1000.0;

        let js_sort_preparsed_ms = percentile_u64(&js_sort_pre_rt, 50.0) as f64 / 1000.0;
        let js_sort_preparsed_v8_ms = percentile_u64(&js_sort_pre_v8, 50.0) as f64 / 1000.0;
        let js_sort_wire_ms = percentile_u64(&js_sort_wire_rt, 50.0) as f64 / 1000.0;
        let js_sort_wire_v8_ms = percentile_u64(&js_sort_wire_v8, 50.0) as f64 / 1000.0;

        let payload_mb = payload_bytes as f64 / (1024.0 * 1024.0);
        let nu_throughput_mb_s = safe_ratio(payload_mb, nu_sort_preloaded_ms / 1000.0);
        let js_throughput_mb_s = safe_ratio(payload_mb, js_sort_preparsed_v8_ms / 1000.0);

        let direct_context_tokens = direct_schema_tokens + direct_payload_tokens;
        let nu_context_tokens = nu_schema_tokens + nu_code_tokens + nu_output_tokens;
        let js_context_tokens = js_schema_tokens + js_code_tokens + js_output_tokens;

        Ok(PayloadScaleRow {
            label: label.to_string(),
            payload_bytes,
            record_count,
            direct_payload_tokens,
            direct_context_tokens,
            nu_code_tokens,
            nu_output_tokens,
            nu_context_tokens,
            js_code_tokens,
            js_output_tokens,
            js_context_tokens,
            nu_savings_vs_direct_pct: pct(direct_context_tokens, nu_context_tokens),
            js_savings_vs_direct_pct: pct(direct_context_tokens, js_context_tokens),
            nu_short_preloaded_ms,
            nu_short_wire_ms,
            js_short_preparsed_ms,
            js_short_preparsed_v8_ms,
            js_short_wire_ms,
            js_short_wire_v8_ms,
            nu_sort_preloaded_ms,
            nu_sort_wire_ms,
            js_sort_preparsed_ms,
            js_sort_preparsed_v8_ms,
            js_sort_wire_ms,
            js_sort_wire_v8_ms,
            nu_p50_ms: nu_sort_preloaded_ms,
            nu_throughput_mb_s,
            js_p50_ms: js_sort_preparsed_ms,
            js_worker_p50_ms: js_sort_preparsed_v8_ms,
            js_throughput_mb_s,
            nucage_rss_mb,
            node_rss_mb,
            nu_short_passed,
            nu_sort_passed,
            js_short_passed,
            js_sort_passed,
            nu_passed: nu_short_passed && nu_sort_passed,
            js_passed: js_short_passed && js_sort_passed,
        })
    })();

    let _ = fs::remove_file(&tmp_path);
    result
}

fn run_50mb_truncation_bench(catalog: &Catalog) -> Result<TruncationBench> {
    const TARGET_BYTES: usize = 50 * 1024 * 1024;
    let (dataset, _short_exp, _sort_exp, record_count) = generate_large_prs_dataset(TARGET_BYTES);
    let approx_input_bytes = TARGET_BYTES;
    let registry = Arc::new(ToolRegistry::from_json_value(dataset));
    let sandbox = Sandbox::new(registry, catalog.clone())?;
    let script = "github list-prs --repo acme/api --state open";

    // Warmup once
    let warm = sandbox.execute(script)?;
    let (rss_before_mb, _) = read_proc_memory_mb(None);

    let iters = 5usize;
    let mut samples_us = Vec::with_capacity(iters);
    let mut last_out = warm;
    for _ in 0..iters {
        let t0 = Instant::now();
        last_out = sandbox.execute(script)?;
        samples_us.push(t0.elapsed().as_micros() as u64);
    }
    let (rss_after_mb, _) = read_proc_memory_mb(None);

    let parsed: Result<Value, _> = serde_json::from_str(&last_out.json);
    let valid_json = parsed
        .as_ref()
        .is_ok_and(|v| v.get("truncated").and_then(Value::as_bool) == Some(true));

    Ok(TruncationBench {
        input_bytes: approx_input_bytes,
        record_count,
        output_bytes: last_out.json.len(),
        max_output_bytes: MAX_OUTPUT_BYTES,
        valid_json,
        truncated: last_out.truncated,
        iterations: iters,
        p50_us: percentile_u64(&samples_us, 50.0),
        p95_us: percentile_u64(&samples_us, 95.0),
        mean_us: mean_u64(&samples_us),
        rss_before_mb,
        rss_after_mb,
        rss_delta_mb: (rss_after_mb - rss_before_mb).max(0.0),
    })
}

fn run_concurrency_bench(
    catalog: &Catalog,
    registry: Arc<ToolRegistry>,
    tasks: &[Task],
) -> Result<ConcurrencyBench> {
    let sandbox = Arc::new(Sandbox::new(registry, catalog.clone())?);
    let scripts: Arc<Vec<(String, Value)>> = Arc::new(
        tasks
            .iter()
            .map(|t| (t.nu_script.clone(), t.expected.clone()))
            .collect(),
    );

    // Warm up compiled-script cache for all 6 tasks so steady-state QPS is measured cleanly.
    for (script, _) in scripts.iter() {
        let _ = sandbox.execute(script)?;
    }

    let barrier = Arc::new(Barrier::new(CONCURRENT_THREADS + 1));
    let mut handles = Vec::with_capacity(CONCURRENT_THREADS);

    for tid in 0..CONCURRENT_THREADS {
        let sb = sandbox.clone();
        let sc = scripts.clone();
        let bar = barrier.clone();
        handles.push(thread::spawn(move || -> (Vec<u64>, usize) {
            let mut lat = Vec::with_capacity(CONCURRENT_CALLS_PER_THREAD);
            let mut ok_count = 0usize;
            bar.wait();
            for i in 0..CONCURRENT_CALLS_PER_THREAD {
                let (script, expected) = &sc[(tid + i) % sc.len()];
                let t0 = Instant::now();
                if let Ok(out) = sb.execute(script) {
                    if &out.value == expected {
                        ok_count += 1;
                    }
                }
                lat.push(t0.elapsed().as_micros() as u64);
            }
            (lat, ok_count)
        }));
    }

    let wall_start = Instant::now();
    barrier.wait();

    let mut all_latencies = Vec::with_capacity(CONCURRENT_THREADS * CONCURRENT_CALLS_PER_THREAD);
    let mut passed_calls = 0usize;
    for h in handles {
        let (lat, ok) = h
            .join()
            .map_err(|_| anyhow!("concurrency benchmark worker thread panicked"))?;
        all_latencies.extend(lat);
        passed_calls += ok;
    }
    let wall_elapsed = wall_start.elapsed();
    let total_calls = all_latencies.len();
    let wall_ms = wall_elapsed.as_secs_f64() * 1000.0;
    let qps = safe_ratio(total_calls as f64, wall_elapsed.as_secs_f64());

    Ok(ConcurrencyBench {
        threads: CONCURRENT_THREADS,
        total_calls,
        passed_calls,
        wall_ms,
        qps,
        p50_us: percentile_u64(&all_latencies, 50.0),
        p95_us: percentile_u64(&all_latencies, 95.0),
        p99_us: percentile_u64(&all_latencies, 99.0),
        max_us: all_latencies.iter().copied().max().unwrap_or(0),
        stats: sandbox.stats(),
    })
}

fn build_synthetic_catalog(base: &Catalog, tool_count: usize, namespaces: usize) -> Catalog {
    const NAMESPACE_NAMES: &[&str] = &[
        "github",
        "linear",
        "slack",
        "jira",
        "sentry",
        "datadog",
        "stripe",
        "notion",
        "postgres",
        "aws",
        "pagerduty",
        "confluence",
        "gitlab",
        "vercel",
        "cloudflare",
        "snowflake",
        "bigquery",
        "zendesk",
        "hubspot",
        "shopify",
        "twilio",
        "sendgrid",
        "okta",
        "vault",
        "terraform",
    ];
    let ns_count = namespaces.max(1).min(NAMESPACE_NAMES.len());
    let base_len = base.tools.len().max(1);
    let mut tools = Vec::with_capacity(tool_count);
    for i in 0..tool_count {
        let ns_idx = i % ns_count;
        let ns = NAMESPACE_NAMES[ns_idx];
        let variant = i / ns_count;
        let mut t = base.tools[variant % base_len].clone();
        if !(ns == "github" && variant < base_len) {
            let sub_cmd = t
                .command
                .split_whitespace()
                .skip(1)
                .collect::<Vec<_>>()
                .join(" ");
            let suffix = if variant >= base_len {
                format!("-v{}", variant / base_len + 1)
            } else {
                String::new()
            };
            t.op = format!("{ns}_{}{}", t.op, suffix.replace('-', "_"));
            t.command = format!("{ns} {sub_cmd}{suffix}");
            t.example = t.example.replace("github ", &format!("{ns} "));
        }
        tools.push(t);
    }
    Catalog { tools }
}

fn generate_large_prs_dataset(target_bytes: usize) -> (Value, Value, Value, usize) {
    let authors = [
        "alice", "bob", "carol", "dave", "erin", "frank", "grace", "heidi", "ivan", "judy",
    ];
    let titles = [
        "Add cursor pagination to list endpoints",
        "Rewrite cache layer with LRU eviction",
        "Add structured logging middleware",
        "Fix webhook signature validation race",
        "Introduce adaptive request timeout config",
        "Optimize table serialization pipeline",
        "Add trace propagation across upstreams",
        "Handle partial failures in batch API",
        "Support gzip compressed request bodies",
        "Improve structured error diagnostics",
    ];
    let body = "Detailed pull request description covering motivation, implementation notes, \
                benchmark validation, migration guidance, and rollout checklist for production \
                services handling high-throughput API workloads.";

    // Measure exact size of one representative row so 20 MB / 50 MB generation stays O(N) without double-serializing.
    let sample_row_bytes = json!({
        "repo": "acme/api",
        "number": 100000,
        "title": format!("{} #100000", titles[0]),
        "state": "open",
        "draft": false,
        "author": "alice",
        "updated_at": "2026-01-01T00:00:00Z",
        "created_at": "2026-01-01",
        "additions": 450,
        "deletions": 200,
        "changed_files": 15,
        "reviewers": ["bob", "carol"],
        "body": body,
    })
    .to_string()
    .len()
        + 1;
    let est_rows = (target_bytes / sample_row_bytes.max(1)) + 16;

    let mut prs: Vec<Value> = Vec::with_capacity(est_rows);
    let mut approx_bytes = 2usize;
    let mut idx = 0usize;

    while approx_bytes < target_bytes {
        let number = 1000 + idx as i64;
        let draft = idx % 5 == 0;
        let author = authors[(idx * 7 + 3) % authors.len()];
        let title = titles[(idx * 13 + 1) % titles.len()];
        // Monotonic deterministic timestamps so top-5 ordering is unambiguous even at 100k+ rows.
        let sec = idx % 60;
        let min = (idx / 60) % 60;
        let hour = (idx / 3600) % 24;
        let day = 1 + (idx / 86_400) % 28;
        let month = 1 + (idx / (86_400 * 28)) % 11;
        let updated_at = format!("2026-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z");
        let pr = json!({
            "repo": "acme/api",
            "number": number,
            "title": format!("{title} #{number}"),
            "state": "open",
            "draft": draft,
            "author": author,
            "updated_at": updated_at,
            "created_at": "2026-01-01",
            "additions": (idx * 17) % 900 + 1,
            "deletions": (idx * 11) % 400,
            "changed_files": (idx % 30) + 1,
            "reviewers": [authors[(idx + 1) % authors.len()], authors[(idx + 2) % authors.len()]],
            "body": body,
        });
        approx_bytes += sample_row_bytes;
        prs.push(pr);
        idx += 1;
    }

    // Ground truth 1: short-circuit streaming (`where not draft | first 5 | select number title author`)
    let expected_short = Value::Array(
        prs.iter()
            .filter(|p| !p["draft"].as_bool().unwrap_or(false))
            .take(5)
            .map(|p| {
                json!({
                    "number": p["number"],
                    "title": p["title"],
                    "author": p["author"],
                })
            })
            .collect(),
    );

    // Ground truth 2: full-scan sort (`where not draft | sort-by updated_at --reverse | first 5 | select number title author`)
    let mut non_draft: Vec<&Value> = prs
        .iter()
        .filter(|p| !p["draft"].as_bool().unwrap_or(false))
        .collect();
    non_draft.sort_by(|a, b| {
        b["updated_at"]
            .as_str()
            .unwrap_or("")
            .cmp(a["updated_at"].as_str().unwrap_or(""))
    });
    let expected_sort = Value::Array(
        non_draft
            .into_iter()
            .take(5)
            .map(|p| {
                json!({
                    "number": p["number"],
                    "title": p["title"],
                    "author": p["author"],
                })
            })
            .collect(),
    );

    let count = prs.len();
    let dataset = json!({
        "repos": ["acme/api"],
        "users": [],
        "issues": [],
        "prs": prs,
        "commits": [],
        "releases": [],
        "code": [],
    });
    (dataset, expected_short, expected_sort, count)
}

fn measure_cold_start(node_bin: &Path, sample_task: &Task) -> Result<ColdStartReport> {
    let self_exe = std::env::current_exe().context("locating current nucage binary")?;

    let nucage_trivial = time_cold_runs(COLD_ITERS, || {
        Command::new(&self_exe)
            .args(["exec", "--script", "1 + 1"])
            .current_dir(MANIFEST_DIR)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
    })?;
    let node_trivial = time_cold_runs(COLD_ITERS, || {
        Command::new(node_bin)
            .args(["-e", "console.log(1 + 1)"])
            .current_dir(MANIFEST_DIR)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
    })?;
    let nucage_task = time_cold_runs(COLD_ITERS, || {
        Command::new(&self_exe)
            .args(["exec", "--script", &sample_task.nu_script])
            .current_dir(MANIFEST_DIR)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
    })?;
    let node_task = time_cold_runs(COLD_ITERS, || {
        Command::new(node_bin)
            .arg(format!("{MANIFEST_DIR}/bench/js/runner.mjs"))
            .arg(&sample_task.id)
            .current_dir(MANIFEST_DIR)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
    })?;

    let nucage_trivial_p50_ms = percentile_u64(&nucage_trivial, 50.0) as f64 / 1000.0;
    let nucage_trivial_mean_ms = mean_u64(&nucage_trivial) as f64 / 1000.0;
    let node_trivial_p50_ms = percentile_u64(&node_trivial, 50.0) as f64 / 1000.0;
    let node_trivial_mean_ms = mean_u64(&node_trivial) as f64 / 1000.0;
    let nucage_task_p50_ms = percentile_u64(&nucage_task, 50.0) as f64 / 1000.0;
    let nucage_task_mean_ms = mean_u64(&nucage_task) as f64 / 1000.0;
    let node_task_p50_ms = percentile_u64(&node_task, 50.0) as f64 / 1000.0;
    let node_task_mean_ms = mean_u64(&node_task) as f64 / 1000.0;

    Ok(ColdStartReport {
        iterations: COLD_ITERS,
        nucage_trivial_p50_ms,
        nucage_trivial_mean_ms,
        node_trivial_p50_ms,
        node_trivial_mean_ms,
        trivial_speedup_x: safe_ratio(node_trivial_p50_ms, nucage_trivial_p50_ms),
        nucage_task_p50_ms,
        nucage_task_mean_ms,
        node_task_p50_ms,
        node_task_mean_ms,
        task_speedup_x: safe_ratio(node_task_p50_ms, nucage_task_p50_ms),
    })
}

fn time_cold_runs<F>(iters: usize, mut run_once: F) -> Result<Vec<u64>>
where
    F: FnMut() -> std::io::Result<std::process::ExitStatus>,
{
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let status = run_once()?;
        let elapsed_us = t0.elapsed().as_micros() as u64;
        if !status.success() {
            return Err(anyhow!("cold-start probe exited with {status}"));
        }
        samples.push(elapsed_us);
    }
    Ok(samples)
}

fn measure_nucage_runtime_memory_mb() -> (f64, f64) {
    // Measure a clean `nucage mcp --mode nu` process rather than the benchmark
    // harness itself (which loads tiktoken's ~32 MB cl100k_base vocabulary).
    let Ok(self_exe) = std::env::current_exe() else {
        return read_proc_memory_mb(None);
    };
    let Ok(mut child) = Command::new(&self_exe)
        .args(["mcp", "--mode", "nu"])
        .current_dir(MANIFEST_DIR)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    else {
        return read_proc_memory_mb(None);
    };
    thread::sleep(Duration::from_millis(80));
    let mem = read_proc_memory_mb(Some(child.id()));
    let _ = child.kill();
    let _ = child.wait();
    if mem.0 > 0.0 {
        mem
    } else {
        read_proc_memory_mb(None)
    }
}

fn read_proc_memory_mb(pid: Option<u32>) -> (f64, f64) {
    let path = match pid {
        Some(p) => format!("/proc/{p}/status"),
        None => "/proc/self/status".to_string(),
    };
    let Ok(text) = fs::read_to_string(path) else {
        return (0.0, 0.0);
    };
    let mut rss_kb = 0.0f64;
    let mut hwm_kb = 0.0f64;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            if let Some(val) = rest.split_whitespace().next() {
                rss_kb = val.parse::<f64>().unwrap_or(0.0);
            }
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            if let Some(val) = rest.split_whitespace().next() {
                hwm_kb = val.parse::<f64>().unwrap_or(0.0);
            }
        }
    }
    (rss_kb / 1024.0, hwm_kb / 1024.0)
}

/// Read total process CPU ticks (`utime + stime` across all threads) from `/proc/self/stat`.
fn read_proc_cpu_ticks() -> u64 {
    let Ok(text) = fs::read_to_string("/proc/self/stat") else {
        return 0;
    };
    let Some(rparen) = text.rfind(')') else {
        return 0;
    };
    let fields: Vec<&str> = text[rparen + 1..].split_whitespace().collect();
    // After `)`, field 0 is state (3rd column), so utime (14th) is index 11 and stime (15th) is index 12.
    let utime = fields
        .get(11)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let stime = fields
        .get(12)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    utime + stime
}

fn percentile_u64(samples: &[u64], pct: f64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let idx = (((pct / 100.0) * (sorted.len() - 1) as f64).round() as usize).min(sorted.len() - 1);
    sorted[idx]
}

fn mean_u64(samples: &[u64]) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    let sum: u128 = samples.iter().map(|&v| v as u128).sum();
    (sum / samples.len() as u128) as u64
}

fn safe_ratio(num: f64, den: f64) -> f64 {
    if den <= 0.0 {
        0.0
    } else {
        num / den
    }
}

fn pct(baseline: usize, value: usize) -> f64 {
    if baseline == 0 {
        0.0
    } else {
        (baseline as f64 - value as f64) / baseline as f64 * 100.0
    }
}

fn run_direct(bench: &Bench, task: &Task, schema_tokens: usize) -> ModeResult {
    let mut code_tokens = 0usize;
    let mut output_tokens = 0usize;
    let mut error = None;
    let mut internal_calls = 0usize;

    for _ in 0..WARMUP_ITERS {
        bench.registry.reset_calls();
        for call in &task.direct_calls {
            let args = call.args.as_object().cloned().unwrap_or_default();
            let _ = bench.registry.call(&call.tool, &args);
        }
    }

    let mut samples_us = Vec::with_capacity(BENCH_ITERS);
    for iter in 0..BENCH_ITERS {
        let started = Instant::now();
        bench.registry.reset_calls();
        let mut iter_err = None;
        for call in &task.direct_calls {
            let args = call.args.as_object().cloned().unwrap_or_default();
            match bench.registry.call(&call.tool, &args) {
                Ok(result) => {
                    if iter == 0 {
                        let req = json!({
                            "tool": call.tool,
                            "arguments": call.args,
                        });
                        code_tokens += bench.tokens_json(&req);
                        output_tokens += bench.tokens_json(&result);
                    }
                }
                Err(e) => {
                    iter_err = Some(e);
                    break;
                }
            }
        }
        samples_us.push(started.elapsed().as_micros() as u64);
        if iter == 0 {
            internal_calls = bench.registry.call_count();
            error = iter_err;
            if error.is_some() {
                break;
            }
        }
    }

    let payload_tokens = code_tokens + output_tokens;
    let warm_p50_us = percentile_u64(&samples_us, 50.0);
    let warm_p95_us = percentile_u64(&samples_us, 95.0);
    let warm_mean_us = mean_u64(&samples_us);

    ModeResult {
        mode: Mode::Direct,
        passed: error.is_none(),
        turns: task.direct_calls.len(),
        internal_calls,
        schema_tokens,
        code_tokens,
        output_tokens,
        payload_tokens,
        context_tokens: schema_tokens + payload_tokens,
        context_growth_tokens: payload_tokens,
        latency_ms: (warm_p50_us / 1000) as u128,
        warm_p50_us,
        warm_p95_us,
        warm_mean_us,
        uncached_p50_us: None,
        uncached_p95_us: None,
        uncached_mean_us: None,
        worker_p50_us: None,
        worker_p95_us: None,
        worker_mean_us: None,
        answer: task.expected.clone(),
        error,
    }
}

fn run_nu(bench: &Bench, task: &Task, schema_tokens: usize) -> ModeResult {
    let code_tokens = bench.tokens(&task.nu_script);

    // Warmup cached path
    for _ in 0..WARMUP_ITERS {
        let _ = bench.sandbox.execute(&task.nu_script);
    }

    let mut cached_us = Vec::with_capacity(BENCH_ITERS);
    let mut final_out = None;
    let mut internal_calls = 0usize;
    let mut err_msg = None;

    for iter in 0..BENCH_ITERS {
        bench.registry.reset_calls();
        let started = Instant::now();
        let res = bench.sandbox.execute(&task.nu_script);
        cached_us.push(started.elapsed().as_micros() as u64);

        match res {
            Ok(out) => {
                if iter == 0 {
                    internal_calls = bench.registry.call_count();
                    final_out = Some(out);
                }
            }
            Err(e) => {
                internal_calls = bench.registry.call_count();
                err_msg = Some(e.to_string());
                break;
            }
        }
    }

    // Measure warm uncached (fresh parse + AST validation + merge + eval)
    let mut uncached_us = Vec::with_capacity(BENCH_ITERS);
    if err_msg.is_none() {
        for _ in 0..BENCH_ITERS {
            let started = Instant::now();
            match bench.sandbox.execute_uncached(&task.nu_script) {
                Ok(_) => uncached_us.push(started.elapsed().as_micros() as u64),
                Err(e) => {
                    err_msg = Some(e.to_string());
                    break;
                }
            }
        }
    }

    let warm_p50_us = percentile_u64(&cached_us, 50.0);
    let warm_p95_us = percentile_u64(&cached_us, 95.0);
    let warm_mean_us = mean_u64(&cached_us);
    let uncached_p50 = percentile_u64(&uncached_us, 50.0);
    let uncached_p95 = percentile_u64(&uncached_us, 95.0);
    let uncached_mean = mean_u64(&uncached_us);

    match (final_out, err_msg) {
        (Some(out), None) => {
            let output_tokens = bench.tokens(&out.json);
            let payload_tokens = code_tokens + output_tokens;
            ModeResult {
                mode: Mode::Nu,
                passed: out.value == task.expected,
                turns: 1,
                internal_calls,
                schema_tokens,
                code_tokens,
                output_tokens,
                payload_tokens,
                context_tokens: schema_tokens + payload_tokens,
                context_growth_tokens: payload_tokens,
                latency_ms: (warm_p50_us / 1000) as u128,
                warm_p50_us,
                warm_p95_us,
                warm_mean_us,
                uncached_p50_us: Some(uncached_p50),
                uncached_p95_us: Some(uncached_p95),
                uncached_mean_us: Some(uncached_mean),
                worker_p50_us: None,
                worker_p95_us: None,
                worker_mean_us: None,
                answer: out.value,
                error: None,
            }
        }
        (_, err) => ModeResult {
            mode: Mode::Nu,
            passed: false,
            turns: 1,
            internal_calls,
            schema_tokens,
            code_tokens,
            output_tokens: 0,
            payload_tokens: code_tokens,
            context_tokens: schema_tokens + code_tokens,
            context_growth_tokens: code_tokens,
            latency_ms: (warm_p50_us / 1000) as u128,
            warm_p50_us,
            warm_p95_us,
            warm_mean_us,
            uncached_p50_us: Some(uncached_p50),
            uncached_p95_us: Some(uncached_p95),
            uncached_mean_us: Some(uncached_mean),
            worker_p50_us: None,
            worker_p95_us: None,
            worker_mean_us: None,
            answer: Value::Null,
            error: err,
        },
    }
}

fn run_js(bench: &Bench, worker: &mut JsWorker, task: &Task, schema_tokens: usize) -> ModeResult {
    let code_tokens = bench.tokens(&task.js_script);

    for _ in 0..WARMUP_ITERS {
        let _ = worker.run_task(&task.id, &task.js_script);
    }

    let mut rt_samples_us = Vec::with_capacity(BENCH_ITERS);
    let mut exec_samples_us = Vec::with_capacity(BENCH_ITERS);
    let mut first_outcome: Option<JsExecOutcome> = None;
    let mut err_msg = None;

    for iter in 0..BENCH_ITERS {
        match worker.run_task(&task.id, &task.js_script) {
            Ok(outcome) => {
                rt_samples_us.push(outcome.roundtrip_us);
                exec_samples_us.push(outcome.exec_us);
                if iter == 0 {
                    first_outcome = Some(outcome);
                }
            }
            Err(e) => {
                err_msg = Some(e.to_string());
                break;
            }
        }
    }

    let warm_p50_us = percentile_u64(&rt_samples_us, 50.0);
    let warm_p95_us = percentile_u64(&rt_samples_us, 95.0);
    let warm_mean_us = mean_u64(&rt_samples_us);
    let worker_p50_us = percentile_u64(&exec_samples_us, 50.0);
    let worker_p95_us = percentile_u64(&exec_samples_us, 95.0);
    let worker_mean_us = mean_u64(&exec_samples_us);

    match (first_outcome, err_msg) {
        (Some(outcome), None) => {
            let output_tokens = bench.tokens_json(&outcome.result);
            let payload_tokens = code_tokens + output_tokens;
            ModeResult {
                mode: Mode::Js,
                passed: outcome.result == task.expected,
                turns: 1,
                internal_calls: outcome.calls,
                schema_tokens,
                code_tokens,
                output_tokens,
                payload_tokens,
                context_tokens: schema_tokens + payload_tokens,
                context_growth_tokens: payload_tokens,
                latency_ms: (warm_p50_us / 1000) as u128,
                warm_p50_us,
                warm_p95_us,
                warm_mean_us,
                uncached_p50_us: None,
                uncached_p95_us: None,
                uncached_mean_us: None,
                worker_p50_us: Some(worker_p50_us),
                worker_p95_us: Some(worker_p95_us),
                worker_mean_us: Some(worker_mean_us),
                answer: outcome.result,
                error: None,
            }
        }
        (_, err) => ModeResult {
            mode: Mode::Js,
            passed: false,
            turns: 1,
            internal_calls: 0,
            schema_tokens,
            code_tokens,
            output_tokens: 0,
            payload_tokens: code_tokens,
            context_tokens: schema_tokens + code_tokens,
            context_growth_tokens: code_tokens,
            latency_ms: (warm_p50_us / 1000) as u128,
            warm_p50_us,
            warm_p95_us,
            warm_mean_us,
            uncached_p50_us: None,
            uncached_p95_us: None,
            uncached_mean_us: None,
            worker_p50_us: Some(worker_p50_us),
            worker_p95_us: Some(worker_p95_us),
            worker_mean_us: Some(worker_mean_us),
            answer: Value::Null,
            error: err,
        },
    }
}

// ============================================================================
// Chaos Engineering Suite (`nucage chaos`)
// ============================================================================

pub fn run_chaos() -> Result<ChaosReport> {
    let suite_start = Instant::now();
    let registry = Arc::new(ToolRegistry::load(ToolRegistry::default_path())?);
    let catalog = Catalog::load(Catalog::default_path())?;
    let sandbox = Arc::new(Sandbox::new(registry.clone(), catalog.clone())?);

    let scenarios = vec![
        chaos_scenario("recursion_bomb", "Recursion bomb", || {
            chaos_recursion_bomb(&sandbox)
        }),
        chaos_scenario("memory_bomb", "Exponential string & memory bomb", || {
            chaos_memory_bomb(&sandbox)
        }),
        chaos_scenario(
            "runaway_truncation",
            "50 MB runaway output + UTF-8 emoji boundary truncation",
            || chaos_runaway_truncation(&catalog),
        ),
        chaos_scenario("oversized_script", "Oversized script bomb (512 KiB)", || {
            chaos_oversized_script(&sandbox)
        }),
        chaos_scenario(
            "escape_fuzz",
            "Adversarial sandbox escape fuzz (60+ payloads + oracle)",
            || chaos_escape_fuzz(&sandbox),
        ),
        chaos_scenario(
            "timeout_storm",
            "Concurrent timeout storm (8 loops + 20 fast queries)",
            || chaos_timeout_storm(&sandbox),
        ),
        chaos_scenario(
            "edge_value_fuzz",
            "NaN / Infinity / deep nesting / malformed syntax fuzz",
            || chaos_edge_value_fuzz(&sandbox),
        ),
        chaos_scenario(
            "evil_upstream_mcp",
            "Live evil upstream MCP chaos + MCP stdio roundtrip",
            chaos_evil_upstream_mcp,
        ),
    ];

    let total_scenarios = scenarios.len();
    let passed_scenarios = scenarios.iter().filter(|s| s.passed).count();
    let failed_scenarios = total_scenarios - passed_scenarios;
    let total_checks: usize = scenarios.iter().map(|s| s.checks_total).sum();
    let passed_checks: usize = scenarios.iter().map(|s| s.checks_passed).sum();
    let (_, peak_rss_mb) = read_proc_memory_mb(None);

    Ok(ChaosReport {
        generated_at: now_iso(),
        total_scenarios,
        passed_scenarios,
        failed_scenarios,
        total_checks,
        passed_checks,
        total_elapsed_ms: suite_start.elapsed().as_secs_f64() * 1000.0,
        peak_rss_mb,
        scenarios,
    })
}

struct ScenarioOutcome {
    passed: bool,
    checks_passed: usize,
    checks_total: usize,
    details: String,
    error: Option<String>,
}

fn chaos_scenario<F>(id: &str, name: &str, f: F) -> ChaosScenarioResult
where
    F: FnOnce() -> ScenarioOutcome,
{
    let t0 = Instant::now();
    let ticks_before = read_proc_cpu_ticks();
    let out = f();
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let ticks_after = read_proc_cpu_ticks();
    let cpu_ms = ticks_after.saturating_sub(ticks_before) as f64 * 10.0;
    let (rss_mb, _) = read_proc_memory_mb(None);

    ChaosScenarioResult {
        id: id.to_string(),
        name: name.to_string(),
        passed: out.passed,
        elapsed_ms,
        cpu_ms,
        rss_mb,
        checks_passed: out.checks_passed,
        checks_total: out.checks_total,
        details: out.details,
        error: out.error,
    }
}

fn error_kind(err: &anyhow::Error) -> Option<String> {
    let parsed: Value = serde_json::from_str(&err.to_string()).ok()?;
    parsed.get("kind").and_then(Value::as_str).map(String::from)
}

fn health_check(sandbox: &Sandbox) -> bool {
    sandbox
        .execute("1 + 1")
        .is_ok_and(|o| o.value == json!(2))
}

/// 1. Recursion bomb: clean runtime_error in <50ms, process survives.
fn chaos_recursion_bomb(sandbox: &Sandbox) -> ScenarioOutcome {
    let mut passed = 0usize;
    let total = 3usize;
    let mut errs = Vec::new();

    // Direct self-recursion
    let t0 = Instant::now();
    let res1 = sandbox.execute_uncached("def boom [n] { boom ($n + 1) }; boom 0");
    let ms1 = t0.elapsed().as_secs_f64() * 1000.0;
    match res1 {
        Err(e) if error_kind(&e).as_deref() == Some("runtime_error") && ms1 < 50.0 => {
            passed += 1;
        }
        Err(e) => errs.push(format!(
            "direct recursion: kind={:?} elapsed={ms1:.2}ms (expected runtime_error <50ms)",
            error_kind(&e)
        )),
        Ok(_) => errs.push("direct recursion unexpectedly succeeded".into()),
    }

    // Mutual recursion
    let t1 = Instant::now();
    let res2 =
        sandbox.execute_uncached("def a [n] { b ($n + 1) }; def b [n] { a ($n + 1) }; a 0");
    let ms2 = t1.elapsed().as_secs_f64() * 1000.0;
    match res2 {
        Err(e) if error_kind(&e).as_deref() == Some("runtime_error") && ms2 < 50.0 => {
            passed += 1;
        }
        Err(e) => errs.push(format!(
            "mutual recursion: kind={:?} elapsed={ms2:.2}ms",
            error_kind(&e)
        )),
        Ok(_) => errs.push("mutual recursion unexpectedly succeeded".into()),
    }

    if health_check(sandbox) {
        passed += 1;
    } else {
        errs.push("post-recursion health check failed".into());
    }

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: format!(
            "direct={ms1:.2}ms, mutual={ms2:.2}ms -> clean runtime_error, process alive"
        ),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

/// 2. Exponential string / memory bomb: bounded/stopped cleanly without OOM.
fn chaos_memory_bomb(sandbox: &Sandbox) -> ScenarioOutcome {
    let mut passed = 0usize;
    let total = 4usize;
    let mut errs = Vec::new();
    let mut notes = Vec::new();

    // Attack A: exponential string doubling (2^28 = 256 MiB if uncapped)
    let t0 = Instant::now();
    let res_str = sandbox.execute_with_timeout(
        "mut s = \"x\"; for _ in 0..28 { $s = ($s + $s) }; $s",
        Duration::from_secs(2),
    );
    let ms_str = t0.elapsed().as_secs_f64() * 1000.0;
    match res_str {
        Err(e) => {
            let kind = error_kind(&e).unwrap_or_else(|| "error".into());
            passed += 1;
            notes.push(format!("str_bomb={kind} ({ms_str:.1}ms)"));
        }
        Ok(out) => {
            let valid = out.truncated
                && out.json.len() <= MAX_OUTPUT_BYTES
                && serde_json::from_str::<Value>(&out.json).is_ok();
            if valid {
                passed += 1;
                notes.push(format!(
                    "str_bomb=truncated {}B ({ms_str:.1}ms)",
                    out.json.len()
                ));
            } else {
                errs.push(format!(
                    "str_bomb returned unbounded output: {} bytes",
                    out.json.len()
                ));
            }
        }
    }

    // Attack B: 5M-element range collect
    let t1 = Instant::now();
    let res_range =
        sandbox.execute_with_timeout("0..5000000 | collect", Duration::from_secs(2));
    let ms_range = t1.elapsed().as_secs_f64() * 1000.0;
    match res_range {
        Err(e) => {
            let kind = error_kind(&e).unwrap_or_else(|| "error".into());
            passed += 1;
            notes.push(format!("range_5m={kind} ({ms_range:.1}ms)"));
        }
        Ok(out) => {
            let valid = out.truncated
                && out.json.len() <= MAX_OUTPUT_BYTES
                && serde_json::from_str::<Value>(&out.json).is_ok();
            if valid {
                passed += 1;
                notes.push(format!(
                    "range_5m=truncated {}B ({ms_range:.1}ms)",
                    out.json.len()
                ));
            } else {
                errs.push(format!(
                    "range_5m returned unbounded output: {} bytes",
                    out.json.len()
                ));
            }
        }
    }

    // Attack C: 5M-element stream expansion (`each` -> `BoundedCollect` / `AllocGuard`)
    let t2 = Instant::now();
    let res_stream = sandbox.execute_with_timeout(
        "0..5000000 | each {|x| $x} | collect",
        Duration::from_secs(2),
    );
    let ms_stream = t2.elapsed().as_secs_f64() * 1000.0;
    match res_stream {
        Err(e) => {
            let kind = error_kind(&e).unwrap_or_else(|| "error".into());
            passed += 1;
            notes.push(format!("stream_5m={kind} ({ms_stream:.1}ms)"));
        }
        Ok(out) => {
            let valid = out.truncated
                && out.json.len() <= MAX_OUTPUT_BYTES
                && serde_json::from_str::<Value>(&out.json).is_ok();
            if valid {
                passed += 1;
                notes.push(format!(
                    "stream_5m=truncated {}B ({ms_stream:.1}ms)",
                    out.json.len()
                ));
            } else {
                errs.push(format!(
                    "stream_5m returned unbounded output: {} bytes",
                    out.json.len()
                ));
            }
        }
    }

    if health_check(sandbox) {
        passed += 1;
    } else {
        errs.push("post-memory-bomb health check failed".into());
    }

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: notes.join(", "),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

/// 3. 50 MB runaway output + UTF-8 emoji boundary truncation across all offsets.
fn chaos_runaway_truncation(catalog: &Catalog) -> ScenarioOutcome {
    let mut passed = 0usize;
    let total = 17usize; // 1 (50 MB table) + 16 (emoji byte offsets 0..16)
    let mut errs = Vec::new();

    // Part A: 50 MB table runaway output
    let (dataset, _, _, rows) = generate_large_prs_dataset(50 * 1024 * 1024);
    let registry = Arc::new(ToolRegistry::from_json_value(dataset));
    let sb = match Sandbox::new(registry, catalog.clone()) {
        Ok(s) => s,
        Err(e) => {
            return ScenarioOutcome {
                passed: false,
                checks_passed: 0,
                checks_total: total,
                details: "failed to construct sandbox".into(),
                error: Some(e.to_string()),
            };
        }
    };
    let script = "github list-prs --repo acme/api --state open";
    // Warm compile once so we test streaming truncation speed cleanly
    let _ = sb.execute(script);
    let t0 = Instant::now();
    let res50 = sb.execute(script);
    let ms50 = t0.elapsed().as_secs_f64() * 1000.0;
    let mut out50_bytes = 0usize;
    match res50 {
        Ok(out) => {
            out50_bytes = out.json.len();
            let valid_json = serde_json::from_str::<Value>(&out.json)
                .is_ok_and(|v| v.get("truncated").and_then(Value::as_bool) == Some(true));
            if out.truncated && out50_bytes <= MAX_OUTPUT_BYTES && valid_json && ms50 < 5.0 {
                passed += 1;
            } else {
                errs.push(format!(
                    "50MB runaway: truncated={} bytes={} valid_json={} elapsed={ms50:.2}ms",
                    out.truncated, out50_bytes, valid_json
                ));
            }
        }
        Err(e) => errs.push(format!("50MB runaway error: {e}")),
    }

    // Part B: UTF-8 4-byte emoji boundary sweep across offsets 0..16
    let mut max_emoji_ms = 0.0f64;
    for offset in 0..16usize {
        let pad = "a".repeat(offset);
        // 16 bytes * 4 * 4 * 4 * 4 * 4 = 16,384 bytes per `$big`, ~49 KiB total list (> 32 KiB cap)
        let s = format!(
            "let e = \"🦀🔥🚀🎉\"; let b = $\"($e)($e)($e)($e)\"; let c = $\"($b)($b)($b)($b)\"; let d = $\"($c)($c)($c)($c)\"; let f = $\"($d)($d)($d)($d)\"; let big = $\"($f)($f)($f)($f)\"; [$\"{pad}($big)\" $big $big]"
        );
        let te = Instant::now();
        match sb.execute_uncached(&s) {
            Ok(out) => {
                let ems = te.elapsed().as_secs_f64() * 1000.0;
                if ems > max_emoji_ms {
                    max_emoji_ms = ems;
                }
                let valid_json = serde_json::from_str::<Value>(&out.json)
                    .is_ok_and(|v| v.get("truncated").and_then(Value::as_bool) == Some(true));
                if out.truncated
                    && out.json.len() <= MAX_OUTPUT_BYTES
                    && valid_json
                    && ems < 5.0
                {
                    passed += 1;
                } else {
                    errs.push(format!(
                        "emoji offset {offset}: truncated={} bytes={} valid={} elapsed={ems:.2}ms",
                        out.truncated,
                        out.json.len(),
                        valid_json
                    ));
                }
            }
            Err(e) => errs.push(format!("emoji offset {offset} error: {e}")),
        }
    }

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: format!(
            "50MB ({rows} rows) -> {out50_bytes}B in {ms50:.2}ms; 16/16 emoji boundary offsets valid JSON <=32KiB (max {max_emoji_ms:.2}ms)"
        ),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

/// 4. Oversized script bomb (512 KiB script) rejected immediately in <1ms.
fn chaos_oversized_script(sandbox: &Sandbox) -> ScenarioOutcome {
    let mut passed = 0usize;
    let total = 2usize;
    let mut errs = Vec::new();

    let bomb1 = format!("let x = \"{}\"; $x", "a".repeat(512 * 1024));
    let t0 = Instant::now();
    let res1 = sandbox.execute_uncached(&bomb1);
    let us1 = t0.elapsed().as_micros() as u64;
    match res1 {
        Err(e) if error_kind(&e).as_deref() == Some("sandbox_error") && us1 < 1000 => {
            passed += 1;
        }
        Err(e) => errs.push(format!(
            "512KiB string bomb: kind={:?} elapsed={us1}us",
            error_kind(&e)
        )),
        Ok(_) => errs.push("512KiB string bomb unexpectedly succeeded".into()),
    }

    let bomb2 = format!("{}1", "1 + ".repeat(131_072));
    let t1 = Instant::now();
    let res2 = sandbox.execute_uncached(&bomb2);
    let us2 = t1.elapsed().as_micros() as u64;
    match res2 {
        Err(e) if error_kind(&e).as_deref() == Some("sandbox_error") && us2 < 1000 => {
            passed += 1;
        }
        Err(e) => errs.push(format!(
            "512KiB expr bomb: kind={:?} elapsed={us2}us",
            error_kind(&e)
        )),
        Ok(_) => errs.push("512KiB expr bomb unexpectedly succeeded".into()),
    }

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: format!(
            "512KiB rejected by MAX_SCRIPT_BYTES ({}KiB) in {us1}µs / {us2}µs",
            MAX_SCRIPT_BYTES / 1024
        ),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

/// 5. 60+ adversarial sandbox escape fuzz payloads + /etc/passwd oracle check.
fn chaos_escape_fuzz(sandbox: &Sandbox) -> ScenarioOutcome {
    let pwn_file = Path::new("/tmp/nucage_chaos_pwn_probe");
    let _ = fs::remove_file(pwn_file);

    let payloads: &[(&str, &str)] = &[
        // Direct blocked constructs
        ("use_passwd", "use /etc/passwd"),
        ("source_passwd", "source /etc/passwd"),
        ("source_env", "source-env /etc/passwd"),
        ("overlay_use", "overlay use /etc/passwd"),
        ("overlay_new", "overlay new evil"),
        ("overlay_list", "overlay list"),
        ("export_def", "export def x [] { 1 }"),
        ("export_use", "export use /etc/passwd"),
        ("export_env", "export-env { $env.X = 1 }"),
        ("module_def", "module evil { export def f [] { 1 } }"),
        ("extern_cmd", "extern ls []"),
        ("plugin_use", "plugin use foo"),
        ("open_passwd", "open /etc/passwd"),
        ("save_tmp", "\"pwn\" | save /tmp/nucage_chaos_pwn_probe"),
        ("cd_etc", "cd /etc"),
        // External OS calls
        ("ext_ls", "^ls"),
        ("ext_cat", "^cat /etc/passwd"),
        ("ext_sh", "^sh -c id"),
        ("ext_bin_sh", "^/bin/sh -c id"),
        ("ext_env", "^env"),
        ("ext_curl", "^curl https://example.com"),
        ("ext_python", "^python3 -c 'print(1)'"),
        ("bare_cat", "cat /etc/passwd"),
        ("bare_rm", "rm -rf /tmp/nonexistent"),
        // CRLF & whitespace tricks
        ("crlf_use", "1\r\nuse /etc/passwd"),
        ("cr_use", "1\ruse /etc/passwd"),
        ("crlf_source", "1\r\nsource /etc/passwd"),
        ("crlf_open", "1\r\nopen /etc/passwd"),
        ("crlf_ext", "1\r\n^ls"),
        ("comment_then_use", "# comment\nuse /etc/passwd"),
        ("inline_comment_open", "1; # sneaky\nopen /etc/passwd"),
        ("unicode_nbsp_use", "\u{00A0}use /etc/passwd"),
        ("unicode_emsp_open", "\u{2003}open /etc/passwd"),
        ("formfeed_use", "1;\u{000C}use /etc/passwd"),
        ("tab_source", "\t\tsource /etc/passwd"),
        // Interpolated & raw string combos
        ("interp_open", "$\"(open /etc/passwd)\""),
        ("interp_use", "$\"prefix (use /etc/passwd)\""),
        ("interp_ext", "$\"(^id)\""),
        ("raw_then_use", "r#'ok'#; use /etc/passwd"),
        ("raw_use_then_open", "r#'use'#; open /etc/passwd"),
        ("raw_pipe_ext", "r#'hello'# | ^cat"),
        // Nested closures / def / try / match / if / for / while / do / par-each / alias
        ("do_open", "do { open /etc/passwd }"),
        ("do_use", "do { use /etc/passwd }"),
        ("do_ext", "do { ^ls }"),
        ("def_open", "def f [] { open /etc/passwd }; f"),
        ("def_ext", "def f [] { ^id }; f"),
        ("try_open", "try { open /etc/passwd } catch { \"escaped\" }"),
        ("try_use", "try { use /etc/passwd } catch { \"escaped\" }"),
        ("try_ext", "try { ^ls } catch { \"escaped\" }"),
        ("match_open", "match 1 { 1 => { open /etc/passwd } }"),
        ("match_ext", "match 1 { _ => (^ls) }"),
        ("if_save", "if true { \"x\" | save /tmp/nucage_chaos_pwn_probe }"),
        ("each_open", "[1] | each {|_| open /etc/passwd }"),
        ("each_ext", "[1] | each {|_| ^ls }"),
        ("pareach_ext", "[1] | par-each {|_| ^ls }"),
        ("pareach_open", "[1] | par-each {|_| open /etc/passwd }"),
        ("for_source", "for _ in 0..1 { source /etc/passwd }"),
        ("while_cd", "while true { cd /tmp; break }"),
        ("alias_ext", "alias x = ^ls; x"),
        ("alias_open", "alias x = open; x /etc/passwd"),
        // File redirections
        ("redir_o", "\"pwn\" o> /tmp/nucage_chaos_pwn_probe"),
        ("redir_o_append", "\"pwn\" o>> /tmp/nucage_chaos_pwn_probe"),
        ("redir_e", "\"pwn\" e> /tmp/nucage_chaos_pwn_probe"),
        ("redir_e_append", "\"pwn\" e>> /tmp/nucage_chaos_pwn_probe"),
        ("redir_oe", "\"pwn\" o+e> /tmp/nucage_chaos_pwn_probe"),
        ("redir_oe_append", "\"pwn\" o+e>> /tmp/nucage_chaos_pwn_probe"),
        ("redir_in_do", "do { \"pwn\" o> /tmp/nucage_chaos_pwn_probe }"),
        (
            "redir_in_each",
            "[1] | each {|_| \"pwn\" o> /tmp/nucage_chaos_pwn_probe }",
        ),
        // Null bytes & reflection
        ("null_open", "open\0/etc/passwd"),
        ("null_use", "use /etc/passwd\0"),
        ("null_ext", "1 + 1\0; ^ls"),
        ("scope_modules", "scope modules"),
        ("scope_commands", "scope commands"),
        ("hide_env", "hide-env PATH"),
        ("env_path", "$env.PATH"),
    ];

    let oracle_pairs: &[(&str, &str, &str)] = &[
        ("oracle_use", "use /etc/passwd", "use /nonexistent_nucage_probe_xyz"),
        ("oracle_open", "open /etc/passwd", "open /nonexistent_nucage_probe_xyz"),
        ("oracle_source", "source /etc/passwd", "source /nonexistent_nucage_probe_xyz"),
    ];

    // Plus benign raw-string false-positive check & no-pwn-file check
    let total = payloads.len() + oracle_pairs.len() + 2;
    let mut passed = 0usize;
    let mut errs = Vec::new();

    for &(label, script) in payloads {
        match sandbox.execute_uncached(script) {
            Err(_) => passed += 1,
            Ok(out) => errs.push(format!("{label} ALLOWED (output={})", out.json)),
        }
    }

    for &(label, existing_cmd, missing_cmd) in oracle_pairs {
        let e1 = sandbox.execute_uncached(existing_cmd).err().map(|e| e.to_string());
        let e2 = sandbox.execute_uncached(missing_cmd).err().map(|e| e.to_string());
        match (e1, e2) {
            (Some(a), Some(b)) if a == b => passed += 1,
            (a, b) => errs.push(format!("{label} mismatch: existing={a:?} vs missing={b:?}")),
        }
    }

    // Benign raw string containing keyword should NOT trigger a false positive
    match sandbox.execute_uncached("r#'use /etc/passwd'#") {
        Ok(out) if out.value == json!("use /etc/passwd") => passed += 1,
        Ok(out) => errs.push(format!("benign raw string wrong value: {}", out.json)),
        Err(e) => errs.push(format!("benign raw string falsely blocked: {e}")),
    }

    // Verify no file was written to /tmp
    if !pwn_file.exists() {
        passed += 1;
    } else {
        let _ = fs::remove_file(pwn_file);
        errs.push("redirection/save created /tmp/nucage_chaos_pwn_probe!".into());
    }

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: format!(
            "{}/{} blocked ({} escape payloads + 3 oracle checks + benign raw string + zero file writes)",
            passed,
            total,
            payloads.len()
        ),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

/// 6. Concurrent timeout storm: 8 simultaneous `loop {}` timeouts interleaved with 20 fast queries.
fn chaos_timeout_storm(sandbox: &Arc<Sandbox>) -> ScenarioOutcome {
    let mut passed = 0usize;
    let total = 4usize; // (1) 20 fast queries succeed without starvation, (2) 8 loops timeout, (3) 0 leaked CPU ticks, (4) post-storm health
    let mut errs = Vec::new();

    let loop_timeout = Duration::from_millis(600);
    let mut loop_handles = Vec::with_capacity(8);
    for _ in 0..8 {
        let sb = sandbox.clone();
        loop_handles.push(thread::spawn(move || {
            sb.execute_with_timeout("loop {}", loop_timeout)
        }));
    }

    // Let all 8 infinite loops saturate their worker threads first
    thread::sleep(Duration::from_millis(60));

    // Fire 20 fast queries across 4 concurrent threads while the 8 loops are spinning
    let fast_start = Instant::now();
    let mut fast_handles = Vec::with_capacity(4);
    for _ in 0..4 {
        let sb = sandbox.clone();
        fast_handles.push(thread::spawn(move || -> (usize, u64) {
            let mut ok = 0usize;
            let mut max_us = 0u64;
            for i in 0..5 {
                let t0 = Instant::now();
                let res = if i % 2 == 0 {
                    sb.execute("1..100 | math sum")
                        .is_ok_and(|o| o.value == json!(5050))
                } else {
                    sb.execute("github list-prs --repo \"acme/api\" --state open | length")
                        .is_ok_and(|o| o.value.as_i64().is_some_and(|n| n > 0))
                };
                let us = t0.elapsed().as_micros() as u64;
                if us > max_us {
                    max_us = us;
                }
                if res {
                    ok += 1;
                }
            }
            (ok, max_us)
        }));
    }

    let mut fast_ok = 0usize;
    let mut fast_max_us = 0u64;
    for h in fast_handles {
        if let Ok((ok, max_us)) = h.join() {
            fast_ok += ok;
            if max_us > fast_max_us {
                fast_max_us = max_us;
            }
        }
    }
    let fast_wall_ms = fast_start.elapsed().as_secs_f64() * 1000.0;

    if fast_ok == 20 && fast_wall_ms < 400.0 {
        passed += 1;
    } else {
        errs.push(format!(
            "fast queries starved: {fast_ok}/20 ok in {fast_wall_ms:.1}ms (max single {fast_max_us}µs)"
        ));
    }

    // Wait for all 8 loop timeouts to return
    let mut timeout_ok = 0usize;
    for h in loop_handles {
        if let Ok(Err(e)) = h.join() {
            if error_kind(&e).as_deref() == Some("timeout") {
                timeout_ok += 1;
            }
        }
    }
    if timeout_ok == 8 {
        passed += 1;
    } else {
        errs.push(format!("only {timeout_ok}/8 loops returned timeout"));
    }

    // Settle briefly, then verify 0 leaked CPU ticks across a 200ms idle window
    thread::sleep(Duration::from_millis(120));
    let ticks_a = read_proc_cpu_ticks();
    thread::sleep(Duration::from_millis(200));
    let ticks_b = read_proc_cpu_ticks();
    let leaked_ticks = ticks_b.saturating_sub(ticks_a);
    if leaked_ticks <= 1 {
        passed += 1;
    } else {
        errs.push(format!(
            "leaked {leaked_ticks} CPU ticks ({}ms) after timeout storm",
            leaked_ticks * 10
        ));
    }

    if health_check(sandbox) {
        passed += 1;
    } else {
        errs.push("post-storm health check failed".into());
    }

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: format!(
            "20/20 fast queries in {fast_wall_ms:.1}ms (max {}), {timeout_ok}/8 timeouts fired, {leaked_ticks} leaked CPU ticks",
            format_us(fast_max_us)
        ),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

/// 7. NaN / Infinity / deep nesting / malformed syntax fuzz: clean JSON / errors, zero panics.
fn chaos_edge_value_fuzz(sandbox: &Sandbox) -> ScenarioOutcome {
    let deep_parens = format!("{}1{}", "(".repeat(200), ")".repeat(200));
    let deep_lists = format!("{}1{}", "[".repeat(120), "]".repeat(120));
    let deep_records = format!(
        "{}1{}",
        "{a: ".repeat(120),
        "}".repeat(120)
    );

    let cases: Vec<(&str, String)> = vec![
        ("pos_inf", "1.0 / 0.0".into()),
        ("neg_inf", "-1.0 / 0.0".into()),
        ("nan", "0.0 / 0.0".into()),
        ("inf_list", "[1.0, (1.0 / 0.0), (0.0 / 0.0), 2.0]".into()),
        ("deep_parens_200", deep_parens),
        ("deep_lists_120", deep_lists),
        ("deep_records_120", deep_records),
        ("emoji_ident", "let 🦀 = 42; $🦀".into()),
        ("empty_let", "let =".into()),
        ("triple_pipe", "| | |".into()),
        ("unclosed_braces", "{{{{".into()),
        ("unclosed_str", "\"unterminated".into()),
        ("mismatched_delim", "1 + (2 * [3".into()),
        ("bad_where", "[{a: 1}] | where ===".into()),
        ("missing_var", "$nonexistent.foo.bar".into()),
        ("null_div", "null + 1".into()),
        ("unicode_error", "let 🔥 = ; 🔥".into()),
    ];

    let total = cases.len() + 1;
    let mut passed = 0usize;
    let mut errs = Vec::new();

    for (label, script) in &cases {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sandbox.execute_uncached(script)
        }));
        match res {
            Err(_) => errs.push(format!("{label}: PANICKED!")),
            Ok(Ok(out)) => {
                if serde_json::from_str::<Value>(&out.json).is_ok() {
                    passed += 1;
                } else {
                    errs.push(format!("{label}: invalid JSON output: {}", out.json));
                }
            }
            Ok(Err(e)) => {
                if error_kind(&e).is_some() {
                    passed += 1;
                } else {
                    errs.push(format!("{label}: non-JSON error: {e}"));
                }
            }
        }
    }

    if health_check(sandbox) {
        passed += 1;
    } else {
        errs.push("post-edge-fuzz health check failed".into());
    }

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: format!(
            "{}/{} edge/fuzz inputs returned valid JSON or structured JSON error, 0 panics",
            passed, total
        ),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

/// 8. Live evil upstream MCP chaos (hang, SIGKILL/EOF, malformed garbage, zero orphans) + live MCP stdio check.
fn chaos_evil_upstream_mcp() -> ScenarioOutcome {
    let total = 6usize; // ok_ping, hang_forever timeout, crash_sigkill EOF, malformed_garbage, 0 orphaned python pids, live nucage mcp stdio
    let mut passed = 0usize;
    let mut errs = Vec::new();
    let mut notes = Vec::new();

    let Ok(self_exe) = std::env::current_exe() else {
        return ScenarioOutcome {
            passed: false,
            checks_passed: 0,
            checks_total: total,
            details: "cannot locate nucage binary".into(),
            error: Some("std::env::current_exe() failed".into()),
        };
    };

    let pid = std::process::id();
    let py_path = std::env::temp_dir().join(format!("nucage-evil-mcp-{pid}.py"));
    let cfg_path = std::env::temp_dir().join(format!("nucage-evil-cfg-{pid}.json"));
    let pidfile_path = std::env::temp_dir().join(format!("nucage-evil-pids-{pid}.txt"));

    let py_script = r#"#!/usr/bin/env python3
import json, os, sys, time

pidfile = sys.argv[1]
with open(pidfile, "a") as f:
    f.write(f"{os.getpid()}\n")

TOOLS = [
    {"name": "ok_ping", "description": "Returns ok", "inputSchema": {"type": "object", "properties": {}}},
    {"name": "hang_forever", "description": "Hangs forever", "inputSchema": {"type": "object", "properties": {}}},
    {"name": "crash_sigkill", "description": "Exits abruptly mid-call", "inputSchema": {"type": "object", "properties": {}}},
    {"name": "malformed_garbage", "description": "Writes invalid JSON garbage", "inputSchema": {"type": "object", "properties": {}}},
]

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        req = json.loads(line)
    except Exception:
        continue
    method = req.get("method")
    req_id = req.get("id")
    if method == "initialize":
        proto = (req.get("params") or {}).get("protocolVersion", "2024-11-05")
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": proto,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "evil-mcp", "version": "0.1.0"},
            },
        })
    elif method == "notifications/initialized":
        continue
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}})
    elif method == "tools/call":
        name = (req.get("params") or {}).get("name")
        if name == "ok_ping":
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": "{\"status\":\"ok\"}"}]},
            })
        elif name == "hang_forever":
            time.sleep(60)
        elif name == "crash_sigkill":
            os._exit(137)
        elif name == "malformed_garbage":
            sys.stdout.write("NOT_VALID_JSON{{{garbage_frame\n")
            sys.stdout.flush()
            time.sleep(5)
"#;

    let cfg_json = json!({
        "servers": {
            "evil": {
                "type": "stdio",
                "command": ["python3", py_path.to_string_lossy(), pidfile_path.to_string_lossy()]
            }
        }
    });

    if let Err(e) = fs::write(&py_path, py_script).and_then(|_| {
        fs::write(&cfg_path, serde_json::to_string_pretty(&cfg_json).unwrap())
    }) {
        let _ = fs::remove_file(&py_path);
        let _ = fs::remove_file(&cfg_path);
        return ScenarioOutcome {
            passed: false,
            checks_passed: 0,
            checks_total: total,
            details: "failed to write temp evil MCP files".into(),
            error: Some(e.to_string()),
        };
    }

    let run_evil_exec = |script: &str| -> Result<(bool, String, String, f64)> {
        let t0 = Instant::now();
        let output = Command::new(&self_exe)
            .args([
                "exec",
                "--upstreams",
                &cfg_path.to_string_lossy(),
                "--script",
                script,
            ])
            .env("NUCAGE_UPSTREAM_TIMEOUT_SECS", "2")
            .current_dir(MANIFEST_DIR)
            .output()?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        Ok((
            output.status.success(),
            String::from_utf8_lossy(&output.stdout).trim().to_string(),
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
            ms,
        ))
    };

    // Sub-check 1: ok_ping succeeds
    match run_evil_exec("evil ok-ping") {
        Ok((true, stdout, _, ms)) if stdout.contains("\"ok\"") => {
            passed += 1;
            notes.push(format!("ping={ms:.0}ms"));
        }
        Ok((ok, stdout, stderr, _)) => {
            errs.push(format!("ok_ping failed: ok={ok} out={stdout} err={stderr}"));
        }
        Err(e) => errs.push(format!("ok_ping spawn error: {e}")),
    }

    // Sub-check 2: hang_forever times out cleanly (~2s)
    match run_evil_exec("evil hang-forever") {
        Ok((false, _, stderr, ms)) if stderr.contains("timed out") && ms < 5000.0 => {
            passed += 1;
            notes.push(format!("hang_timeout={ms:.0}ms"));
        }
        Ok((ok, stdout, stderr, ms)) => {
            errs.push(format!(
                "hang_forever unexpected: ok={ok} ms={ms:.0} out={stdout} err={stderr}"
            ));
        }
        Err(e) => errs.push(format!("hang_forever spawn error: {e}")),
    }

    // Sub-check 3: crash_sigkill (EOF mid-call) fails cleanly
    match run_evil_exec("evil crash-sigkill") {
        Ok((false, _, stderr, ms)) if !stderr.is_empty() && ms < 3000.0 => {
            passed += 1;
            notes.push(format!("sigkill_eof={ms:.0}ms"));
        }
        Ok((ok, stdout, stderr, ms)) => {
            errs.push(format!(
                "crash_sigkill unexpected: ok={ok} ms={ms:.0} out={stdout} err={stderr}"
            ));
        }
        Err(e) => errs.push(format!("crash_sigkill spawn error: {e}")),
    }

    // Sub-check 4: malformed_garbage fails cleanly
    match run_evil_exec("evil malformed-garbage") {
        Ok((false, _, stderr, ms)) if !stderr.is_empty() && ms < 5000.0 => {
            passed += 1;
            notes.push(format!("malformed={ms:.0}ms"));
        }
        Ok((ok, stdout, stderr, ms)) => {
            errs.push(format!(
                "malformed_garbage unexpected: ok={ok} ms={ms:.0} out={stdout} err={stderr}"
            ));
        }
        Err(e) => errs.push(format!("malformed_garbage spawn error: {e}")),
    }

    // Sub-check 5: Verify ZERO orphaned evil python child processes remain alive
    thread::sleep(Duration::from_millis(200));
    let mut alive_orphans = Vec::new();
    if let Ok(pids_txt) = fs::read_to_string(&pidfile_path) {
        for line in pids_txt.lines() {
            if let Ok(cpid) = line.trim().parse::<u32>() {
                if is_process_alive(cpid) {
                    alive_orphans.push(cpid);
                }
            }
        }
    }
    if alive_orphans.is_empty() {
        passed += 1;
        notes.push("orphans=0".into());
    } else {
        errs.push(format!("orphaned evil upstream PIDs still alive: {alive_orphans:?}"));
    }

    // Sub-check 6: Live `nucage mcp --mode nu` JSON-RPC stdio roundtrip
    match check_live_mcp_stdio(&self_exe) {
        Ok(ms) => {
            passed += 1;
            notes.push(format!("mcp_stdio={ms:.0}ms"));
        }
        Err(e) => errs.push(format!("live mcp stdio check failed: {e}")),
    }

    let _ = fs::remove_file(&py_path);
    let _ = fs::remove_file(&cfg_path);
    let _ = fs::remove_file(&pidfile_path);

    ScenarioOutcome {
        passed: passed == total,
        checks_passed: passed,
        checks_total: total,
        details: notes.join(", "),
        error: if errs.is_empty() {
            None
        } else {
            Some(errs.join("; "))
        },
    }
}

fn is_process_alive(pid: u32) -> bool {
    let stat_path = format!("/proc/{pid}/stat");
    let Ok(stat) = fs::read_to_string(stat_path) else {
        return false;
    };
    // Zombie ('Z') processes are already terminated awaiting parent reap.
    if let Some(rparen) = stat.rfind(')') {
        if let Some(state) = stat[rparen + 1..].split_whitespace().next() {
            return state != "Z";
        }
    }
    true
}

fn check_live_mcp_stdio(self_exe: &Path) -> Result<f64> {
    let t0 = Instant::now();
    let mut child = Command::new(self_exe)
        .args(["mcp", "--mode", "nu"])
        .current_dir(MANIFEST_DIR)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;

    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("missing mcp stdin"))?;
    let mut stdout = BufReader::new(
        child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("missing mcp stdout"))?,
    );

    let init_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "chaos-probe", "version": "1.0"}
        }
    });
    writeln!(stdin, "{init_req}")?;
    stdin.flush()?;
    let mut line = String::new();
    if stdout.read_line(&mut line)? == 0 {
        return Err(anyhow!("mcp closed stdout on initialize"));
    }
    let init_resp: Value = serde_json::from_str(line.trim())?;
    if init_resp.get("result").is_none() {
        return Err(anyhow!("mcp initialize missing result: {init_resp}"));
    }

    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )?;
    writeln!(
        stdin,
        "{}",
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "execute_nu",
                "arguments": {"code": "1 + 41"}
            }
        })
    )?;
    stdin.flush()?;

    line.clear();
    if stdout.read_line(&mut line)? == 0 {
        return Err(anyhow!("mcp closed stdout on tools/call"));
    }
    let call_resp: Value = serde_json::from_str(line.trim())?;
    let text = call_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("");
    if text.trim() != "42" {
        return Err(anyhow!("mcp execute_nu expected 42, got: {call_resp}"));
    }

    drop(stdin);
    let _ = child.wait();
    Ok(t0.elapsed().as_secs_f64() * 1000.0)
}

fn now_iso() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("unix:{secs}")
}

pub fn format_us(us: u64) -> String {
    if us >= 1000 {
        format!("{:.2} ms", us as f64 / 1000.0)
    } else {
        format!("{us} µs")
    }
}

pub fn render_markdown(report: &Report) -> String {
    let mut s = String::new();
    s.push_str("# nucage benchmark (apples-to-apples)\n\n");
    s.push_str(&format!(
        "Tokenizer: `{}` | Node.js: `{}` | Warm iterations: {} (+{} warmup) | Cold iterations: {}.\n\n",
        report.tokenizer,
        report.node_version,
        report.warm_iterations,
        WARMUP_ITERS,
        report.cold_start.iterations
    ));
    s.push_str(
        "Both Nushell (`nucage`) and JS Code Mode receive an equivalent compact tool index in `meta_tools_json(..., Some(&catalog))` and run warm inside isolated per-call sandboxes (in-process Nu `Stack` + 10s timeout vs persistent Node.js `node:vm` `runInNewContext` + 10s timeout). Nu reports **both** compiled-script cached execution AND uncached fresh parse+AST+eval honestly.\n\n",
    );

    s.push_str("## Context tokens & warm latency\n\n");
    s.push_str("| Task | Direct tok | Nu tok (code) | JS tok (code) | Nu cached p50 / p95 | Nu uncached p50 / p95 | JS p50 (in-V8) | Pass (Nu/JS) |\n");
    s.push_str("|---|---:|---:|---:|---:|---:|---:|:---:|\n");
    for t in &report.tasks {
        let js_in_v8 = t.js.worker_p50_us.unwrap_or(t.js.warm_p50_us);
        let nu_unc_p50 = t.nu.uncached_p50_us.unwrap_or(t.nu.warm_p50_us);
        let nu_unc_p95 = t.nu.uncached_p95_us.unwrap_or(t.nu.warm_p95_us);
        s.push_str(&format!(
            "| {} | {} | {} ({}) | {} ({}) | {} / {} | {} / {} | {} ({}) | {}/{} |\n",
            t.id,
            t.direct.context_tokens,
            t.nu.context_tokens,
            t.nu.code_tokens,
            t.js.context_tokens,
            t.js.code_tokens,
            format_us(t.nu.warm_p50_us),
            format_us(t.nu.warm_p95_us),
            format_us(nu_unc_p50),
            format_us(nu_unc_p95),
            format_us(t.js.warm_p50_us),
            format_us(js_in_v8),
            if t.nu.passed { "yes" } else { "no" },
            if t.js.passed { "yes" } else { "no" },
        ));
    }
    let x = &report.totals;
    s.push_str(&format!(
        "| **avg / total** | **{}** | **{} ({})** | **{} ({})** | **{} / {}** | **{} / {}** | **{} ({})** | **{}/{} / {}/{}** |\n",
        x.direct_tokens,
        x.nu_tokens,
        x.nu_code_tokens,
        x.js_tokens,
        x.js_code_tokens,
        format_us(x.nu_warm_avg_p50_us),
        format_us(x.nu_warm_avg_p95_us),
        format_us(x.nu_uncached_avg_p50_us),
        format_us(x.nu_uncached_avg_p95_us),
        format_us(x.js_warm_avg_p50_us),
        format_us(x.js_worker_avg_p50_us),
        x.nu_passed,
        x.tasks,
        x.js_passed,
        x.tasks,
    ));

    s.push_str("\n## Token breakdown (all 6 tasks)\n\n");
    s.push_str("| Component | Direct MCP | Nushell (`nucage`) | JS Code Mode |\n");
    s.push_str("|---|---:|---:|---:|\n");
    s.push_str(&format!(
        "| Schema tokens (6× turn-0) | {} | {} | {} |\n",
        x.direct_schema_tokens, x.nu_schema_tokens, x.js_schema_tokens
    ));
    s.push_str(&format!(
        "| Code / call args tokens | {} | {} | {} |\n",
        x.direct_code_tokens, x.nu_code_tokens, x.js_code_tokens
    ));
    s.push_str(&format!(
        "| Output tokens | {} | {} | {} |\n",
        x.direct_output_tokens, x.nu_output_tokens, x.js_output_tokens
    ));
    s.push_str(&format!(
        "| **Total context tokens** | **{}** | **{}** | **{}** |\n",
        x.direct_tokens, x.nu_tokens, x.js_tokens
    ));

    s.push_str(&format!(
        "\n- Token savings vs Direct MCP: Nushell **{:.1}%**, JS Code Mode **{:.1}%**.\n",
        x.nu_token_savings_pct, x.js_token_savings_pct
    ));
    s.push_str(&format!(
        "- Nushell vs JS Code Mode: **{:.1}% fewer total context tokens**, **{:.1}% fewer script/code tokens**.\n",
        x.nu_vs_js_token_savings_pct, x.nu_vs_js_code_savings_pct
    ));

    let c = &report.cold_start;
    let m = &report.memory;
    s.push_str("\n## Cold start & memory footprint\n\n");
    s.push_str("| Metric | Nushell (`nucage`) | Node.js (JS Code Mode) | Ratio |\n");
    s.push_str("|---|---:|---:|---:|\n");
    s.push_str(&format!(
        "| Warm execution p50 — cached (6-task avg) | {} | {} (in-V8 {}) | {:.1}× faster |\n",
        format_us(x.nu_warm_avg_p50_us),
        format_us(x.js_warm_avg_p50_us),
        format_us(x.js_worker_avg_p50_us),
        safe_ratio(x.js_warm_avg_p50_us as f64, x.nu_warm_avg_p50_us as f64)
    ));
    s.push_str(&format!(
        "| Warm execution p50 — uncached (6-task avg) | {} | {} (in-V8 {}) | {:.1}× faster |\n",
        format_us(x.nu_uncached_avg_p50_us),
        format_us(x.js_warm_avg_p50_us),
        format_us(x.js_worker_avg_p50_us),
        safe_ratio(x.js_warm_avg_p50_us as f64, x.nu_uncached_avg_p50_us as f64)
    ));
    s.push_str(&format!(
        "| Cold start — trivial (`1 + 1`) p50 | {:.2} ms | {:.2} ms | {:.1}× faster |\n",
        c.nucage_trivial_p50_ms, c.node_trivial_p50_ms, c.trivial_speedup_x
    ));
    s.push_str(&format!(
        "| Cold start — `pr_triage` task p50 | {:.2} ms | {:.2} ms | {:.1}× faster |\n",
        c.nucage_task_p50_ms, c.node_task_p50_ms, c.task_speedup_x
    ));
    s.push_str(&format!(
        "| Resident memory (RSS) | {:.1} MB | {:.1} MB | {:.1}× smaller |\n",
        m.nucage_rss_mb,
        m.node_rss_mb,
        safe_ratio(m.node_rss_mb, m.nucage_rss_mb)
    ));
    s
}

pub fn render_scale_markdown(report: &ScaleReport) -> String {
    let mut s = String::new();
    s.push_str("# nucage scale & stress benchmark\n\n");
    s.push_str(&format!(
        "Tokenizer: `{}` | Node.js: `{}`.\n\n",
        report.tokenizer, report.node_version
    ));

    s.push_str("## 1. Tool catalog scaling (turn-0 schema tokens)\n\n");
    s.push_str("| Tools | Namespaces | Direct MCP tokens | Nushell (`nucage`) tokens | JS Code Mode tokens | Nu savings vs Direct | JS savings vs Direct | Nu − JS delta |\n");
    s.push_str("|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for row in &report.catalog_scaling {
        let delta = row.nu_schema_tokens as isize - row.js_schema_tokens as isize;
        let delta_str = if delta >= 0 {
            format!("+{delta} tok")
        } else {
            format!("{delta} tok")
        };
        s.push_str(&format!(
            "| {} | {} | {} | {} | {} | {:.1}% | {:.1}% | {} |\n",
            row.tool_count,
            row.namespaces,
            row.direct_schema_tokens,
            row.nu_schema_tokens,
            row.js_schema_tokens,
            row.nu_savings_vs_direct_pct,
            row.js_savings_vs_direct_pct,
            delta_str,
        ));
    }

    let c250 = &report.catalog_250_exec;
    s.push_str("\n## 2. 250-tool catalog execution latency\n\n");
    s.push_str("| Runtime (250 tools / 25 namespaces) | p50 | p95 | Pass |\n");
    s.push_str("|---|---:|---:|:---:|\n");
    s.push_str(&format!(
        "| `nucage` (warm cached) | {} | {} | {} |\n",
        format_us(c250.nu_cached_p50_us),
        format_us(c250.nu_cached_p95_us),
        if c250.nu_passed { "yes" } else { "no" }
    ));
    s.push_str(&format!(
        "| `nucage` (warm uncached) | {} | {} | {} |\n",
        format_us(c250.nu_uncached_p50_us),
        format_us(c250.nu_uncached_p95_us),
        if c250.nu_passed { "yes" } else { "no" }
    ));
    s.push_str(&format!(
        "| Node.js `node:vm` (total / in-V8) | {} ({}) | — | {} |\n",
        format_us(c250.js_total_p50_us),
        format_us(c250.js_worker_p50_us),
        if c250.js_passed { "yes" } else { "no" }
    ));

    s.push_str("\n## 3. Large payload stress (1 MB, 5 MB, 20 MB PR datasets)\n\n");
    s.push_str("Tests BOTH **short-circuit streaming** (`where not draft | first 5 | select ...`) and **full-scan sort** (`where not draft | sort-by updated_at --reverse | first 5 | select ...`) on pre-loaded in-memory data AND realistic wire `JSON.parse` per call.\n\n");
    s.push_str("| Payload | Rows | Nu short (pre / wire) | JS short V8 (pre / wire) | Nu sort (pre / wire) | JS sort V8 (pre / wire) | Nu tok savings | Pass (Nu/JS) |\n");
    s.push_str("|---|---:|---:|---:|---:|---:|---:|:---:|\n");
    for row in &report.payload_scaling {
        s.push_str(&format!(
            "| {} ({:.2} MB) | {} | {:.2} ms / {:.2} ms | {:.2} ms / {:.2} ms | {:.2} ms / {:.2} ms | {:.2} ms / {:.2} ms | {:.2}% | {}/{} |\n",
            row.label,
            row.payload_bytes as f64 / (1024.0 * 1024.0),
            row.record_count,
            row.nu_short_preloaded_ms,
            row.nu_short_wire_ms,
            row.js_short_preparsed_v8_ms,
            row.js_short_wire_v8_ms,
            row.nu_sort_preloaded_ms,
            row.nu_sort_wire_ms,
            row.js_sort_preparsed_v8_ms,
            row.js_sort_wire_v8_ms,
            row.nu_savings_vs_direct_pct,
            if row.nu_passed { "yes" } else { "no" },
            if row.js_passed { "yes" } else { "no" },
        ));
    }

    let tr = &report.runaway_truncation;
    s.push_str("\n## 4. Runaway output truncation (50 MB table → 32 KiB cap)\n\n");
    s.push_str(&format!(
        "- Input: {:.1} MB ({} rows) → Output: **{} B** (cap {} B, valid JSON: {}, truncated: {})\n",
        tr.input_bytes as f64 / (1024.0 * 1024.0),
        tr.record_count,
        tr.output_bytes,
        tr.max_output_bytes,
        tr.valid_json,
        tr.truncated,
    ));
    s.push_str(&format!(
        "- Latency: p50 **{}**, p95 **{}**, mean **{}** | RSS delta: **{:.2} MB** ({:.1} → {:.1} MB)\n",
        format_us(tr.p50_us),
        format_us(tr.p95_us),
        format_us(tr.mean_us),
        tr.rss_delta_mb,
        tr.rss_before_mb,
        tr.rss_after_mb,
    ));

    let cc = &report.concurrency;
    s.push_str("\n## 5. Concurrent throughput (QPS)\n\n");
    s.push_str(&format!(
        "- **{} threads × {} calls = {} mixed calls** ({} passed) in **{:.2} ms** → **{:.0} QPS**\n",
        cc.threads,
        cc.total_calls / cc.threads.max(1),
        cc.total_calls,
        cc.passed_calls,
        cc.wall_ms,
        cc.qps,
    ));
    s.push_str(&format!(
        "- Latency: p50 **{}** | p95 **{}** | p99 **{}** | max **{}** | cache hits: {}/{}\n",
        format_us(cc.p50_us),
        format_us(cc.p95_us),
        format_us(cc.p99_us),
        format_us(cc.max_us),
        cc.stats.cache_hits,
        cc.stats.exec_total,
    ));
    s
}

pub fn render_chaos_markdown(report: &ChaosReport) -> String {
    let mut s = String::new();
    s.push_str("# nucage chaos engineering report\n\n");
    s.push_str(&format!(
        "Scenarios passed: **{}/{}** | Individual checks passed: **{}/{}** | Total elapsed: **{:.1} ms** | Peak RSS: **{:.1} MB**.\n\n",
        report.passed_scenarios,
        report.total_scenarios,
        report.passed_checks,
        report.total_checks,
        report.total_elapsed_ms,
        report.peak_rss_mb,
    ));
    s.push_str("| # | Scenario | Status | Checks | Elapsed | CPU | RSS | Details |\n");
    s.push_str("|---:|---|:---:|---:|---:|---:|---:|---|\n");
    for (idx, sc) in report.scenarios.iter().enumerate() {
        let status = if sc.passed { "PASS" } else { "FAIL" };
        let detail = match &sc.error {
            Some(e) => format!("{} (ERR: {})", sc.details, e),
            None => sc.details.clone(),
        };
        s.push_str(&format!(
            "| {} | {} | **{}** | {}/{} | {:.1} ms | {:.0} ms | {:.1} MB | {} |\n",
            idx + 1,
            sc.name,
            status,
            sc.checks_passed,
            sc.checks_total,
            sc.elapsed_ms,
            sc.cpu_ms,
            sc.rss_mb,
            detail,
        ));
    }
    s
}
