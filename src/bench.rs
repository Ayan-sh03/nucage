use crate::data::{load_tasks, meta_tools_json, Catalog, Task, ToolRegistry, MANIFEST_DIR};
use crate::sandbox::Sandbox;
use anyhow::{anyhow, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::time::Instant;
use tiktoken_rs::{cl100k_base, CoreBPE};

const WARMUP_ITERS: usize = 3;
const BENCH_ITERS: usize = 20;
const COLD_ITERS: usize = 5;
const SCALE_WARMUP_ITERS: usize = 1;
const SCALE_BENCH_ITERS: usize = 5;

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
    /// Warm median (p50) latency in microseconds over `BENCH_ITERS` runs.
    pub warm_p50_us: u64,
    /// Warm mean latency in microseconds over `BENCH_ITERS` runs.
    pub warm_mean_us: u64,
    /// For JS persistent worker: in-process V8 execution p50 in microseconds (excludes stdio IPC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_p50_us: Option<u64>,
    /// For JS persistent worker: in-process V8 execution mean in microseconds (excludes stdio IPC).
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
    pub js_warm_total_p50_us: u64,
    pub js_worker_total_p50_us: u64,
    pub nu_warm_avg_p50_us: u64,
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
    pub nu_p50_ms: f64,
    pub nu_mean_ms: f64,
    pub nu_throughput_mb_s: f64,
    pub js_p50_ms: f64,
    pub js_worker_p50_ms: f64,
    pub js_mean_ms: f64,
    pub js_throughput_mb_s: f64,
    pub nucage_rss_mb: f64,
    pub node_rss_mb: f64,
    pub nu_passed: bool,
    pub js_passed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScaleReport {
    pub generated_at: String,
    pub tokenizer: &'static str,
    pub node_version: String,
    pub catalog_scaling: Vec<CatalogScaleRow>,
    pub payload_scaling: Vec<PayloadScaleRow>,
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

    fn load_data(&mut self, path: Option<&Path>) -> Result<u64> {
        let req = match path {
            Some(p) => json!({ "op": "load_data", "path": p.to_string_lossy() }),
            None => json!({ "op": "load_data" }),
        };
        let resp = self.request(&req)?;
        Ok(resp["rss_bytes"].as_u64().unwrap_or(self.last_rss_bytes))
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

    fn exec_script(&mut self, script: &str) -> Result<JsExecOutcome> {
        let started = Instant::now();
        let resp = self.request(&json!({ "op": "exec", "script": script }))?;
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
            (h.join(".local/share/fnm/node-versions"), "installation/bin/node"),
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
        js_warm_total_p50_us,
        js_worker_total_p50_us,
        nu_warm_avg_p50_us: nu_warm_total_p50_us / n_tasks,
        js_warm_avg_p50_us: js_warm_total_p50_us / n_tasks,
        js_worker_avg_p50_us: js_worker_total_p50_us / n_tasks,
    };

    Ok(Report {
        generated_at: now_iso(),
        tokenizer: "cl100k_base (tiktoken-rs)",
        node_version,
        warm_iterations: BENCH_ITERS,
        totals,
        cold_start,
        memory,
        tasks: reports,
    })
}

pub fn run_scale() -> Result<ScaleReport> {
    let base_catalog = Catalog::load(Catalog::default_path())?;
    let bpe = cl100k_base().context("loading cl100k tokenizer")?;
    let node_bin = find_node_bin()?;
    let mut js_worker = JsWorker::spawn(&node_bin)?;
    let node_version = js_worker.node_version.clone();

    // Part A: Catalog schema scaling (10, 50, 100, 250 tools)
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

    // Part B: Large upstream payload filtering (1 MB and 5 MB JSON payloads)
    let direct_schema_tokens = bpe
        .encode_with_special_tokens(&base_catalog.direct_schema_json().to_string())
        .len();
    let nu_schema_tokens = bpe
        .encode_with_special_tokens(&meta_tools_json("nu", Some(&base_catalog)).to_string())
        .len();
    let js_schema_tokens = bpe
        .encode_with_special_tokens(&meta_tools_json("js", Some(&base_catalog)).to_string())
        .len();

    let nu_script = "github list-prs --repo acme/api --state open | where not draft | sort-by updated_at --reverse | first 5 | select number title author";
    let js_script = "const prs = await tools.github.list_prs({ repo: \"acme/api\", state: \"open\" });\nreturn prs.filter(p => !p.draft)\n  .sort((a, b) => b.updated_at.localeCompare(a.updated_at))\n  .slice(0, 5)\n  .map(({ number, title, author }) => ({ number, title, author }));";
    let nu_code_tokens = bpe.encode_with_special_tokens(nu_script).len();
    let js_code_tokens = bpe.encode_with_special_tokens(js_script).len();

    let mut payload_scaling = Vec::new();
    for &(label, target_bytes) in &[("1 MB", 1_048_576usize), ("5 MB", 5_242_880usize)] {
        let row = run_payload_scale_case(
            label,
            target_bytes,
            &base_catalog,
            &bpe,
            &mut js_worker,
            nu_script,
            js_script,
            direct_schema_tokens,
            nu_schema_tokens,
            js_schema_tokens,
            nu_code_tokens,
            js_code_tokens,
        )?;
        payload_scaling.push(row);
    }

    Ok(ScaleReport {
        generated_at: now_iso(),
        tokenizer: "cl100k_base (tiktoken-rs)",
        node_version,
        catalog_scaling,
        payload_scaling,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_payload_scale_case(
    label: &str,
    target_bytes: usize,
    catalog: &Catalog,
    bpe: &CoreBPE,
    js_worker: &mut JsWorker,
    nu_script: &str,
    js_script: &str,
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
    let (expected, record_count) = {
        let (dataset, expected, record_count) = generate_large_prs_dataset(target_bytes);
        let dataset_json = serde_json::to_string(&dataset)?;
        fs::write(&tmp_path, &dataset_json)?;
        (expected, record_count)
    };

    // Ensure cleanup even if an error occurs later.
    let result = (|| -> Result<PayloadScaleRow> {
        let registry = Arc::new(ToolRegistry::load(&tmp_path)?);
        let sandbox = Sandbox::new(registry.clone(), catalog.clone())?;

        // Warmup + benchmark Nu (before tokenizing the 5 MB Direct payload so
        // tiktoken's temporary buffers do not inflate RSS).
        for _ in 0..SCALE_WARMUP_ITERS {
            let _ = sandbox.execute(nu_script)?;
        }
        let mut nu_samples_us = Vec::with_capacity(SCALE_BENCH_ITERS);
        let mut nu_out = None;
        for _ in 0..SCALE_BENCH_ITERS {
            let t0 = Instant::now();
            let out = sandbox.execute(nu_script)?;
            nu_samples_us.push(t0.elapsed().as_micros() as u64);
            nu_out = Some(out);
        }
        let nu_out = nu_out.ok_or_else(|| anyhow!("no nu scale output"))?;
        let nu_passed = nu_out.value == expected;
        let nu_output_tokens = bpe.encode_with_special_tokens(&nu_out.json).len();
        let (nucage_rss_mb, _) = read_proc_memory_mb(None);

        // Load exact same JSON file into JS worker, warmup + benchmark JS
        let _ = js_worker.load_data(Some(&tmp_path))?;
        for _ in 0..SCALE_WARMUP_ITERS {
            let _ = js_worker.exec_script(js_script)?;
        }
        let mut js_rt_samples_us = Vec::with_capacity(SCALE_BENCH_ITERS);
        let mut js_exec_samples_us = Vec::with_capacity(SCALE_BENCH_ITERS);
        let mut js_last = None;
        for _ in 0..SCALE_BENCH_ITERS {
            let out = js_worker.exec_script(js_script)?;
            js_rt_samples_us.push(out.roundtrip_us);
            js_exec_samples_us.push(out.exec_us);
            js_last = Some(out);
        }
        let js_last = js_last.ok_or_else(|| anyhow!("no js scale output"))?;
        let js_passed = js_last.result == expected;
        let js_output_tokens = bpe
            .encode_with_special_tokens(&js_last.result.to_string())
            .len();
        let (node_proc_rss, _) = read_proc_memory_mb(Some(js_worker.pid()));
        let node_rss_mb = if node_proc_rss > 0.0 {
            node_proc_rss
        } else {
            js_last.rss_bytes as f64 / (1024.0 * 1024.0)
        };

        // Direct MCP receives the entire raw open PRs payload in context.
        let mut args = serde_json::Map::new();
        args.insert("repo".into(), Value::String("acme/api".into()));
        args.insert("state".into(), Value::String("open".into()));
        let direct_raw = registry
            .call("list_prs", &args)
            .map_err(|e| anyhow!("direct scale call failed: {e}"))?;
        let direct_raw_str = direct_raw.to_string();
        let payload_bytes = direct_raw_str.len();
        let direct_payload_tokens = bpe.encode_with_special_tokens(&direct_raw_str).len();

        let nu_p50_ms = percentile_p50(&nu_samples_us) as f64 / 1000.0;
        let nu_mean_ms = mean_u64(&nu_samples_us) as f64 / 1000.0;
        let js_p50_ms = percentile_p50(&js_rt_samples_us) as f64 / 1000.0;
        let js_worker_p50_ms = percentile_p50(&js_exec_samples_us) as f64 / 1000.0;
        let js_mean_ms = mean_u64(&js_rt_samples_us) as f64 / 1000.0;

        let payload_mb = payload_bytes as f64 / (1024.0 * 1024.0);
        let nu_throughput_mb_s = if nu_p50_ms > 0.0 {
            payload_mb / (nu_p50_ms / 1000.0)
        } else {
            0.0
        };
        let js_throughput_mb_s = if js_worker_p50_ms > 0.0 {
            payload_mb / (js_worker_p50_ms / 1000.0)
        } else {
            0.0
        };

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
            nu_p50_ms,
            nu_mean_ms,
            nu_throughput_mb_s,
            js_p50_ms,
            js_worker_p50_ms,
            js_mean_ms,
            js_throughput_mb_s,
            nucage_rss_mb,
            node_rss_mb,
            nu_passed,
            js_passed,
        })
    })();

    let _ = fs::remove_file(&tmp_path);
    result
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
        let ns = NAMESPACE_NAMES[i % ns_count];
        let variant = i / ns_count;
        let mut t = base.tools[variant % base_len].clone();
        if i >= base_len {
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

fn generate_large_prs_dataset(target_bytes: usize) -> (Value, Value, usize) {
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

    let mut prs: Vec<Value> = Vec::new();
    let mut approx_bytes = 2usize;
    let mut idx = 0usize;

    while approx_bytes < target_bytes {
        let number = 1000 + idx as i64;
        let draft = idx % 5 == 0;
        let author = authors[(idx * 7 + 3) % authors.len()];
        let title = titles[(idx * 13 + 1) % titles.len()];
        // Monotonic deterministic timestamps so top-5 ordering is unambiguous (no ties).
        let day = 1 + (idx / 1440) % 28;
        let month = 1 + (idx / (1440 * 28)) % 11;
        let hour = (idx / 60) % 24;
        let min = idx % 60;
        let sec = idx % 60;
        let updated_at = format!(
            "2026-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z"
        );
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
        approx_bytes += pr.to_string().len() + 1;
        prs.push(pr);
        idx += 1;
    }

    // Compute ground-truth expected top 5 (non-draft, sorted by updated_at desc).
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
    let expected: Value = Value::Array(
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
    (dataset, expected, count)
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

    let nucage_trivial_p50_ms = percentile_p50(&nucage_trivial) as f64 / 1000.0;
    let nucage_trivial_mean_ms = mean_u64(&nucage_trivial) as f64 / 1000.0;
    let node_trivial_p50_ms = percentile_p50(&node_trivial) as f64 / 1000.0;
    let node_trivial_mean_ms = mean_u64(&node_trivial) as f64 / 1000.0;
    let nucage_task_p50_ms = percentile_p50(&nucage_task) as f64 / 1000.0;
    let nucage_task_mean_ms = mean_u64(&nucage_task) as f64 / 1000.0;
    let node_task_p50_ms = percentile_p50(&node_task) as f64 / 1000.0;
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
    // Give the MCP server a moment to finish loading catalog + EngineState.
    std::thread::sleep(std::time::Duration::from_millis(80));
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

fn percentile_p50(samples: &[u64]) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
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

    // Warmup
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
    let warm_p50_us = percentile_p50(&samples_us);
    let warm_mean_us = mean_u64(&samples_us);

    // The direct agent is the reference: it always receives ground truth, so its
    // answer is the expected value. Its cost is the raw tool traffic.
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
        warm_mean_us,
        worker_p50_us: None,
        worker_mean_us: None,
        answer: task.expected.clone(),
        error,
    }
}

fn run_nu(bench: &Bench, task: &Task, schema_tokens: usize) -> ModeResult {
    let code_tokens = bench.tokens(&task.nu_script);

    // Warmup
    for _ in 0..WARMUP_ITERS {
        let _ = bench.sandbox.execute(&task.nu_script);
    }

    let mut samples_us = Vec::with_capacity(BENCH_ITERS);
    let mut final_out = None;
    let mut internal_calls = 0usize;
    let mut err_msg = None;

    for iter in 0..BENCH_ITERS {
        bench.registry.reset_calls();
        let started = Instant::now();
        let res = bench.sandbox.execute(&task.nu_script);
        let elapsed_us = started.elapsed().as_micros() as u64;
        samples_us.push(elapsed_us);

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

    let warm_p50_us = percentile_p50(&samples_us);
    let warm_mean_us = mean_u64(&samples_us);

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
                warm_mean_us,
                worker_p50_us: None,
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
            warm_mean_us,
            worker_p50_us: None,
            worker_mean_us: None,
            answer: Value::Null,
            error: err,
        },
    }
}

fn run_js(bench: &Bench, worker: &mut JsWorker, task: &Task, schema_tokens: usize) -> ModeResult {
    let code_tokens = bench.tokens(&task.js_script);

    // Warmup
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

    let warm_p50_us = percentile_p50(&rt_samples_us);
    let warm_mean_us = mean_u64(&rt_samples_us);
    let worker_p50_us = percentile_p50(&exec_samples_us);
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
                warm_mean_us,
                worker_p50_us: Some(worker_p50_us),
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
            warm_mean_us,
            worker_p50_us: Some(worker_p50_us),
            worker_mean_us: Some(worker_mean_us),
            answer: Value::Null,
            error: err,
        },
    }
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
        "Both Nushell (`nucage`) and JS Code Mode receive an equivalent compact tool index in `meta_tools_json(..., Some(&catalog))` and run warm inside isolated per-call sandboxes (in-process Nu `Stack` + 10s timeout vs persistent Node.js `node:vm` `runInNewContext` + 10s timeout).\n\n",
    );

    s.push_str("## Context tokens & warm latency\n\n");
    s.push_str("| Task | Direct tok | Nu tok (code) | JS tok (code) | Direct turns | Nu/JS turns | Nu warm p50 | JS warm p50 (in-V8) | Nu pass | JS pass |\n");
    s.push_str("|---|---:|---:|---:|---:|---:|---:|---:|:---:|:---:|\n");
    for t in &report.tasks {
        let js_in_v8 = t.js.worker_p50_us.unwrap_or(t.js.warm_p50_us);
        s.push_str(&format!(
            "| {} | {} | {} ({}) | {} ({}) | {} | {}/{} | {} | {} ({}) | {} | {} |\n",
            t.id,
            t.direct.context_tokens,
            t.nu.context_tokens,
            t.nu.code_tokens,
            t.js.context_tokens,
            t.js.code_tokens,
            t.direct.turns,
            t.nu.turns,
            t.js.turns,
            format_us(t.nu.warm_p50_us),
            format_us(t.js.warm_p50_us),
            format_us(js_in_v8),
            if t.nu.passed { "yes" } else { "no" },
            if t.js.passed { "yes" } else { "no" },
        ));
    }
    let x = &report.totals;
    s.push_str(&format!(
        "| **total** | **{}** | **{} ({})** | **{} ({})** | **{}** | **{}** | **{}** | **{} ({})** | **{}/{}** | **{}/{}** |\n",
        x.direct_tokens,
        x.nu_tokens,
        x.nu_code_tokens,
        x.js_tokens,
        x.js_code_tokens,
        x.direct_turns,
        x.nu_turns,
        format_us(x.nu_warm_total_p50_us),
        format_us(x.js_warm_total_p50_us),
        format_us(x.js_worker_total_p50_us),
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
        "| Warm execution p50 (6-task avg) | {} | {} (in-V8 {}) | {:.1}× faster |\n",
        format_us(x.nu_warm_avg_p50_us),
        format_us(x.js_warm_avg_p50_us),
        format_us(x.js_worker_avg_p50_us),
        safe_ratio(x.js_warm_avg_p50_us as f64, x.nu_warm_avg_p50_us as f64)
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
    s.push_str("# nucage scale benchmark\n\n");
    s.push_str(&format!(
        "Tokenizer: `{}` | Node.js: `{}`.\n\n",
        report.tokenizer, report.node_version
    ));

    s.push_str("## 1. Tool catalog scaling (turn-0 schema tokens)\n\n");
    s.push_str(
        "Above 30 tools, both Nushell and JS Code Mode collapse the inline index to compact namespace summaries while Direct MCP ships every tool JSON schema on every turn.\n\n",
    );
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

    s.push_str("\n## 2. Large upstream payload filtering (filter + sort + top-5 projection)\n\n");
    s.push_str(
        "Both runtimes filter the exact same 1 MB / 5 MB PR dataset down to 5 rows (`{number, title, author}`), avoiding blowing up LLM context windows. Note: `nucage` converts every matched `serde_json::Value` into typed `nu_protocol::Value` records per call (harness RSS includes `tiktoken`'s ~32 MB vocabulary), while the Node worker filters pre-parsed JS objects inside `node:vm`.\n\n",
    );
    s.push_str("| Payload | Records | Direct MCP tokens | Nu tokens | JS tokens | Nu savings | Nu p50 | JS p50 (in-V8) | Nu RSS | Node RSS | Pass (Nu/JS) |\n");
    s.push_str("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|\n");
    for row in &report.payload_scaling {
        s.push_str(&format!(
            "| {} ({:.2} MB) | {} | {} | {} | {} | {:.2}% | {:.2} ms ({:.0} MB/s) | {:.2} ms ({:.2} ms) | {:.1} MB | {:.1} MB | {}/{} |\n",
            row.label,
            row.payload_bytes as f64 / (1024.0 * 1024.0),
            row.record_count,
            row.direct_context_tokens,
            row.nu_context_tokens,
            row.js_context_tokens,
            row.nu_savings_vs_direct_pct,
            row.nu_p50_ms,
            row.nu_throughput_mb_s,
            row.js_p50_ms,
            row.js_worker_p50_ms,
            row.nucage_rss_mb,
            row.node_rss_mb,
            if row.nu_passed { "yes" } else { "no" },
            if row.js_passed { "yes" } else { "no" },
        ));
    }
    s
}
