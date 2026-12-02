use crate::data::{load_tasks, meta_tools_json, Catalog, Task, ToolRegistry, MANIFEST_DIR};
use crate::sandbox::Sandbox;
use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;
use tiktoken_rs::{cl100k_base, CoreBPE};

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
    pub payload_tokens: usize,
    pub context_tokens: usize,
    pub context_growth_tokens: usize,
    pub latency_ms: u128,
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
pub struct Totals {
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
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub generated_at: String,
    pub tokenizer: &'static str,
    pub totals: Totals,
    pub tasks: Vec<TaskReport>,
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
    let js_schema = bench.tokens_json(&meta_tools_json("js", None));

    let mut reports = Vec::new();
    for task in &tasks {
        let direct = run_direct(&bench, task, direct_schema);
        let nu = run_nu(&bench, task, nu_schema);
        let js = run_js(&bench, task, js_schema);
        reports.push(TaskReport {
            id: task.id.clone(),
            prompt: task.prompt.clone(),
            direct,
            nu,
            js,
        });
    }

    let sum = |f: fn(&TaskReport) -> usize| reports.iter().map(f).sum::<usize>();
    let direct_tokens = sum(|r| r.direct.context_tokens);
    let nu_tokens = sum(|r| r.nu.context_tokens);
    let js_tokens = sum(|r| r.js.context_tokens);
    let passed = |f: fn(&TaskReport) -> bool| reports.iter().filter(|r| f(r)).count();

    let totals = Totals {
        direct_tokens,
        nu_tokens,
        js_tokens,
        direct_turns: sum(|r| r.direct.turns),
        nu_turns: sum(|r| r.nu.turns),
        js_turns: sum(|r| r.js.turns),
        direct_passed: passed(|r| r.direct.passed),
        nu_passed: passed(|r| r.nu.passed),
        js_passed: passed(|r| r.js.passed),
        tasks: reports.len(),
        nu_token_savings_pct: pct(direct_tokens, nu_tokens),
        js_token_savings_pct: pct(direct_tokens, js_tokens),
    };

    Ok(Report {
        generated_at: now_iso(),
        tokenizer: "cl100k_base (tiktoken-rs)",
        totals,
        tasks: reports,
    })
}

fn pct(baseline: usize, value: usize) -> f64 {
    if baseline == 0 {
        0.0
    } else {
        (baseline as f64 - value as f64) / baseline as f64 * 100.0
    }
}

fn run_direct(bench: &Bench, task: &Task, schema_tokens: usize) -> ModeResult {
    let started = Instant::now();
    bench.registry.reset_calls();
    let mut payload_tokens = 0usize;
    let mut error = None;

    for call in &task.direct_calls {
        let args = call.args.as_object().cloned().unwrap_or_default();
        match bench.registry.call(&call.tool, &args) {
            Ok(result) => {
                let envelope = json!({
                    "tool": call.tool,
                    "arguments": call.args,
                    "result": result,
                });
                payload_tokens += bench.tokens_json(&envelope);
            }
            Err(e) => {
                error = Some(e);
                break;
            }
        }
    }

    // The direct agent is the reference: it always receives ground truth, so its
    // answer is the expected value. Its cost is the raw tool traffic.
    ModeResult {
        mode: Mode::Direct,
        passed: error.is_none(),
        turns: task.direct_calls.len(),
        internal_calls: bench.registry.call_count(),
        schema_tokens,
        payload_tokens,
        context_tokens: schema_tokens + payload_tokens,
        context_growth_tokens: payload_tokens,
        latency_ms: started.elapsed().as_millis(),
        answer: task.expected.clone(),
        error,
    }
}

fn run_nu(bench: &Bench, task: &Task, schema_tokens: usize) -> ModeResult {
    let started = Instant::now();
    bench.registry.reset_calls();
    let result = bench.sandbox.execute(&task.nu_script);
    let internal_calls = bench.registry.call_count();
    let payload_tokens = bench.tokens(&task.nu_script);

    match result {
        Ok(out) => {
            let payload_tokens = payload_tokens + bench.tokens(&out.json);
            ModeResult {
                mode: Mode::Nu,
                passed: out.value == task.expected,
                turns: 1,
                internal_calls,
                schema_tokens,
                payload_tokens,
                context_tokens: schema_tokens + payload_tokens,
                context_growth_tokens: payload_tokens,
                latency_ms: started.elapsed().as_millis(),
                answer: out.value,
                error: None,
            }
        }
        Err(e) => ModeResult {
            mode: Mode::Nu,
            passed: false,
            turns: 1,
            internal_calls,
            schema_tokens,
            payload_tokens,
            context_tokens: schema_tokens + payload_tokens,
            context_growth_tokens: payload_tokens,
            latency_ms: started.elapsed().as_millis(),
            answer: Value::Null,
            error: Some(e.to_string()),
        },
    }
}

fn run_js(bench: &Bench, task: &Task, schema_tokens: usize) -> ModeResult {
    let started = Instant::now();
    let payload_tokens = bench.tokens(&task.js_script);
    let output = Command::new("node")
        .arg(format!("{MANIFEST_DIR}/bench/js/runner.mjs"))
        .arg(&task.id)
        .current_dir(MANIFEST_DIR)
        .output();

    match output {
        Ok(out) if out.status.success() => {
            let text = String::from_utf8_lossy(&out.stdout);
            match serde_json::from_str::<Value>(text.trim()).context("parsing JS runner output") {
                Ok(run) => {
                    let result = run["result"].clone();
                    let internal_calls = run["calls"].as_array().map_or(0, |a| a.len());
                    let payload_tokens = payload_tokens + bench.tokens_json(&result);
                    ModeResult {
                        mode: Mode::Js,
                        passed: result == task.expected,
                        turns: 1,
                        internal_calls,
                        schema_tokens,
                        payload_tokens,
                        context_tokens: schema_tokens + payload_tokens,
                        context_growth_tokens: payload_tokens,
                        latency_ms: started.elapsed().as_millis(),
                        answer: result,
                        error: None,
                    }
                }
                Err(e) => js_error(
                    bench,
                    task,
                    schema_tokens,
                    payload_tokens,
                    started,
                    e.to_string(),
                ),
            }
        }
        Ok(out) => js_error(
            bench,
            task,
            schema_tokens,
            payload_tokens,
            started,
            format!(
                "node exited {}: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr)
            ),
        ),
        Err(e) => js_error(
            bench,
            task,
            schema_tokens,
            payload_tokens,
            started,
            format!("spawning node: {e}"),
        ),
    }
}

fn js_error(
    _bench: &Bench,
    _task: &Task,
    schema_tokens: usize,
    payload_tokens: usize,
    started: Instant,
    error: String,
) -> ModeResult {
    ModeResult {
        mode: Mode::Js,
        passed: false,
        turns: 1,
        internal_calls: 0,
        schema_tokens,
        payload_tokens,
        context_tokens: schema_tokens + payload_tokens,
        context_growth_tokens: payload_tokens,
        latency_ms: started.elapsed().as_millis(),
        answer: Value::Null,
        error: Some(error),
    }
}

fn now_iso() -> String {
    // Avoid a chrono dependency for one timestamp: seconds since epoch is enough.
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("unix:{secs}")
}

pub fn render_markdown(report: &Report) -> String {
    let mut s = String::new();
    s.push_str("# nucage benchmark\n\n");
    s.push_str(&format!(
        "Tokenizer: `{}`. Context tokens = tool schemas + payload (code/call args + results).\n\n",
        report.tokenizer
    ));
    s.push_str("| Task | Direct tokens | Nu tokens | JS tokens | Direct turns | Nu/JS turns | Nu pass | JS pass |\n");
    s.push_str("|---|---:|---:|---:|---:|---:|:---:|:---:|\n");
    for t in &report.tasks {
        s.push_str(&format!(
            "| {} | {} | {} | {} | {} | {}/{} | {} | {} |\n",
            t.id,
            t.direct.context_tokens,
            t.nu.context_tokens,
            t.js.context_tokens,
            t.direct.turns,
            t.nu.turns,
            t.js.turns,
            if t.nu.passed { "yes" } else { "no" },
            if t.js.passed { "yes" } else { "no" },
        ));
    }
    let x = &report.totals;
    s.push_str(&format!(
        "| **total** | **{}** | **{}** | **{}** | **{}** | **{}** | **{}/{}** | **{}/{}** |\n",
        x.direct_tokens,
        x.nu_tokens,
        x.js_tokens,
        x.direct_turns,
        x.nu_turns,
        x.nu_passed,
        x.tasks,
        x.js_passed,
        x.tasks
    ));
    s.push_str(&format!(
        "\nToken savings vs direct MCP: Nushell **{:.1}%**, JS code mode **{:.1}%**.\n",
        x.nu_token_savings_pct, x.js_token_savings_pct
    ));
    s
}
