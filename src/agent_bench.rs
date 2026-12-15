use crate::data::{load_tasks_for_suite, Suite, Task, MANIFEST_DIR};
use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const DEFAULT_MODEL: &str = "opencode-go/deepseek-v4.1-flash";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Condition {
    /// OpenCode + all 10 raw MCP tools (native tool calls).
    Direct,
    /// OpenCode + the same 10 tools through OpenCode's built-in Code Mode.
    Opencode,
    /// OpenCode + nucage's two meta-tools (search_tools / execute_nu).
    Nucage,
}

impl Condition {
    pub fn name(self) -> &'static str {
        match self {
            Condition::Direct => "direct",
            Condition::Opencode => "opencode-codemode",
            Condition::Nucage => "nucage",
        }
    }

    fn server_mode(self) -> &'static str {
        match self {
            Condition::Direct | Condition::Opencode => "direct",
            Condition::Nucage => "nu",
        }
    }

    fn codemode(self) -> bool {
        self == Condition::Opencode
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentResult {
    pub condition: Condition,
    pub passed: bool,
    pub input_tokens: usize,
    pub cache_read_tokens: usize,
    pub prompt_tokens: usize,
    pub output_tokens: usize,
    pub reasoning_tokens: usize,
    pub final_context_tokens: usize,
    pub turns: usize,
    pub tool_calls: usize,
    pub tool_errors: usize,
    pub cost: f64,
    pub latency_ms: u128,
    pub answer: Value,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentTaskReport {
    pub id: String,
    pub prompt: String,
    pub direct: AgentResult,
    pub opencode: AgentResult,
    pub nucage: AgentResult,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentTotals {
    pub tasks: usize,
    pub direct_prompt_tokens: usize,
    pub opencode_prompt_tokens: usize,
    pub nucage_prompt_tokens: usize,
    pub direct_output_tokens: usize,
    pub opencode_output_tokens: usize,
    pub nucage_output_tokens: usize,
    pub direct_turns: usize,
    pub opencode_turns: usize,
    pub nucage_turns: usize,
    pub direct_tool_calls: usize,
    pub opencode_tool_calls: usize,
    pub nucage_tool_calls: usize,
    pub direct_tool_errors: usize,
    pub opencode_tool_errors: usize,
    pub nucage_tool_errors: usize,
    pub direct_passed: usize,
    pub opencode_passed: usize,
    pub nucage_passed: usize,
    pub direct_cost: f64,
    pub opencode_cost: f64,
    pub nucage_cost: f64,
    pub opencode_savings_pct: f64,
    pub nucage_savings_pct: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentReport {
    pub model: String,
    pub suite: String,
    pub generated_at: String,
    pub totals: AgentTotals,
    pub tasks: Vec<AgentTaskReport>,
}

pub fn run(model: &str, suite: Suite, only: &[String], timeout_secs: u64) -> Result<AgentReport> {
    let tasks: Vec<Task> = load_tasks_for_suite(suite)?
        .into_iter()
        .filter(|t| only.is_empty() || only.iter().any(|id| id == &t.id))
        .collect();
    if tasks.is_empty() {
        anyhow::bail!("no tasks selected");
    }

    let binary = std::env::current_exe().context("resolving nucage binary")?;
    let root = PathBuf::from(format!("/tmp/opencode/nucage-agent-bench/{}", suite.name()));
    fs::create_dir_all(&root)?;

    let mut reports = Vec::new();
    for task in &tasks {
        eprintln!("[agent-bench:{}] {}", suite.name(), task.id);
        let direct = run_one(Condition::Direct, suite, task, &binary, &root, model, timeout_secs)?;
        eprintln!(
            "  direct: passed={} prompt={} turns={} errs={}",
            direct.passed, direct.prompt_tokens, direct.turns, direct.tool_errors
        );
        let opencode = run_one(
            Condition::Opencode,
            suite,
            task,
            &binary,
            &root,
            model,
            timeout_secs,
        )?;
        eprintln!(
            "  opencode-codemode: passed={} prompt={} turns={} errs={}",
            opencode.passed, opencode.prompt_tokens, opencode.turns, opencode.tool_errors
        );
        let nucage = run_one(Condition::Nucage, suite, task, &binary, &root, model, timeout_secs)?;
        eprintln!(
            "  nucage: passed={} prompt={} turns={} errs={}",
            nucage.passed, nucage.prompt_tokens, nucage.turns, nucage.tool_errors
        );
        reports.push(AgentTaskReport {
            id: task.id.clone(),
            prompt: task.prompt.clone(),
            direct,
            opencode,
            nucage,
        });
    }

    let sum = |f: fn(&AgentTaskReport) -> usize| reports.iter().map(f).sum::<usize>();
    let sum_cost = |f: fn(&AgentTaskReport) -> f64| reports.iter().map(f).sum::<f64>();
    let passed = |f: fn(&AgentTaskReport) -> bool| reports.iter().filter(|r| f(r)).count();

    let direct_prompt_tokens = sum(|r| r.direct.prompt_tokens);
    let opencode_prompt_tokens = sum(|r| r.opencode.prompt_tokens);
    let nucage_prompt_tokens = sum(|r| r.nucage.prompt_tokens);

    Ok(AgentReport {
        model: model.to_string(),
        suite: suite.name().to_string(),
        generated_at: format!(
            "unix:{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0)
        ),
        totals: AgentTotals {
            tasks: reports.len(),
            direct_prompt_tokens,
            opencode_prompt_tokens,
            nucage_prompt_tokens,
            direct_output_tokens: sum(|r| r.direct.output_tokens),
            opencode_output_tokens: sum(|r| r.opencode.output_tokens),
            nucage_output_tokens: sum(|r| r.nucage.output_tokens),
            direct_turns: sum(|r| r.direct.turns),
            opencode_turns: sum(|r| r.opencode.turns),
            nucage_turns: sum(|r| r.nucage.turns),
            direct_tool_calls: sum(|r| r.direct.tool_calls),
            opencode_tool_calls: sum(|r| r.opencode.tool_calls),
            nucage_tool_calls: sum(|r| r.nucage.tool_calls),
            direct_tool_errors: sum(|r| r.direct.tool_errors),
            opencode_tool_errors: sum(|r| r.opencode.tool_errors),
            nucage_tool_errors: sum(|r| r.nucage.tool_errors),
            direct_passed: passed(|r| r.direct.passed),
            opencode_passed: passed(|r| r.opencode.passed),
            nucage_passed: passed(|r| r.nucage.passed),
            direct_cost: sum_cost(|r| r.direct.cost),
            opencode_cost: sum_cost(|r| r.opencode.cost),
            nucage_cost: sum_cost(|r| r.nucage.cost),
            opencode_savings_pct: pct(direct_prompt_tokens, opencode_prompt_tokens),
            nucage_savings_pct: pct(direct_prompt_tokens, nucage_prompt_tokens),
        },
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

fn run_one(
    condition: Condition,
    suite: Suite,
    task: &Task,
    binary: &Path,
    root: &Path,
    model: &str,
    timeout_secs: u64,
) -> Result<AgentResult> {
    let dir = root.join(format!("{}-{}", condition.name(), task.id));
    if dir.exists() {
        fs::remove_dir_all(&dir).ok();
    }
    fs::create_dir_all(&dir)?;
    write_config(&dir, condition, suite, binary)?;

    let prompt = format!(
        "{}\n\nReturn only one JSON value with this shape: {}. No prose, no code fences.",
        task.prompt,
        shape_of(&task.expected)
    );
    let out_path = dir.join("stdout.jsonl");
    let err_path = dir.join("stderr.txt");
    let out = fs::File::create(&out_path)?;
    let err = fs::File::create(&err_path)?;

    let started = Instant::now();
    let mut child = Command::new("opencode")
        .args([
            "run",
            "--standalone",
            "--format",
            "json",
            "--agent",
            "bench",
            "--model",
            model,
            &prompt,
        ])
        .current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .context("spawning opencode (is it on PATH?)")?;

    let deadline = Duration::from_secs(timeout_secs);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if started.elapsed() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok(failed(
                condition,
                started.elapsed(),
                format!("opencode timed out after {timeout_secs}s"),
            ));
        }
        std::thread::sleep(Duration::from_millis(250));
    };
    let latency_ms = started.elapsed().as_millis();

    let stdout = fs::read_to_string(&out_path).unwrap_or_default();
    let stderr = fs::read_to_string(&err_path).unwrap_or_default();
    if !status.success() {
        return Ok(failed(
            condition,
            started.elapsed(),
            format!(
                "opencode exited with {status}: {}",
                stderr.chars().take(500).collect::<String>()
            ),
        ));
    }

    let parsed = parse_events(&stdout);
    let answer = parsed
        .answer
        .as_deref()
        .and_then(parse_json_answer)
        .unwrap_or(Value::Null);
    let passed = values_equal(&answer, &task.expected);
    let mut error = parsed.error;
    if error.is_none() && !passed {
        error = Some(format!(
            "answer mismatch (raw text: {})",
            parsed
                .answer
                .as_deref()
                .unwrap_or("<none>")
                .chars()
                .take(300)
                .collect::<String>()
        ));
    }

    Ok(AgentResult {
        condition,
        passed,
        input_tokens: parsed.input_tokens,
        cache_read_tokens: parsed.cache_read_tokens,
        prompt_tokens: parsed.input_tokens + parsed.cache_read_tokens,
        output_tokens: parsed.output_tokens,
        reasoning_tokens: parsed.reasoning_tokens,
        final_context_tokens: parsed.final_context_tokens,
        turns: parsed.turns,
        tool_calls: parsed.tool_calls,
        tool_errors: parsed.tool_errors,
        cost: parsed.cost,
        latency_ms,
        answer,
        error,
    })
}

fn failed(condition: Condition, elapsed: Duration, error: String) -> AgentResult {
    AgentResult {
        condition,
        passed: false,
        input_tokens: 0,
        cache_read_tokens: 0,
        prompt_tokens: 0,
        output_tokens: 0,
        reasoning_tokens: 0,
        final_context_tokens: 0,
        turns: 0,
        tool_calls: 0,
        tool_errors: 0,
        cost: 0.0,
        latency_ms: elapsed.as_millis(),
        answer: Value::Null,
        error: Some(error),
    }
}

fn write_config(dir: &Path, condition: Condition, suite: Suite, binary: &Path) -> Result<()> {
    let mut command = vec![
        binary.display().to_string(),
        "mcp".to_string(),
        "--mode".to_string(),
        condition.server_mode().to_string(),
    ];
    if suite != Suite::Default {
        command.push("--suite".to_string());
        command.push(suite.name().to_string());
    }
    let steps = if suite == Suite::Real { 12 } else { 8 };
    let config = json!({
        "$schema": "https://opencode.ai/config.json",
        "mcp": {
            "servers": {
                "nucage": {
                    "type": "local",
                    "command": command,
                    "codemode": condition.codemode(),
                    "protocol": "legacy",
                    "timeout": { "startup": 20000, "catalog": 20000 }
                }
            }
        },
        "agents": {
            "bench": {
                "mode": "primary",
                "description": "MCP-only benchmark agent",
                "system": "You are a benchmark agent. Use only the nucage MCP tools. Do not ask questions. Do not use built-in tools. Use as few tool calls as possible. Do not explore data the task does not need. Return only compact JSON when you have the answer.",
                "permissions": [
                    { "action": "*", "resource": "*", "effect": "deny" },
                    { "action": "nucage_*", "resource": "*", "effect": "allow" },
                    { "action": "execute", "resource": "*", "effect": "allow" },
                    { "action": "search", "resource": "*", "effect": "allow" }
                ],
                "steps": steps
            }
        }
    });
    let mut file = fs::File::create(dir.join("opencode.json"))?;
    file.write_all(serde_json::to_string_pretty(&config)?.as_bytes())?;
    Ok(())
}

#[derive(Default)]
struct ParsedEvents {
    input_tokens: usize,
    cache_read_tokens: usize,
    output_tokens: usize,
    reasoning_tokens: usize,
    final_context_tokens: usize,
    turns: usize,
    tool_calls: usize,
    tool_errors: usize,
    cost: f64,
    answer: Option<String>,
    error: Option<String>,
}

fn parse_events(stdout: &str) -> ParsedEvents {
    let mut parsed = ParsedEvents::default();
    for line in stdout.lines() {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        match event["type"].as_str().unwrap_or("") {
            "step_finish" => {
                let part = &event["part"];
                parsed.turns += 1;
                let tokens = &part["tokens"];
                let input = tokens["input"].as_u64().unwrap_or(0) as usize;
                let cache = tokens["cache"]["read"].as_u64().unwrap_or(0) as usize;
                parsed.input_tokens += input;
                parsed.cache_read_tokens += cache;
                parsed.final_context_tokens = input + cache;
                parsed.output_tokens += tokens["output"].as_u64().unwrap_or(0) as usize;
                parsed.reasoning_tokens += tokens["reasoning"].as_u64().unwrap_or(0) as usize;
                parsed.cost += part["cost"].as_f64().unwrap_or(0.0);
            }
            "tool_use" => {
                parsed.tool_calls += 1;
                let state = &event["part"]["state"];
                let status_err = state["status"].as_str() == Some("error");
                let output_err = state["output"]
                    .as_str()
                    .map(str::trim_start)
                    .is_some_and(|s| s.starts_with("{\"kind\":") || s.starts_with("Error:"));
                let has_err_field = state.get("error").is_some_and(|v| !v.is_null());
                if status_err || output_err || has_err_field {
                    parsed.tool_errors += 1;
                }
            }
            "text" => {
                if let Some(text) = event["part"]["text"].as_str() {
                    if !text.trim().is_empty() {
                        parsed.answer = Some(text.to_string());
                    }
                }
            }
            "error" => {
                parsed.error = Some(
                    event["error"]
                        .to_string()
                        .chars()
                        .take(500)
                        .collect::<String>(),
                );
            }
            _ => {}
        }
    }
    parsed
}

fn parse_json_answer(text: &str) -> Option<Value> {
    let text = text.trim();
    let text = text.strip_prefix("```json").unwrap_or(text);
    let text = text.strip_prefix("```").unwrap_or(text);
    let text = text.strip_suffix("```").unwrap_or(text).trim();
    if let Ok(v) = serde_json::from_str(text) {
        return Some(v);
    }
    let start = text.find(['{', '['])?;
    let end = text.rfind(['}', ']'])?;
    if end <= start {
        return None;
    }
    serde_json::from_str(&text[start..=end]).ok()
}

/// Build a value with the same shape as the expected answer, but no real data.
fn shape_of(value: &Value) -> Value {
    match value {
        Value::Null => Value::Null,
        Value::Bool(_) => json!(false),
        Value::Number(_) => json!(0),
        Value::String(_) => json!(""),
        Value::Array(items) => match items.first() {
            Some(first) => json!([shape_of(first)]),
            None => json!([]),
        },
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                out.insert(k.clone(), shape_of(v));
            }
            Value::Object(out)
        }
    }
}

/// Strict structural JSON equality that treats numerically equal int/float values
/// (e.g. `45` and `45.0`) as equal across JS, Python, and Nushell outputs.
fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            x == y || x.as_f64().zip(y.as_f64()).is_some_and(|(fx, fy)| fx == fy)
        }
        (Value::Array(xs), Value::Array(ys)) => {
            xs.len() == ys.len() && xs.iter().zip(ys.iter()).all(|(x, y)| values_equal(x, y))
        }
        (Value::Object(xm), Value::Object(ym)) => {
            xm.len() == ym.len()
                && xm
                    .iter()
                    .all(|(k, xv)| ym.get(k).is_some_and(|yv| values_equal(xv, yv)))
        }
        _ => a == b,
    }
}

pub fn render_markdown(report: &AgentReport) -> String {
    let mut s = String::new();
    s.push_str(&format!(
        "# nucage agent benchmark (OpenCode — suite: {})\n\n",
        report.suite
    ));
    s.push_str(&format!(
        "Model: `{}`. Each task runs in a fresh OpenCode session with only the mock MCP tools enabled.\n\n",
        report.model
    ));
    s.push_str("| Task | direct pass | oc-cm pass | nu pass | direct prompt | oc-cm prompt | nu prompt | direct turns (err) | oc-cm turns (err) | nu turns (err) |\n");
    s.push_str("|---|:---:|:---:|:---:|---:|---:|---:|---:|---:|---:|\n");
    for t in &report.tasks {
        s.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {} | {} ({}) | {} ({}) | {} ({}) |\n",
            t.id,
            yn(t.direct.passed),
            yn(t.opencode.passed),
            yn(t.nucage.passed),
            t.direct.prompt_tokens,
            t.opencode.prompt_tokens,
            t.nucage.prompt_tokens,
            t.direct.turns,
            t.direct.tool_errors,
            t.opencode.turns,
            t.opencode.tool_errors,
            t.nucage.turns,
            t.nucage.tool_errors,
        ));
    }
    let x = &report.totals;
    s.push_str(&format!(
        "| **total** | **{}/{}** | **{}/{}** | **{}/{}** | **{}** | **{}** | **{}** | **{} ({})** | **{} ({})** | **{} ({})** |\n",
        x.direct_passed, x.tasks, x.opencode_passed, x.tasks, x.nucage_passed, x.tasks,
        x.direct_prompt_tokens, x.opencode_prompt_tokens, x.nucage_prompt_tokens,
        x.direct_turns, x.direct_tool_errors,
        x.opencode_turns, x.opencode_tool_errors,
        x.nucage_turns, x.nucage_tool_errors,
    ));
    s.push_str(&format!(
        "\nPrompt-token savings vs direct: OpenCode Code Mode **{:.1}%**, nucage **{:.1}%**.\n",
        x.opencode_savings_pct, x.nucage_savings_pct
    ));
    s
}

fn yn(value: bool) -> &'static str {
    if value {
        "yes"
    } else {
        "no"
    }
}

pub fn result_stem(suite: &str) -> &'static str {
    if suite == "real" {
        "agent-real-latest"
    } else {
        "agent-latest"
    }
}

pub fn save(report: &AgentReport) -> Result<PathBuf> {
    let dir = PathBuf::from(format!("{MANIFEST_DIR}/bench/results"));
    fs::create_dir_all(&dir)?;
    let stem = result_stem(&report.suite);
    fs::write(
        dir.join(format!("{stem}.json")),
        serde_json::to_string_pretty(report)?,
    )?;
    fs::write(dir.join(format!("{stem}.md")), render_markdown(report))?;
    Ok(dir)
}
