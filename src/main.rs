use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use nucage::{search_catalog, Sandbox, ToolRegistry};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "nucage",
    about = "Sandboxed Nushell Code Mode runtime + benchmark"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the direct-MCP vs Nushell vs JS code-mode benchmark.
    Bench {
        /// Print the full JSON report instead of the summary table.
        #[arg(long)]
        json: bool,
    },
    /// Execute a Nushell script inside the sandbox and print compact JSON.
    Exec {
        /// Script text. If omitted, --file or stdin is used.
        #[arg(long, conflicts_with = "file")]
        script: Option<String>,
        /// Read the script from a file.
        #[arg(long, conflicts_with = "script")]
        file: Option<PathBuf>,
        /// JSON config with real upstream MCP servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
    },
    /// Show the upstream tool catalog, optionally filtered by query.
    Tools {
        #[arg(default_value = "")]
        query: String,
        /// JSON config with real upstream MCP servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
    },
    /// Serve the tools over MCP stdio.
    Mcp {
        /// `direct` exposes all tools; `nu` exposes search_tools + execute_nu.
        #[arg(long, default_value = "direct")]
        mode: String,
        /// JSON config with real upstream MCP servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
    },
    /// Run the benchmark with OpenCode as the agent (real LLM + real MCP).
    AgentBench {
        /// OpenCode model id, provider/model.
        #[arg(long, default_value = nucage::agent_bench::DEFAULT_MODEL)]
        model: String,
        /// Run only these task ids (repeatable).
        #[arg(long = "task")]
        tasks: Vec<String>,
        /// Per-run timeout in seconds.
        #[arg(long, default_value_t = 240)]
        timeout_secs: u64,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Bench { json } => {
            let report = nucage::run_bench()?;
            let out_dir = format!("{}/bench/results", env!("CARGO_MANIFEST_DIR"));
            fs::create_dir_all(&out_dir)?;
            fs::write(
                format!("{out_dir}/latest.json"),
                serde_json::to_string_pretty(&report)?,
            )?;
            let md = nucage::render_markdown(&report);
            fs::write(format!("{out_dir}/latest.md"), &md)?;

            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("nucage benchmark ({} tasks)", report.totals.tasks);
                println!(
                    "{:<16} {:>10} {:>10} {:>10} {:>8} {:>7}",
                    "task", "direct", "nu", "js", "nu pass", "js pass"
                );
                for t in &report.tasks {
                    println!(
                        "{:<16} {:>10} {:>10} {:>10} {:>8} {:>7}",
                        t.id,
                        t.direct.context_tokens,
                        t.nu.context_tokens,
                        t.js.context_tokens,
                        if t.nu.passed { "yes" } else { "NO" },
                        if t.js.passed { "yes" } else { "NO" },
                    );
                    if let Some(e) = &t.nu.error {
                        println!("  nu error: {e}");
                    }
                    if let Some(e) = &t.js.error {
                        println!("  js error: {e}");
                    }
                }
                let x = &report.totals;
                println!(
                    "\ncontext tokens: direct {} | nu {} ({:.1}% less) | js {} ({:.1}% less)",
                    x.direct_tokens,
                    x.nu_tokens,
                    x.nu_token_savings_pct,
                    x.js_tokens,
                    x.js_token_savings_pct
                );
                println!(
                    "agent turns:    direct {} | nu {} | js {}",
                    x.direct_turns, x.nu_turns, x.js_turns
                );
                println!(
                    "pass rate:      nu {}/{} | js {}/{}",
                    x.nu_passed, x.tasks, x.js_passed, x.tasks
                );
                println!("\nwrote bench/results/latest.json and latest.md");
            }
        }
        Cmd::Exec {
            script,
            file,
            upstreams,
        } => {
            let script = match (script, file) {
                (Some(s), _) => s,
                (None, Some(path)) => fs::read_to_string(&path)
                    .with_context(|| format!("reading {}", path.display()))?,
                (None, None) => {
                    use std::io::Read;
                    let mut s = String::new();
                    std::io::stdin().read_to_string(&mut s)?;
                    s
                }
            };

            let (registry, catalog) = ToolRegistry::load_with_upstreams(upstreams.as_deref())?;
            let sandbox = Sandbox::new(Arc::new(registry), catalog)?;
            match sandbox.execute(&script) {
                Ok(out) => println!("{}", out.json),
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(1);
                }
            }
        }
        Cmd::Tools { query, upstreams } => {
            let (_registry, catalog) = ToolRegistry::load_with_upstreams(upstreams.as_deref())?;
            println!(
                "{}",
                serde_json::to_string_pretty(&search_catalog(&catalog, &query, false))?
            );
        }
        Cmd::Mcp { mode, upstreams } => {
            nucage::mcp::serve(nucage::mcp::McpMode::parse(&mode)?, upstreams.as_deref())?;
        }
        Cmd::AgentBench {
            model,
            tasks,
            timeout_secs,
        } => {
            let report = nucage::agent_bench::run(&model, &tasks, timeout_secs)?;
            let dir = nucage::agent_bench::save(&report)?;
            println!(
                "OpenCode agent benchmark — model {} — {} tasks",
                report.model, report.totals.tasks
            );
            println!(
                "{:<20} {:>7} {:>12} {:>9} {:>8} {:>7}",
                "condition", "pass", "prompt tok", "out tok", "turns", "tools"
            );
            let x = &report.totals;
            for (name, passed, prompt, output, turns, tools) in [
                (
                    "direct",
                    x.direct_passed,
                    x.direct_prompt_tokens,
                    x.direct_output_tokens,
                    x.direct_turns,
                    x.direct_tool_calls,
                ),
                (
                    "opencode-codemode",
                    x.opencode_passed,
                    x.opencode_prompt_tokens,
                    x.opencode_output_tokens,
                    x.opencode_turns,
                    x.opencode_tool_calls,
                ),
                (
                    "nucage",
                    x.nucage_passed,
                    x.nucage_prompt_tokens,
                    x.nucage_output_tokens,
                    x.nucage_turns,
                    x.nucage_tool_calls,
                ),
            ] {
                println!(
                    "{:<20} {:>4}/{:<2} {:>12} {:>9} {:>8} {:>7}",
                    name, passed, x.tasks, prompt, output, turns, tools
                );
            }
            println!(
                "\nprompt-token savings vs direct: opencode {:.1}% | nucage {:.1}%",
                x.opencode_savings_pct, x.nucage_savings_pct
            );
            for t in &report.tasks {
                for r in [&t.direct, &t.opencode, &t.nucage] {
                    if let Some(e) = &r.error {
                        println!("{} {}: {}", t.id, r.condition.name(), e);
                    }
                }
            }
            println!(
                "\nwrote {}/agent-latest.json and agent-latest.md",
                dir.display()
            );
        }
    }
    Ok(())
}
