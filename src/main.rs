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
        /// Run only the scale benchmark (100+ tools & 1 MB–5 MB payloads).
        #[arg(long)]
        scale: bool,
        /// Skip the scale benchmark section during a standard `bench` run.
        #[arg(long, conflicts_with = "scale")]
        no_scale: bool,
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
    let default_filter = match cli.cmd {
        Cmd::Bench { .. } => "nucage=warn",
        _ => "nucage=info",
    };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();

    match cli.cmd {
        Cmd::Bench {
            json,
            scale,
            no_scale,
        } => {
            let out_dir = format!("{}/bench/results", env!("CARGO_MANIFEST_DIR"));
            fs::create_dir_all(&out_dir)?;

            if scale {
                let scale_report = nucage::bench::run_scale()?;
                fs::write(
                    format!("{out_dir}/scale.json"),
                    serde_json::to_string_pretty(&scale_report)?,
                )?;
                let md = nucage::bench::render_scale_markdown(&scale_report);
                fs::write(format!("{out_dir}/scale.md"), &md)?;

                if json {
                    println!("{}", serde_json::to_string_pretty(&scale_report)?);
                } else {
                    print_scale_summary(&scale_report);
                    println!("\nwrote bench/results/scale.json and scale.md");
                }
                return Ok(());
            }

            let report = nucage::run_bench()?;
            fs::write(
                format!("{out_dir}/latest.json"),
                serde_json::to_string_pretty(&report)?,
            )?;
            let md = nucage::render_markdown(&report);
            fs::write(format!("{out_dir}/latest.md"), &md)?;

            let scale_report = if no_scale {
                None
            } else {
                let sr = nucage::bench::run_scale()?;
                fs::write(
                    format!("{out_dir}/scale.json"),
                    serde_json::to_string_pretty(&sr)?,
                )?;
                let smd = nucage::bench::render_scale_markdown(&sr);
                fs::write(format!("{out_dir}/scale.md"), &smd)?;
                Some(sr)
            };

            if json {
                if let Some(sr) = scale_report {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "benchmark": report,
                            "scale": sr,
                        }))?
                    );
                } else {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                }
            } else {
                print_bench_summary(&report);
                if let Some(sr) = &scale_report {
                    println!();
                    print_scale_summary(sr);
                    println!(
                        "\nwrote bench/results/latest.json, latest.md, scale.json, and scale.md"
                    );
                } else {
                    println!("\nwrote bench/results/latest.json and latest.md");
                }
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
            let exec_res = sandbox.execute(&script);
            drop(sandbox);
            match exec_res {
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

fn print_bench_summary(report: &nucage::bench::Report) {
    println!(
        "nucage benchmark ({} tasks, {} warm iters, Node {})",
        report.totals.tasks, report.warm_iterations, report.node_version
    );
    println!(
        "{:<15} {:>8} {:>12} {:>12} {:>10} {:>18} {:>6}",
        "task", "direct", "nu (code)", "js (code)", "nu p50", "js p50 (in-V8)", "pass"
    );
    for t in &report.tasks {
        let js_v8 = t.js.worker_p50_us.unwrap_or(t.js.warm_p50_us);
        println!(
            "{:<15} {:>8} {:>12} {:>12} {:>10} {:>18} {:>6}",
            t.id,
            t.direct.context_tokens,
            format!("{} ({})", t.nu.context_tokens, t.nu.code_tokens),
            format!("{} ({})", t.js.context_tokens, t.js.code_tokens),
            nucage::bench::format_us(t.nu.warm_p50_us),
            format!(
                "{} ({})",
                nucage::bench::format_us(t.js.warm_p50_us),
                nucage::bench::format_us(js_v8)
            ),
            format!(
                "{}/{}",
                if t.nu.passed { "Y" } else { "N" },
                if t.js.passed { "Y" } else { "N" }
            ),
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
        "  breakdown:    schema (direct {} / nu {} / js {}) | code (direct {} / nu {} / js {}) | output (direct {} / nu {} / js {})",
        x.direct_schema_tokens,
        x.nu_schema_tokens,
        x.js_schema_tokens,
        x.direct_code_tokens,
        x.nu_code_tokens,
        x.js_code_tokens,
        x.direct_output_tokens,
        x.nu_output_tokens,
        x.js_output_tokens,
    );
    println!(
        "  nu vs js:     {:.1}% fewer total tokens | {:.1}% fewer script tokens",
        x.nu_vs_js_token_savings_pct, x.nu_vs_js_code_savings_pct
    );
    println!(
        "warm p50 avg:   nu {} | js {} (in-V8 {})",
        nucage::bench::format_us(x.nu_warm_avg_p50_us),
        nucage::bench::format_us(x.js_warm_avg_p50_us),
        nucage::bench::format_us(x.js_worker_avg_p50_us),
    );
    let c = &report.cold_start;
    println!(
        "cold start p50: trivial nu {:.2}ms vs node {:.2}ms ({:.1}x) | task nu {:.2}ms vs node {:.2}ms ({:.1}x)",
        c.nucage_trivial_p50_ms,
        c.node_trivial_p50_ms,
        c.trivial_speedup_x,
        c.nucage_task_p50_ms,
        c.node_task_p50_ms,
        c.task_speedup_x,
    );
    let m = &report.memory;
    println!(
        "memory RSS:     nucage {:.1} MB (peak {:.1} MB) | node {:.1} MB (peak {:.1} MB)",
        m.nucage_rss_mb, m.nucage_hwm_mb, m.node_rss_mb, m.node_hwm_mb
    );
    println!(
        "agent turns:    direct {} | nu {} | js {} | pass rate: nu {}/{} | js {}/{}",
        x.direct_turns, x.nu_turns, x.js_turns, x.nu_passed, x.tasks, x.js_passed, x.tasks
    );
}

fn print_scale_summary(report: &nucage::bench::ScaleReport) {
    println!("scale benchmark (Node {})", report.node_version);
    println!("1) Catalog schema scaling (turn-0 tokens):");
    println!(
        "  {:>6} {:>4} {:>10} {:>10} {:>10} {:>10} {:>10}",
        "tools", "ns", "direct", "nu", "js", "nu vs dir", "nu - js"
    );
    for r in &report.catalog_scaling {
        let delta = r.nu_schema_tokens as isize - r.js_schema_tokens as isize;
        let delta_str = if delta >= 0 {
            format!("+{delta} tok")
        } else {
            format!("{delta} tok")
        };
        println!(
            "  {:>6} {:>4} {:>10} {:>10} {:>10} {:>9.1}% {:>10}",
            r.tool_count,
            r.namespaces,
            r.direct_schema_tokens,
            r.nu_schema_tokens,
            r.js_schema_tokens,
            r.nu_savings_vs_direct_pct,
            delta_str,
        );
    }
    println!("2) Large upstream payload filtering (filter + sort + top 5):");
    println!(
        "  {:>8} {:>7} {:>11} {:>8} {:>8} {:>10} {:>18} {:>6}",
        "payload", "rows", "direct tok", "nu tok", "js tok", "nu p50", "js p50 (in-V8)", "pass"
    );
    for r in &report.payload_scaling {
        println!(
            "  {:>8} {:>7} {:>11} {:>8} {:>8} {:>9.2}ms {:>18} {:>6}",
            r.label,
            r.record_count,
            r.direct_context_tokens,
            r.nu_context_tokens,
            r.js_context_tokens,
            r.nu_p50_ms,
            format!("{:.2}ms ({:.2}ms)", r.js_p50_ms, r.js_worker_p50_ms),
            format!(
                "{}/{}",
                if r.nu_passed { "Y" } else { "N" },
                if r.js_passed { "Y" } else { "N" }
            ),
        );
    }
}
