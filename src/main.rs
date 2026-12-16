use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use nucage::{search_catalog, Sandbox, Suite, ToolRegistry};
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
        /// Run only the scale & stress benchmark (250 tools, 1–20 MB payloads, 50 MB truncation, QPS).
        #[arg(long)]
        scale: bool,
        /// Skip the scale benchmark section during a standard `bench` run.
        #[arg(long, conflicts_with = "scale")]
        no_scale: bool,
    },
    /// Run the automated chaos engineering battery against sandbox, MCP stdio, and evil upstreams.
    Chaos {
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
        /// Benchmark suite dataset: `default` or `real`.
        #[arg(long, default_value = "default")]
        suite: String,
        /// JSON config with real upstream MCP/OpenAPI servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
        /// OpenAPI 3.0/3.1 spec path or URL (repeatable; supports `name=spec`).
        #[arg(long = "openapi", value_name = "SPEC")]
        openapi: Vec<String>,
        /// Allow mutating OpenAPI methods (POST/PUT/PATCH/DELETE); default is read-only (GET/HEAD).
        #[arg(long)]
        allow_writes: bool,
    },
    /// Show the upstream tool catalog, optionally filtered by query.
    Tools {
        #[arg(default_value = "")]
        query: String,
        /// Benchmark suite dataset: `default` or `real`.
        #[arg(long, default_value = "default")]
        suite: String,
        /// JSON config with real upstream MCP/OpenAPI servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
        /// OpenAPI 3.0/3.1 spec path or URL (repeatable; supports `name=spec`).
        #[arg(long = "openapi", value_name = "SPEC")]
        openapi: Vec<String>,
        /// Allow mutating OpenAPI methods (POST/PUT/PATCH/DELETE); default is read-only (GET/HEAD).
        #[arg(long)]
        allow_writes: bool,
    },
    /// Serve the tools over MCP stdio.
    Mcp {
        /// `direct` exposes all tools; `nu` exposes search_tools + execute_nu.
        #[arg(long, default_value = "direct")]
        mode: String,
        /// Benchmark suite dataset: `default` or `real`.
        #[arg(long, default_value = "default")]
        suite: String,
        /// JSON config with real upstream MCP/OpenAPI servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
        /// OpenAPI 3.0/3.1 spec path or URL (repeatable; supports `name=spec`).
        #[arg(long = "openapi", value_name = "SPEC")]
        openapi: Vec<String>,
        /// Allow mutating OpenAPI methods (POST/PUT/PATCH/DELETE); default is read-only (GET/HEAD).
        #[arg(long)]
        allow_writes: bool,
    },
    /// Run the benchmark with OpenCode as the agent (real LLM + real MCP).
    AgentBench {
        /// OpenCode model id, provider/model.
        #[arg(long, default_value = nucage::agent_bench::DEFAULT_MODEL)]
        model: String,
        /// Benchmark suite dataset: `default` or `real`.
        #[arg(long, default_value = "default")]
        suite: String,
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
        Cmd::Chaos { .. } => "nucage=error",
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
        Cmd::Chaos { json } => {
            let out_dir = format!("{}/bench/results", env!("CARGO_MANIFEST_DIR"));
            fs::create_dir_all(&out_dir)?;

            let report = nucage::bench::run_chaos()?;
            fs::write(
                format!("{out_dir}/chaos.json"),
                serde_json::to_string_pretty(&report)?,
            )?;
            let md = nucage::bench::render_chaos_markdown(&report);
            fs::write(format!("{out_dir}/chaos.md"), &md)?;

            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print_chaos_summary(&report);
                println!("\nwrote bench/results/chaos.json and chaos.md");
            }

            if report.failed_scenarios > 0 {
                std::process::exit(1);
            }
        }
        Cmd::Exec {
            script,
            file,
            suite,
            upstreams,
            openapi,
            allow_writes,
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

            let suite = Suite::parse(&suite)?;
            let (registry, catalog) = ToolRegistry::load_with_sources(
                upstreams.as_deref(),
                &openapi,
                !allow_writes,
                suite,
            )?;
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
        Cmd::Tools {
            query,
            suite,
            upstreams,
            openapi,
            allow_writes,
        } => {
            let suite = Suite::parse(&suite)?;
            let (_registry, catalog) = ToolRegistry::load_with_sources(
                upstreams.as_deref(),
                &openapi,
                !allow_writes,
                suite,
            )?;
            println!(
                "{}",
                serde_json::to_string_pretty(&search_catalog(&catalog, &query, false))?
            );
        }
        Cmd::Mcp {
            mode,
            suite,
            upstreams,
            openapi,
            allow_writes,
        } => {
            let suite = Suite::parse(&suite)?;
            nucage::mcp::serve_with_sources(
                nucage::mcp::McpMode::parse(&mode)?,
                suite,
                upstreams.as_deref(),
                &openapi,
                !allow_writes,
            )?;
        }
        Cmd::AgentBench {
            model,
            suite,
            tasks,
            timeout_secs,
        } => {
            let suite = Suite::parse(&suite)?;
            let report = nucage::agent_bench::run(&model, suite, &tasks, timeout_secs)?;
            let dir = nucage::agent_bench::save(&report)?;
            let stem = nucage::agent_bench::result_stem(&report.suite);
            println!(
                "OpenCode agent benchmark — model {} — suite {} — {} tasks",
                report.model, report.suite, report.totals.tasks
            );
            println!(
                "{:<20} {:>7} {:>12} {:>9} {:>8} {:>7} {:>6}",
                "condition", "pass", "prompt tok", "out tok", "turns", "tools", "errs"
            );
            let x = &report.totals;
            for (name, passed, prompt, output, turns, tools, errs) in [
                (
                    "direct",
                    x.direct_passed,
                    x.direct_prompt_tokens,
                    x.direct_output_tokens,
                    x.direct_turns,
                    x.direct_tool_calls,
                    x.direct_tool_errors,
                ),
                (
                    "opencode-codemode",
                    x.opencode_passed,
                    x.opencode_prompt_tokens,
                    x.opencode_output_tokens,
                    x.opencode_turns,
                    x.opencode_tool_calls,
                    x.opencode_tool_errors,
                ),
                (
                    "nucage",
                    x.nucage_passed,
                    x.nucage_prompt_tokens,
                    x.nucage_output_tokens,
                    x.nucage_turns,
                    x.nucage_tool_calls,
                    x.nucage_tool_errors,
                ),
            ] {
                println!(
                    "{:<20} {:>4}/{:<2} {:>12} {:>9} {:>8} {:>7} {:>6}",
                    name, passed, x.tasks, prompt, output, turns, tools, errs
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
            println!("\nwrote {}/{stem}.json and {stem}.md", dir.display());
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
        "{:<15} {:>7} {:>11} {:>11} {:>18} {:>19} {:>17} {:>5}",
        "task",
        "direct",
        "nu (code)",
        "js (code)",
        "nu cached p50/p95",
        "nu uncached p50/95",
        "js p50 (in-V8)",
        "pass"
    );
    for t in &report.tasks {
        let js_v8 = t.js.worker_p50_us.unwrap_or(t.js.warm_p50_us);
        let unc_p50 = t.nu.uncached_p50_us.unwrap_or(t.nu.warm_p50_us);
        let unc_p95 = t.nu.uncached_p95_us.unwrap_or(t.nu.warm_p95_us);
        println!(
            "{:<15} {:>7} {:>11} {:>11} {:>18} {:>19} {:>17} {:>5}",
            t.id,
            t.direct.context_tokens,
            format!("{} ({})", t.nu.context_tokens, t.nu.code_tokens),
            format!("{} ({})", t.js.context_tokens, t.js.code_tokens),
            format!(
                "{}/{}",
                nucage::bench::format_us(t.nu.warm_p50_us),
                nucage::bench::format_us(t.nu.warm_p95_us)
            ),
            format!(
                "{}/{}",
                nucage::bench::format_us(unc_p50),
                nucage::bench::format_us(unc_p95)
            ),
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
        "warm p50 avg:   nu cached {} (p95 {}) | nu uncached {} (p95 {}) | js {} (in-V8 {})",
        nucage::bench::format_us(x.nu_warm_avg_p50_us),
        nucage::bench::format_us(x.nu_warm_avg_p95_us),
        nucage::bench::format_us(x.nu_uncached_avg_p50_us),
        nucage::bench::format_us(x.nu_uncached_avg_p95_us),
        nucage::bench::format_us(x.js_warm_avg_p50_us),
        nucage::bench::format_us(x.js_worker_avg_p50_us),
    );
    let st = &report.sandbox_stats;
    println!(
        "sandbox stats:  exec={} | cache_hits={} | errors={} | timeouts={} | truncated={}",
        st.exec_total, st.cache_hits, st.errors, st.timeouts, st.truncated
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
    println!("scale & stress benchmark (Node {})", report.node_version);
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

    let c250 = &report.catalog_250_exec;
    println!(
        "2) 250-tool catalog execution latency ({} tools, {} ns, {} iters):",
        c250.tool_count, c250.namespaces, c250.iterations
    );
    println!(
        "  nu cached: {} (p95 {}) | nu uncached: {} (p95 {}) | js: {} (in-V8 {}) | pass: {}/{}",
        nucage::bench::format_us(c250.nu_cached_p50_us),
        nucage::bench::format_us(c250.nu_cached_p95_us),
        nucage::bench::format_us(c250.nu_uncached_p50_us),
        nucage::bench::format_us(c250.nu_uncached_p95_us),
        nucage::bench::format_us(c250.js_total_p50_us),
        nucage::bench::format_us(c250.js_worker_p50_us),
        if c250.nu_passed { "Y" } else { "N" },
        if c250.js_passed { "Y" } else { "N" },
    );

    println!("3) Large payload stress (short-circuit streaming & full-scan sort; preloaded vs wire JSON.parse):");
    println!(
        "  {:>6} {:>7} {:>20} {:>20} {:>20} {:>20} {:>5}",
        "size",
        "rows",
        "nu short (pre/wire)",
        "js short V8 (p/w)",
        "nu sort (pre/wire)",
        "js sort V8 (p/w)",
        "pass"
    );
    for r in &report.payload_scaling {
        println!(
            "  {:>6} {:>7} {:>20} {:>20} {:>20} {:>20} {:>5}",
            r.label,
            r.record_count,
            format!("{:.2}ms / {:.2}ms", r.nu_short_preloaded_ms, r.nu_short_wire_ms),
            format!(
                "{:.2}ms / {:.2}ms",
                r.js_short_preparsed_v8_ms, r.js_short_wire_v8_ms
            ),
            format!("{:.2}ms / {:.2}ms", r.nu_sort_preloaded_ms, r.nu_sort_wire_ms),
            format!(
                "{:.2}ms / {:.2}ms",
                r.js_sort_preparsed_v8_ms, r.js_sort_wire_v8_ms
            ),
            format!(
                "{}/{}",
                if r.nu_passed { "Y" } else { "N" },
                if r.js_passed { "Y" } else { "N" }
            ),
        );
    }

    let tr = &report.runaway_truncation;
    println!("4) Runaway output truncation (50 MB table -> 32 KiB cap):");
    println!(
        "  {:.1} MB ({} rows) -> {} B (valid_json={}, truncated={}) | p50 {} | p95 {} | RSS delta {:.2} MB",
        tr.input_bytes as f64 / (1024.0 * 1024.0),
        tr.record_count,
        tr.output_bytes,
        tr.valid_json,
        tr.truncated,
        nucage::bench::format_us(tr.p50_us),
        nucage::bench::format_us(tr.p95_us),
        tr.rss_delta_mb,
    );

    let cc = &report.concurrency;
    println!("5) Concurrent throughput (QPS):");
    println!(
        "  {} threads x {} calls = {}/{} passed in {:.2} ms -> {:.0} QPS | p50 {} | p95 {} | p99 {} | max {}",
        cc.threads,
        cc.total_calls / cc.threads.max(1),
        cc.passed_calls,
        cc.total_calls,
        cc.wall_ms,
        cc.qps,
        nucage::bench::format_us(cc.p50_us),
        nucage::bench::format_us(cc.p95_us),
        nucage::bench::format_us(cc.p99_us),
        nucage::bench::format_us(cc.max_us),
    );
}

fn print_chaos_summary(report: &nucage::bench::ChaosReport) {
    println!(
        "nucage chaos engineering battery ({}/{} scenarios passed, {}/{} checks, {:.1} ms, peak RSS {:.1} MB)",
        report.passed_scenarios,
        report.total_scenarios,
        report.passed_checks,
        report.total_checks,
        report.total_elapsed_ms,
        report.peak_rss_mb,
    );
    println!(
        "{:<3} {:<20} {:<6} {:>7} {:>9} {:>7} {:>8}  {}",
        "#", "scenario", "status", "checks", "elapsed", "cpu", "rss", "details"
    );
    for (idx, sc) in report.scenarios.iter().enumerate() {
        let status = if sc.passed { "PASS" } else { "FAIL" };
        println!(
            "{:<3} {:<20} {:<6} {:>7} {:>8.1}ms {:>6.0}ms {:>6.1}MB  {}",
            idx + 1,
            sc.id,
            status,
            format!("{}/{}", sc.checks_passed, sc.checks_total),
            sc.elapsed_ms,
            sc.cpu_ms,
            sc.rss_mb,
            sc.details,
        );
        if let Some(err) = &sc.error {
            println!("    ERROR: {err}");
        }
    }
}
