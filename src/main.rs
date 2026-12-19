use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use nucage::data::{ToolDef, ToolParam};
use nucage::{
    list_presets, search_catalog, Catalog, ExecOptions, HostHttpClient, OsSandboxConfig,
    OsSandboxMode, Sandbox, SpecValidationReport, Suite, ToolRegistry, MAX_UPSTREAM_BYTES,
};
use serde_json::{Map as JsonMap, Value as JsonValue};
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "nucage",
    about = "Sandboxed Nushell Code Mode runtime + benchmark",
    after_help = "Quick examples:\n  # Built-in zero-config presets (github, hn, openalex, wikipedia, crates, pypi, npm):\n  nucage tools --list-presets\n  nucage exec --preset hn --cache-ttl 300 --audit --script 'hn search --query rust --hits-per-page 3 | get hits | select title points'\n\n  # Zero-config read-only REST + auto-pagination + stateful $cache:\n  nucage exec --allow-host api.openalex.org --cache-ttl 300 --session /tmp/s.json \\\n    --script 'http get \"https://api.openalex.org/works?per-page=3\" | get results | cache set papers'\n  nucage exec --session /tmp/s.json --os-sandbox strict --script '$cache.papers | select title cited_by_count'\n\n  # Preload local files safely as read-only $inputs.<name> (open stays blocked):\n  nucage exec --input data=@report.json --script '$inputs.data | first'\n\n  # OpenAPI (JSON/YAML) or lightweight \"type\": \"rest\" config:\n  nucage tools --openapi petstore.yaml --validate\n  nucage mcp --mode nu --preset github,hn --cache-ttl 300\n\nTips: `first` returns 1 record, `first N` returns a list of N; `par-each` defaults to 16 I/O threads."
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
    #[command(
        after_help = "Examples:\n  nucage exec --allow-host api.github.com --audit --script 'http get \"https://api.github.com/repos/nushell/nushell\" | select full_name stargazers_count'\n  nucage exec --input rows=@data.csv --script '$inputs.rows | length'\n  nucage exec --openapi gh=spec.yaml --timeout-secs 20 --file query.nu\n\nNotes:\n  - Use --allow-host <HOST> for zero-config read-only `http get` (HTTP/2 + gzip, SSRF-protected).\n  - Use --input name=@file (JSON/YAML/CSV/text) for read-only `$inputs.<name>` without enabling `open`.\n  - `first` returns one record; `first N` returns a list of N records. `par-each` defaults to 16 I/O threads."
    )]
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
        /// JSON config with real upstream MCP/OpenAPI/REST servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
        /// OpenAPI 3.0/3.1 spec path or URL (repeatable; supports `name=spec`).
        #[arg(long = "openapi", value_name = "SPEC")]
        openapi: Vec<String>,
        /// Built-in zero-config REST API presets (repeatable or comma-separated: github,hn,openalex,wikipedia,crates,pypi,npm).
        #[arg(long = "preset", value_name = "NAME")]
        presets: Vec<String>,
        /// Allow mutating OpenAPI/REST methods (POST/PUT/PATCH/DELETE); default is read-only (GET/HEAD).
        #[arg(long)]
        allow_writes: bool,
        /// Execution timeout in seconds (falls back to NUCAGE_TIMEOUT_SECS, then default 10s).
        #[arg(long)]
        timeout_secs: Option<u64>,
        /// HTTP GET response cache TTL in seconds (in-memory + public disk cache).
        #[arg(long)]
        cache_ttl: Option<u64>,
        /// Preload host data into read-only `$inputs.<name>` (`name=@path` or `name=value`, repeatable).
        #[arg(long = "input", value_name = "SPEC")]
        inputs: Vec<String>,
        /// Persist/load in-sandbox `$cache` across CLI invocations (host-side, 0600 perms).
        #[arg(long)]
        session: Option<PathBuf>,
        /// Linux kernel OS sandbox mode (`auto`, `strict`, or `off`; Landlock + seccomp-bpf).
        #[arg(long, default_value = "auto")]
        os_sandbox: String,
        /// Allow read-only `http get` to this hostname (repeatable; disabled by default).
        #[arg(long = "allow-host", value_name = "HOST")]
        allow_hosts: Vec<String>,
        /// Allow private/loopback network targets for `--allow-host` `http get`.
        #[arg(long)]
        allow_private_net: bool,
        /// Print compact JSON execution audit summary to stderr while keeping stdout pure JSON.
        #[arg(long)]
        audit: bool,
    },
    /// Show the upstream tool catalog, optionally filtered by query.
    #[command(
        after_help = "Examples:\n  nucage tools --list-presets\n  nucage tools --preset github,hn\n  nucage tools --upstreams upstreams.json --validate\n  nucage tools --openapi petstore.yaml --example\n  nucage tools pr --upstreams upstreams.json\n\nUpstreams JSON supports \"type\": \"stdio\", \"http\" (MCP), \"openapi\" (JSON/YAML), and lightweight \"rest\" shorthand."
    )]
    Tools {
        #[arg(default_value = "")]
        query: String,
        /// Benchmark suite dataset: `default` or `real`.
        #[arg(long, default_value = "default")]
        suite: String,
        /// JSON config with real upstream MCP/OpenAPI/REST servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
        /// OpenAPI 3.0/3.1 spec path or URL (repeatable; supports `name=spec`).
        #[arg(long = "openapi", value_name = "SPEC")]
        openapi: Vec<String>,
        /// Built-in zero-config REST API presets (repeatable or comma-separated).
        #[arg(long = "preset", value_name = "NAME")]
        presets: Vec<String>,
        /// List all built-in zero-config REST API presets and exit.
        #[arg(long, conflicts_with_all = ["validate", "example"])]
        list_presets: bool,
        /// Allow mutating OpenAPI/REST methods (POST/PUT/PATCH/DELETE); default is read-only (GET/HEAD).
        #[arg(long)]
        allow_writes: bool,
        /// Validate `--upstreams` / `--openapi` specs and print a structured JSON report.
        #[arg(long, conflicts_with = "example")]
        validate: bool,
        /// Print a ready-to-run Nushell pipeline example using the loaded catalog.
        #[arg(long, conflicts_with = "validate")]
        example: bool,
    },
    /// Serve the tools over MCP stdio.
    #[command(
        after_help = "Examples:\n  nucage mcp --mode nu --upstreams examples/upstreams.json\n  nucage mcp --mode nu --preset github,hn --cache-ttl 300\n  nucage mcp --mode nu --openapi petstore.yaml --timeout-secs 20\n  nucage mcp --mode nu --allow-host api.github.com"
    )]
    Mcp {
        /// `direct` exposes all tools; `nu` exposes search_tools + execute_nu.
        #[arg(long, default_value = "direct")]
        mode: String,
        /// Benchmark suite dataset: `default` or `real`.
        #[arg(long, default_value = "default")]
        suite: String,
        /// JSON config with real upstream MCP/OpenAPI/REST servers.
        #[arg(long)]
        upstreams: Option<PathBuf>,
        /// OpenAPI 3.0/3.1 spec path or URL (repeatable; supports `name=spec`).
        #[arg(long = "openapi", value_name = "SPEC")]
        openapi: Vec<String>,
        /// Built-in zero-config REST API presets (repeatable or comma-separated).
        #[arg(long = "preset", value_name = "NAME")]
        presets: Vec<String>,
        /// Allow mutating OpenAPI/REST methods (POST/PUT/PATCH/DELETE); default is read-only (GET/HEAD).
        #[arg(long)]
        allow_writes: bool,
        /// Execution timeout in seconds (falls back to NUCAGE_TIMEOUT_SECS, then default 10s).
        #[arg(long)]
        timeout_secs: Option<u64>,
        /// HTTP GET response cache TTL in seconds (in-memory + public disk cache).
        #[arg(long)]
        cache_ttl: Option<u64>,
        /// Allow read-only `http get` to this hostname (repeatable; disabled by default).
        #[arg(long = "allow-host", value_name = "HOST")]
        allow_hosts: Vec<String>,
        /// Allow private/loopback network targets for `--allow-host` `http get`.
        #[arg(long)]
        allow_private_net: bool,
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
        Cmd::Exec { audit: true, .. } => "nucage=warn",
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
            presets,
            allow_writes,
            timeout_secs,
            cache_ttl,
            inputs,
            session,
            os_sandbox,
            allow_hosts,
            allow_private_net,
            audit,
        } => {
            let script = match (script, file) {
                (Some(s), _) => s,
                (None, Some(path)) => fs::read_to_string(&path)
                    .with_context(|| format!("reading {}", path.display()))?,
                (None, None) => {
                    let mut s = String::new();
                    std::io::stdin().read_to_string(&mut s)?;
                    s
                }
            };

            let timeout = resolve_timeout(timeout_secs)?;
            let os_mode = OsSandboxMode::parse(&os_sandbox)?;
            let parsed_inputs = parse_input_specs(&inputs)?;
            let suite = Suite::parse(&suite)?;
            let has_network_sources = upstreams.is_some()
                || !openapi.is_empty()
                || !presets.is_empty()
                || !allow_hosts.is_empty();
            let (registry, catalog) = ToolRegistry::load_with_all_sources(
                upstreams.as_deref(),
                &openapi,
                &presets,
                !allow_writes,
                cache_ttl,
                suite,
            )?;
            let http_client = if allow_hosts.is_empty() {
                None
            } else {
                Some(Arc::new(
                    HostHttpClient::new(
                        allow_hosts,
                        allow_private_net,
                        timeout,
                        MAX_UPSTREAM_BYTES,
                        nucage::openapi::DEFAULT_MAX_CONCURRENCY,
                    )?
                    .with_cache_ttl(cache_ttl.map(Duration::from_secs)),
                ))
            };
            let sandbox = Sandbox::with_host_http(
                Arc::new(registry),
                catalog,
                http_client,
                timeout,
            )?;

            // Load and pre-open `--session` BEFORE OS sandbox lockdown so Landlock can
            // deny 100% of new `open()` syscalls while still persisting `$cache` via fd.
            let mut session_file: Option<fs::File> = None;
            if let Some(session_path) = session.as_deref() {
                if session_path.exists() {
                    sandbox
                        .load_session(session_path)
                        .with_context(|| format!("loading session {}", session_path.display()))?;
                }
                if let Some(parent) = session_path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                {
                    fs::create_dir_all(parent)?;
                }
                let mut opts = fs::OpenOptions::new();
                opts.read(true).write(true).create(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt as _;
                    opts.mode(0o600);
                }
                let f = opts.open(session_path).with_context(|| {
                    format!("opening session file {}", session_path.display())
                })?;
                session_file = Some(f);
            }

            // If HTTP disk cache is requested in `auto` mode, pre-create only the cache dir
            // and scope Landlock rw strictly to it; `strict` permits zero writes anywhere.
            let cache_rw_dir = if cache_ttl.is_some() && os_mode == OsSandboxMode::Auto {
                let dir = nucage::openapi::default_http_cache_dir();
                let _ = fs::create_dir_all(&dir);
                Some(dir)
            } else {
                None
            };

            nucage::os_sandbox::apply_with_rw_dir(
                &OsSandboxConfig {
                    mode: os_mode,
                    allow_network: has_network_sources,
                },
                cache_rw_dir.as_deref(),
            )?;

            let exec_res = sandbox.execute_with_options(
                &script,
                ExecOptions {
                    timeout: Some(timeout),
                    inputs: parsed_inputs,
                },
            );
            if exec_res.is_ok() {
                if let Some(mut f) = session_file {
                    sandbox
                        .save_session_to_file(&mut f)
                        .context("saving session file")?;
                }
            }
            drop(sandbox);
            match exec_res {
                Ok(out) => {
                    println!("{}", out.json);
                    if audit {
                        eprintln!("{}", serde_json::to_string(&out.audit)?);
                    }
                }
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
            presets,
            list_presets: show_presets,
            allow_writes,
            validate,
            example,
        } => {
            if show_presets {
                println!("{}", serde_json::to_string_pretty(&list_presets())?);
                return Ok(());
            }
            let suite = Suite::parse(&suite)?;
            if validate {
                let report = match ToolRegistry::load_upstream_config_full(
                    upstreams.as_deref(),
                    &openapi,
                    &presets,
                    !allow_writes,
                    None,
                )? {
                    Some(config) => nucage::Upstreams::validate_config(&config),
                    None => {
                        let catalog = Catalog::load(Catalog::path_for_suite(suite))?;
                        SpecValidationReport {
                            valid: true,
                            servers_checked: 0,
                            total_tools: catalog.tools.len(),
                            filtered_write_ops: 0,
                            camel_case_flags: Vec::new(),
                            issues: Vec::new(),
                        }
                    }
                };
                println!("{}", serde_json::to_string_pretty(&report)?);
                return Ok(());
            }

            let (_registry, catalog) = ToolRegistry::load_with_all_sources(
                upstreams.as_deref(),
                &openapi,
                &presets,
                !allow_writes,
                None,
                suite,
            )?;
            if example {
                println!("{}", generate_example_pipeline(&catalog, &query));
            } else {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&search_catalog(&catalog, &query, false))?
                );
            }
        }
        Cmd::Mcp {
            mode,
            suite,
            upstreams,
            openapi,
            presets,
            allow_writes,
            timeout_secs,
            cache_ttl,
            allow_hosts,
            allow_private_net,
        } => {
            let suite = Suite::parse(&suite)?;
            let timeout = timeout_secs
                .map(|s| {
                    anyhow::ensure!(s > 0, "--timeout-secs must be at least 1");
                    Ok(Duration::from_secs(s))
                })
                .transpose()?;
            nucage::mcp::serve_with_options(
                nucage::mcp::McpMode::parse(&mode)?,
                suite,
                upstreams.as_deref(),
                &openapi,
                !allow_writes,
                nucage::mcp::McpOptions {
                    timeout,
                    allow_hosts,
                    allow_private_net,
                    presets,
                    cache_ttl_secs: cache_ttl,
                },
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

fn resolve_timeout(timeout_secs: Option<u64>) -> Result<Duration> {
    match timeout_secs {
        Some(0) => anyhow::bail!("--timeout-secs must be at least 1"),
        Some(secs) => Ok(Duration::from_secs(secs)),
        None => Ok(Sandbox::default_timeout()),
    }
}

fn parse_input_specs(specs: &[String]) -> Result<Option<JsonValue>> {
    if specs.is_empty() {
        return Ok(None);
    }
    let mut map = JsonMap::with_capacity(specs.len());
    for spec in specs {
        let Some((name, raw_val)) = spec.split_once('=') else {
            anyhow::bail!("invalid --input `{spec}`: expected `name=value` or `name=@path`");
        };
        let valid_name = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        if !valid_name {
            anyhow::bail!(
                "invalid --input name `{name}`: must be non-empty ASCII alphanumeric, `_`, or `-`"
            );
        }
        let val = if let Some(path_str) = raw_val.strip_prefix('@') {
            if path_str.is_empty() {
                anyhow::bail!("invalid --input `{spec}`: missing file path after `@`");
            }
            load_input_file(name, Path::new(path_str))?
        } else {
            parse_inline_input_value(raw_val)
        };
        map.insert(name.to_string(), val);
    }
    Ok(Some(JsonValue::Object(map)))
}

fn parse_inline_input_value(raw: &str) -> JsonValue {
    let trimmed = raw.trim();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        if let Ok(parsed) = serde_json::from_str::<JsonValue>(trimmed) {
            return parsed;
        }
    }
    JsonValue::String(raw.to_string())
}

fn load_input_file(name: &str, path: &Path) -> Result<JsonValue> {
    let bytes = read_bounded_file(path, MAX_UPSTREAM_BYTES)
        .with_context(|| format!("loading --input `{name}` from {}", path.display()))?;
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase());
    match ext.as_deref() {
        Some("json") => serde_json::from_slice(&bytes)
            .with_context(|| format!("parsing JSON --input `{name}` from {}", path.display())),
        Some("yaml" | "yml") => serde_yaml::from_slice(&bytes)
            .with_context(|| format!("parsing YAML --input `{name}` from {}", path.display())),
        Some("csv") => parse_csv_bytes(&bytes)
            .with_context(|| format!("parsing CSV --input `{name}` from {}", path.display())),
        _ => {
            let text = String::from_utf8(bytes).with_context(|| {
                format!(
                    "--input `{name}` from {} is not valid UTF-8",
                    path.display()
                )
            })?;
            Ok(JsonValue::String(text))
        }
    }
}

fn read_bounded_file(path: &Path, max_bytes: usize) -> Result<Vec<u8>> {
    let file = fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    if let Ok(meta) = file.metadata() {
        if meta.is_file() && meta.len() > max_bytes as u64 {
            anyhow::bail!(
                "file {} exceeds maximum size of {} bytes ({} bytes)",
                path.display(),
                max_bytes,
                meta.len()
            );
        }
    }
    let mut buf = Vec::new();
    file.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut buf)
        .with_context(|| format!("reading {}", path.display()))?;
    if buf.len() > max_bytes {
        anyhow::bail!(
            "file {} exceeds maximum size of {} bytes",
            path.display(),
            max_bytes
        );
    }
    Ok(buf)
}

/// RFC-4180-compatible CSV parser returning a JSON array of row objects keyed
/// by the header row. Handles quoted fields containing commas, newlines, and
/// doubled `""` quotes, CRLF/LF line endings, and optional UTF-8 BOM.
fn parse_csv_bytes(bytes: &[u8]) -> Result<JsonValue> {
    let raw = std::str::from_utf8(bytes).context("CSV is not valid UTF-8")?;
    let text = raw.strip_prefix('\u{feff}').unwrap_or(raw);

    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut row: Vec<String> = Vec::new();
    let mut field = String::new();
    let mut in_quotes = false;
    let mut chars = text.chars().peekable();

    while let Some(c) = chars.next() {
        if in_quotes {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(c);
            }
        } else {
            match c {
                '"' if field.is_empty() => {
                    in_quotes = true;
                }
                ',' => {
                    row.push(std::mem::take(&mut field));
                }
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    row.push(std::mem::take(&mut field));
                    rows.push(std::mem::take(&mut row));
                }
                '\n' => {
                    row.push(std::mem::take(&mut field));
                    rows.push(std::mem::take(&mut row));
                }
                other => field.push(other),
            }
        }
    }

    if in_quotes {
        anyhow::bail!("unterminated quoted CSV field");
    }
    if !field.is_empty() || !row.is_empty() {
        row.push(field);
        rows.push(row);
    }

    if rows.len() <= 1 {
        return Ok(JsonValue::Array(Vec::new()));
    }

    let headers = &rows[0];
    let mut out = Vec::with_capacity(rows.len() - 1);
    for data_row in &rows[1..] {
        if data_row.len() == 1 && data_row[0].is_empty() && headers.len() > 1 {
            continue;
        }
        let mut obj = JsonMap::with_capacity(headers.len());
        for (idx, header) in headers.iter().enumerate() {
            let cell = data_row.get(idx).cloned().unwrap_or_default();
            obj.insert(header.clone(), JsonValue::String(cell));
        }
        out.push(JsonValue::Object(obj));
    }
    Ok(JsonValue::Array(out))
}

fn generate_example_pipeline(catalog: &Catalog, query: &str) -> String {
    if catalog.tools.is_empty() {
        return "# No tools loaded in catalog.\n[]".to_string();
    }

    let query_lower = query.trim().to_ascii_lowercase();
    let matching: Vec<&ToolDef> = if query_lower.is_empty() {
        catalog.tools.iter().collect()
    } else {
        let filtered: Vec<&ToolDef> = catalog
            .tools
            .iter()
            .filter(|t| {
                t.command.to_ascii_lowercase().contains(&query_lower)
                    || t.op.to_ascii_lowercase().contains(&query_lower)
                    || t.description.to_ascii_lowercase().contains(&query_lower)
            })
            .collect();
        if filtered.is_empty() {
            catalog.tools.iter().collect()
        } else {
            filtered
        }
    };

    let read_only: Vec<&ToolDef> = matching.iter().copied().filter(|t| !t.mutating).collect();
    let pool = if read_only.is_empty() {
        &matching
    } else {
        &read_only
    };

    // Prefer a tool with parameters (especially a string parameter for par-each fan-out).
    let primary = pool
        .iter()
        .copied()
        .find(|t| t.params.iter().any(|p| p.required && is_string_kind(&p.kind)))
        .or_else(|| {
            pool.iter()
                .copied()
                .find(|t| t.params.iter().any(|p| is_string_kind(&p.kind)))
        })
        .or_else(|| pool.iter().copied().find(|t| !t.params.is_empty()))
        .unwrap_or(pool[0]);

    let mut lines = Vec::new();
    lines.push(format!(
        "# Ready-to-run Nushell example ({} tool(s) loaded)",
        catalog.tools.len()
    ));

    // Surface any camelCase -> --kebab-case mappings on the chosen tool (or catalog).
    let mut flag_notes: Vec<String> = primary
        .params
        .iter()
        .filter(|p| !p.arg_name.is_empty() && p.arg_name != p.name)
        .map(|p| format!("{} -> --{}", p.arg_name, p.name))
        .collect();
    if flag_notes.is_empty() {
        for tool in pool.iter().take(20) {
            for p in &tool.params {
                if !p.arg_name.is_empty() && p.arg_name != p.name {
                    flag_notes.push(format!("{} -> --{}", p.arg_name, p.name));
                    if flag_notes.len() >= 4 {
                        break;
                    }
                }
            }
            if flag_notes.len() >= 4 {
                break;
            }
        }
    }
    if !flag_notes.is_empty() {
        lines.push(format!("# Flag mappings: {}", flag_notes.join(", ")));
    }

    // Choose a parameter to fan out with `par-each`.
    let fanout_param = primary
        .params
        .iter()
        .find(|p| p.required && is_string_kind(&p.kind))
        .or_else(|| primary.params.iter().find(|p| is_string_kind(&p.kind)))
        .or_else(|| primary.params.iter().find(|p| p.required));

    let mut call_parts = vec![primary.command.clone()];
    let mut selected_flag_names = std::collections::HashSet::new();

    if let Some(fp) = fanout_param {
        call_parts.push(format!("--{} $item", fp.name));
        selected_flag_names.insert(fp.name.as_str());
    }

    for p in &primary.params {
        if selected_flag_names.contains(p.name.as_str()) {
            continue;
        }
        let include_optional = !p.required
            && (is_limit_param(&p.name) || (!p.arg_name.is_empty() && p.arg_name != p.name));
        if p.required || include_optional {
            call_parts.push(format!("--{} {}", p.name, sample_param_literal(p)));
            selected_flag_names.insert(p.name.as_str());
        }
    }

    let cmd_expr = call_parts.join(" ");
    let seed_list = match fanout_param {
        Some(fp) => sample_fanout_list(fp),
        None => "[1 2]".to_string(),
    };
    let closure_param = if fanout_param.is_some() { "item" } else { "_" };

    lines.push(seed_list);
    lines.push(format!("| par-each {{|{closure_param}| {cmd_expr} }}"));
    lines.push("| flatten".to_string());
    lines.push("| where {|row| ($row | is-not-empty) }".to_string());
    lines.push("| first 5".to_string());
    lines.join("\n")
}

fn is_string_kind(kind: &str) -> bool {
    !matches!(
        kind,
        "int" | "integer" | "float" | "number" | "bool" | "boolean" | "any"
    )
}

fn is_limit_param(name: &str) -> bool {
    matches!(
        name,
        "limit" | "per-page" | "hits-per-page" | "page-size" | "max-results"
    )
}

fn sample_param_literal(param: &ToolParam) -> String {
    match param.kind.as_str() {
        "int" | "integer" => {
            if is_limit_param(&param.name) {
                "5".to_string()
            } else {
                "1".to_string()
            }
        }
        "float" | "number" => "1.0".to_string(),
        "bool" | "boolean" => "true".to_string(),
        _ => match param.name.as_str() {
            "repo" => "\"acme/api\"".to_string(),
            "owner" => "\"acme\"".to_string(),
            "state" => "\"open\"".to_string(),
            "tags" => "\"story\"".to_string(),
            "query" | "q" => "\"rust\"".to_string(),
            "numeric-filters" => "\"points>10\"".to_string(),
            _ => format!("\"{}\"", param.name),
        },
    }
}

fn sample_fanout_list(param: &ToolParam) -> String {
    match param.kind.as_str() {
        "int" | "integer" => "[1 2]".to_string(),
        "float" | "number" => "[1.0 2.0]".to_string(),
        "bool" | "boolean" => "[true false]".to_string(),
        _ => match param.name.as_str() {
            "repo" => "[\"acme/api\" \"acme/web\"]".to_string(),
            "owner" => "[\"rust-lang\" \"nushell\"]".to_string(),
            "state" => "[\"open\" \"closed\"]".to_string(),
            "query" | "q" => "[\"rust\" \"nushell\"]".to_string(),
            _ => "[\"alpha\" \"beta\"]".to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_tmp(ext: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "nucage_cli_test_{}_{}.{}",
            std::process::id(),
            nanos,
            ext
        ))
    }

    #[test]
    fn csv_parser_handles_quotes_commas_newlines_and_bom() {
        let csv = "\u{feff}name,role,note\r\n\"Alice, A.\",\"eng\",\"says \"\"hi\"\"\"\r\nBob,pm,\"line1\nline2\"\r\n";
        let parsed = parse_csv_bytes(csv.as_bytes()).unwrap();
        assert_eq!(
            parsed,
            json!([
                {"name": "Alice, A.", "role": "eng", "note": "says \"hi\""},
                {"name": "Bob", "role": "pm", "note": "line1\nline2"}
            ])
        );
    }

    #[test]
    fn csv_parser_handles_empty_and_header_only() {
        assert_eq!(parse_csv_bytes(b"").unwrap(), json!([]));
        assert_eq!(parse_csv_bytes(b"a,b\n").unwrap(), json!([]));
        assert_eq!(
            parse_csv_bytes(b"a,b\n1,").unwrap(),
            json!([{"a": "1", "b": ""}])
        );
    }

    #[test]
    fn parse_input_specs_handles_files_and_inline_values() {
        let json_path = unique_tmp("json");
        let yaml_path = unique_tmp("yaml");
        let csv_path = unique_tmp("csv");
        let txt_path = unique_tmp("txt");

        fs::write(&json_path, r#"{"count": 42}"#).unwrap();
        fs::write(&yaml_path, "env: prod\nreplicas: 3\n").unwrap();
        fs::write(&csv_path, "k,v\na,1\nb,2\n").unwrap();
        fs::write(&txt_path, "hello world").unwrap();

        let specs = vec![
            format!("report=@{}", json_path.display()),
            format!("cfg=@{}", yaml_path.display()),
            format!("rows=@{}", csv_path.display()),
            format!("note=@{}", txt_path.display()),
            "tag=v1".to_string(),
            "inline_obj={\"ok\":true}".to_string(),
            "inline_arr=[1,2,3]".to_string(),
        ];

        let parsed = parse_input_specs(&specs).unwrap().unwrap();
        assert_eq!(parsed["report"], json!({"count": 42}));
        assert_eq!(parsed["cfg"], json!({"env": "prod", "replicas": 3}));
        assert_eq!(parsed["rows"], json!([{"k": "a", "v": "1"}, {"k": "b", "v": "2"}]));
        assert_eq!(parsed["note"], json!("hello world"));
        assert_eq!(parsed["tag"], json!("v1"));
        assert_eq!(parsed["inline_obj"], json!({"ok": true}));
        assert_eq!(parsed["inline_arr"], json!([1, 2, 3]));

        let _ = fs::remove_file(json_path);
        let _ = fs::remove_file(yaml_path);
        let _ = fs::remove_file(csv_path);
        let _ = fs::remove_file(txt_path);
    }

    #[test]
    fn parse_input_specs_rejects_invalid_names_and_oversized_files() {
        assert!(parse_input_specs(&["=abc".to_string()]).is_err());
        assert!(parse_input_specs(&["bad name=abc".to_string()]).is_err());
        assert!(parse_input_specs(&["no_equals".to_string()]).is_err());
        assert!(parse_input_specs(&["empty=@".to_string()]).is_err());

        let small_path = unique_tmp("txt");
        fs::write(&small_path, vec![b'x'; 64]).unwrap();
        assert!(read_bounded_file(&small_path, 32).is_err());
        assert!(read_bounded_file(&small_path, 64).is_ok());
        let _ = fs::remove_file(small_path);
    }

    #[test]
    fn example_pipeline_includes_par_each_and_exact_flags() {
        let catalog = Catalog {
            tools: vec![ToolDef {
                op: "hn_search".to_string(),
                command: "hn search".to_string(),
                description: "Search HN".to_string(),
                params: vec![
                    ToolParam {
                        name: "query".to_string(),
                        kind: "string".to_string(),
                        required: true,
                        desc: "Search query".to_string(),
                        arg_name: String::new(),
                        raw_schema: None,
                    },
                    ToolParam {
                        name: "numeric-filters".to_string(),
                        kind: "string".to_string(),
                        required: false,
                        desc: "Numeric filters".to_string(),
                        arg_name: "numericFilters".to_string(),
                        raw_schema: None,
                    },
                ],
                example: String::new(),
                aliases: vec![],
                mutating: false,
            }],
        };
        let snippet = generate_example_pipeline(&catalog, "");
        assert!(snippet.contains("par-each"), "{snippet}");
        assert!(snippet.contains("hn search"), "{snippet}");
        assert!(snippet.contains("--query $item"), "{snippet}");
        assert!(snippet.contains("--numeric-filters"), "{snippet}");
        assert!(snippet.contains("numericFilters -> --numeric-filters"), "{snippet}");
    }
}
