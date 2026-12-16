use nucage::{ExecOptions, Sandbox, Suite, ToolRegistry};
use serde_json::{json, Value as JsonValue};
use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const NUCAGE_BIN: &str = env!("CARGO_BIN_EXE_nucage");

struct HttpRequest {
    method: String,
    path: String,
    query: HashMap<String, String>,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: String,
}

impl HttpResponse {
    fn json(status: u16, reason: &'static str, body: JsonValue) -> Self {
        Self {
            status,
            reason,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: body.to_string(),
        }
    }

    fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

struct TestHttpServer {
    host: String,
    port: u16,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl TestHttpServer {
    fn start<F>(bind_host: &str, handler: F) -> Self
    where
        F: Fn(HttpRequest) -> HttpResponse + Send + Sync + 'static,
    {
        let (listener, actual_host) = match TcpListener::bind(format!("{bind_host}:0")) {
            Ok(l) => (l, bind_host.to_string()),
            Err(_) => (
                TcpListener::bind("127.0.0.1:0").expect("bind loopback fallback"),
                "127.0.0.1".to_string(),
            ),
        };
        let port = listener.local_addr().expect("local addr").port();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handler = Arc::new(handler);

        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(stream) = incoming else {
                    continue;
                };
                if stop_bg.load(Ordering::SeqCst) {
                    break;
                }
                let handler = Arc::clone(&handler);
                thread::spawn(move || {
                    handle_connection(stream, &*handler);
                });
            }
        });

        Self {
            host: actual_host,
            port,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}:{}", self.host, self.port)
    }
}

impl Drop for TestHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect((self.host.as_str(), self.port));
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection<F>(mut stream: TcpStream, handler: &F)
where
    F: Fn(HttpRequest) -> HttpResponse,
{
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    });

    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }

    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let target = parts.next().unwrap_or("/");

    // Drain request headers.
    let mut header_line = String::new();
    loop {
        header_line.clear();
        match reader.read_line(&mut header_line) {
            Ok(0) | Err(_) => break,
            Ok(_) if header_line == "\r\n" || header_line == "\n" => break,
            Ok(_) => {}
        }
    }

    let (raw_path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let mut query = HashMap::new();
    if !raw_query.is_empty() {
        for pair in raw_query.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            query.insert(percent_decode(k), percent_decode(v));
        }
    }

    let req = HttpRequest {
        method,
        path: raw_path.to_string(),
        query,
    };
    let resp = handler(req);

    let mut raw = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        resp.reason,
        resp.body.len()
    );
    for (k, v) in resp.headers {
        raw.push_str(&format!("{k}: {v}\r\n"));
    }
    raw.push_str("\r\n");
    raw.push_str(&resp.body);

    let _ = stream.write_all(raw.as_bytes());
    let _ = stream.flush();
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        if bytes[i] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn update_max(slot: &AtomicUsize, value: usize) {
    let mut cur = slot.load(Ordering::SeqCst);
    while value > cur {
        match slot.compare_exchange_weak(cur, value, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

struct FixtureMetrics {
    hn_flaky_attempts: AtomicUsize,
    hn_work_in_flight: AtomicUsize,
    hn_work_peak: AtomicUsize,
    hn_cross_in_flight: AtomicUsize,
    gh_cross_in_flight: AtomicUsize,
    cross_overlap_count: AtomicUsize,
    gh_rate_limit_hits: AtomicUsize,
}

impl FixtureMetrics {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            hn_flaky_attempts: AtomicUsize::new(0),
            hn_work_in_flight: AtomicUsize::new(0),
            hn_work_peak: AtomicUsize::new(0),
            hn_cross_in_flight: AtomicUsize::new(0),
            gh_cross_in_flight: AtomicUsize::new(0),
            cross_overlap_count: AtomicUsize::new(0),
            gh_rate_limit_hits: AtomicUsize::new(0),
        })
    }
}

struct LiveApiFixture {
    dir: PathBuf,
    upstreams_path: PathBuf,
    hn_server: TestHttpServer,
    gh_server: TestHttpServer,
    metrics: Arc<FixtureMetrics>,
}

impl LiveApiFixture {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let id = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "nucage-live-api-{}-{}-{}",
            tag,
            std::process::id(),
            id
        ));
        fs::create_dir_all(&dir).expect("create fixture temp dir");

        let metrics = FixtureMetrics::new();

        // Server 1: Simulated HN Algolia REST API on 127.0.0.1
        let hn_metrics = Arc::clone(&metrics);
        let hn_server = TestHttpServer::start("127.0.0.1", move |req| {
            match (req.method.as_str(), req.path.as_str()) {
                ("GET", "/api/v1/search") => {
                    let query = req.query.get("query").cloned().unwrap_or_default();
                    let tags = req.query.get("tags").cloned().unwrap_or_default();
                    let numeric_filters =
                        req.query.get("numericFilters").cloned().unwrap_or_default();
                    let hits_per_page: i64 = req
                        .query
                        .get("hitsPerPage")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(10);
                    HttpResponse::json(
                        200,
                        "OK",
                        json!({
                            "query": query,
                            "tags": tags,
                            "numericFilters": numeric_filters,
                            "hitsPerPage": hits_per_page,
                            "hits": [
                                { "objectID": "4001", "title": "Nucage in Rust", "points": 320, "repo": "rust-lang/rust" },
                                { "objectID": "4002", "title": "Fast Nushell Sandboxes", "points": 185, "repo": "nushell/nushell" }
                            ]
                        }),
                    )
                }
                ("GET", "/api/v1/ping") => {
                    HttpResponse::json(200, "OK", json!({ "pong": true, "source": "hn" }))
                }
                ("GET", "/api/v1/flaky") => {
                    let attempt = hn_metrics.hn_flaky_attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if attempt == 1 {
                        HttpResponse::json(
                            429,
                            "Too Many Requests",
                            json!({ "error": "rate limit burst, retry shortly" }),
                        )
                        .with_header("Retry-After", "1")
                    } else {
                        HttpResponse::json(
                            200,
                            "OK",
                            json!({ "ok": true, "attempt": attempt }),
                        )
                    }
                }
                ("GET", path) if path.starts_with("/api/v1/work/") => {
                    let id = path.trim_start_matches("/api/v1/work/").to_string();
                    let active = hn_metrics.hn_work_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    update_max(&hn_metrics.hn_work_peak, active);
                    thread::sleep(Duration::from_millis(120));
                    hn_metrics.hn_work_in_flight.fetch_sub(1, Ordering::SeqCst);
                    HttpResponse::json(200, "OK", json!({ "id": id, "server": "hn" }))
                }
                ("GET", path) if path.starts_with("/api/v1/cross/") => {
                    let id = path.trim_start_matches("/api/v1/cross/").to_string();
                    hn_metrics.hn_cross_in_flight.fetch_add(1, Ordering::SeqCst);
                    for _ in 0..20 {
                        if hn_metrics.gh_cross_in_flight.load(Ordering::SeqCst) > 0 {
                            hn_metrics.cross_overlap_count.fetch_add(1, Ordering::SeqCst);
                            break;
                        }
                        thread::sleep(Duration::from_millis(12));
                    }
                    thread::sleep(Duration::from_millis(40));
                    hn_metrics.hn_cross_in_flight.fetch_sub(1, Ordering::SeqCst);
                    HttpResponse::json(200, "OK", json!({ "id": id, "host": "hn" }))
                }
                _ => HttpResponse::json(404, "Not Found", json!({ "error": "not found" })),
            }
        });

        // Server 2: Simulated GitHub REST API on 127.0.0.2 (falls back to 127.0.0.1 if unavailable)
        let gh_metrics = Arc::clone(&metrics);
        let gh_server = TestHttpServer::start("127.0.0.2", move |req| {
            match (req.method.as_str(), req.path.as_str()) {
                ("GET", "/rate-limited") => {
                    gh_metrics.gh_rate_limit_hits.fetch_add(1, Ordering::SeqCst);
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .expect("clock")
                        .as_secs();
                    let reset_ts = now + 1800;
                    HttpResponse::json(
                        403,
                        "Forbidden",
                        json!({
                            "message": "API rate limit exceeded for 127.0.0.1",
                            "documentation_url": "https://docs.github.com/rest/overview/resources-in-the-rest-api#rate-limiting"
                        }),
                    )
                    .with_header("X-RateLimit-Remaining", "0")
                    .with_header("X-RateLimit-Reset", reset_ts.to_string())
                }
                ("GET", "/search/repositories") => {
                    let q = req.query.get("q").cloned().unwrap_or_default();
                    let per_page: i64 = req
                        .query
                        .get("perPage")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(5);
                    HttpResponse::json(
                        200,
                        "OK",
                        json!({
                            "query": q,
                            "perPage": per_page,
                            "items": [
                                { "full_name": "rust-lang/rust", "stargazers_count": 98000 }
                            ]
                        }),
                    )
                }
                ("GET", path) if path.starts_with("/repos/") => {
                    let rest = path.trim_start_matches("/repos/");
                    HttpResponse::json(
                        200,
                        "OK",
                        json!({
                            "full_name": rest,
                            "stargazers_count": 4200,
                            "language": "Rust"
                        }),
                    )
                }
                ("GET", path) if path.starts_with("/cross/") => {
                    let id = path.trim_start_matches("/cross/").to_string();
                    gh_metrics.gh_cross_in_flight.fetch_add(1, Ordering::SeqCst);
                    for _ in 0..20 {
                        if gh_metrics.hn_cross_in_flight.load(Ordering::SeqCst) > 0 {
                            gh_metrics.cross_overlap_count.fetch_add(1, Ordering::SeqCst);
                            break;
                        }
                        thread::sleep(Duration::from_millis(12));
                    }
                    thread::sleep(Duration::from_millis(40));
                    gh_metrics.gh_cross_in_flight.fetch_sub(1, Ordering::SeqCst);
                    HttpResponse::json(200, "OK", json!({ "id": id, "host": "gh" }))
                }
                _ => HttpResponse::json(404, "Not Found", json!({ "error": "not found" })),
            }
        });

        let gh_openapi_path = dir.join("gh-openapi.json");
        let gh_spec = json!({
            "openapi": "3.0.3",
            "info": { "title": "Mock GitHub REST API", "version": "1.0.0" },
            "servers": [{ "url": gh_server.base_url() }],
            "paths": {
                "/repos/{owner}/{repo}": {
                    "get": {
                        "operationId": "getRepo",
                        "summary": "Fetch a GitHub repository",
                        "parameters": [
                            { "name": "owner", "in": "path", "required": true, "schema": { "type": "string" } },
                            { "name": "repo", "in": "path", "required": true, "schema": { "type": "string" } }
                        ],
                        "responses": { "200": { "description": "ok" } }
                    }
                },
                "/repos/{owner}/{repo}/issues": {
                    "post": {
                        "operationId": "createIssue",
                        "summary": "Write op filtered under default read_only",
                        "parameters": [
                            { "name": "owner", "in": "path", "required": true, "schema": { "type": "string" } },
                            { "name": "repo", "in": "path", "required": true, "schema": { "type": "string" } }
                        ],
                        "responses": { "201": { "description": "created" } }
                    }
                },
                "/search/repositories": {
                    "get": {
                        "operationId": "searchRepos",
                        "summary": "Search repositories",
                        "parameters": [
                            { "name": "q", "in": "query", "required": true, "schema": { "type": "string" } },
                            { "name": "perPage", "in": "query", "required": false, "schema": { "type": "integer" } }
                        ],
                        "responses": { "200": { "description": "ok" } }
                    }
                },
                "/rate-limited": {
                    "get": {
                        "operationId": "rateLimited",
                        "summary": "Always returns GitHub-style 403 rate limit",
                        "responses": { "200": { "description": "ok" } }
                    }
                },
                "/cross/{id}": {
                    "get": {
                        "operationId": "crossWork",
                        "summary": "Cross-host concurrency probe",
                        "parameters": [
                            { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
                        ],
                        "responses": { "200": { "description": "ok" } }
                    }
                }
            }
        });
        fs::write(
            &gh_openapi_path,
            serde_json::to_string_pretty(&gh_spec).unwrap(),
        )
        .expect("write gh openapi spec");

        let upstreams_path = dir.join("upstreams.json");
        let upstreams = json!({
            "servers": {
                "hn": {
                    "type": "rest",
                    "base_url": format!("{}/api/v1", hn_server.base_url()),
                    "allow_private_net": true,
                    "max_concurrency": 2,
                    "max_retries": 1,
                    "endpoints": {
                        "search": "GET /search?query&tags&numericFilters&hitsPerPage:int",
                        "flaky": "GET /flaky",
                        "work": "GET /work/{id}",
                        "cross": "GET /cross/{id}"
                    }
                },
                "gh": {
                    "type": "openapi",
                    "spec": gh_openapi_path.to_string_lossy(),
                    "allow_private_net": true,
                    "max_concurrency": 4,
                    "max_retries": 1
                }
            }
        });
        fs::write(
            &upstreams_path,
            serde_json::to_string_pretty(&upstreams).unwrap(),
        )
        .expect("write upstreams.json");

        Self {
            dir,
            upstreams_path,
            hn_server,
            gh_server,
            metrics,
        }
    }

    fn sandbox(&self) -> Sandbox {
        let (registry, catalog) = ToolRegistry::load_with_sources(
            Some(&self.upstreams_path),
            &[],
            true,
            Suite::Default,
        )
        .expect("load fixture upstreams");
        Sandbox::new(Arc::new(registry), catalog).expect("build sandbox")
    }
}

impl Drop for LiveApiFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn run_cli(args: &[&str]) -> (bool, String, String) {
    let out = Command::new(NUCAGE_BIN)
        .args(args)
        .output()
        .expect("spawn nucage binary");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn parse_cli_error_json(stderr: &str) -> JsonValue {
    let json_str = stderr
        .lines()
        .rev()
        .find_map(|line| line.strip_prefix("error: "))
        .unwrap_or_else(|| panic!("expected `error: <json>` line in stderr, got:\n{stderr}"));
    serde_json::from_str(json_str)
        .unwrap_or_else(|e| panic!("invalid JSON after `error: `: {e}\nraw={json_str}"))
}

#[test]
fn upgrade_1_timeout_ux_cli_and_library() {
    // Library path: Sandbox::execute_with_timeout
    let (registry, catalog) =
        ToolRegistry::load_with_sources(None, &[], true, Suite::Default).expect("load default");
    let sandbox = Sandbox::new(Arc::new(registry), catalog).expect("sandbox");

    let loop_script = "mut i = 0; loop { $i = $i + 1 }";
    let err = sandbox
        .execute_with_timeout(loop_script, Duration::from_millis(300))
        .expect_err("timeout must return structured JSON error");
    let raw = err.to_string();
    let val: JsonValue = serde_json::from_str(&raw).expect("valid JSON");
    assert_eq!(val["kind"], "timeout", "got: {val}");
    assert_eq!(val["limit_ms"], 300);
    assert!(
        val["elapsed_ms"].as_u64().unwrap_or(0) >= 250,
        "elapsed_ms too small: {val}"
    );
    let hint = val["hint"].as_str().expect("hint present");
    assert!(!hint.is_empty(), "hint must be actionable");
    let msg = val["message"].as_str().unwrap_or_default();
    assert!(
        !msg.contains("eval_block_with_input") && !msg.contains("Operation interrupted"),
        "raw internal error leaked: {val}"
    );
    assert!(
        !raw.contains("eval_block_with_input") && !raw.contains("Operation interrupted"),
        "raw internal error leaked in JSON: {raw}"
    );

    // CLI path: nucage exec --timeout-secs 1
    let (ok, stdout, stderr) = run_cli(&["exec", "--timeout-secs", "1", "--script", loop_script]);
    assert!(
        !ok,
        "CLI exec should exit non-zero on timeout; stdout={stdout} stderr={stderr}"
    );
    let cli_val = parse_cli_error_json(&stderr);
    assert_eq!(cli_val["kind"], "timeout", "got: {cli_val}");
    assert_eq!(cli_val["limit_ms"], 1000);
    assert!(
        cli_val["elapsed_ms"].as_u64().unwrap_or(0) >= 900,
        "CLI elapsed_ms too small: {cli_val}"
    );
    assert!(
        cli_val["hint"]
            .as_str()
            .map(|s| !s.is_empty())
            .unwrap_or(false),
        "CLI timeout missing actionable hint: {cli_val}"
    );
    assert!(
        !stderr.contains("eval_block_with_input") && !stderr.contains("Operation interrupted"),
        "raw internal error leaked on CLI: {stderr}"
    );
}

#[test]
fn upgrade_2_safe_input_bridge_and_sandbox_isolation() {
    let dir = std::env::temp_dir().join(format!("nucage-inputs-test-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("create temp dir");

    let json_path = dir.join("data.json");
    let csv_path = dir.join("rows.csv");
    let txt_path = dir.join("note.txt");

    fs::write(
        &json_path,
        r#"{"project":"nucage","version":2,"tags":["rust","nu"]}"#,
    )
    .unwrap();
    fs::write(
        &csv_path,
        "name,score,note\n\"alpha, one\",10,\"quoted \"\"hi\"\"\"\nbeta,25,plain\n",
    )
    .unwrap();
    fs::write(&txt_path, "readonly host note").unwrap();

    let data_arg = format!("data=@{}", json_path.display());
    let rows_arg = format!("rows=@{}", csv_path.display());
    let note_arg = format!("note=@{}", txt_path.display());

    let (ok, stdout, stderr) = run_cli(&[
        "exec",
        "--input",
        &data_arg,
        "--input",
        &rows_arg,
        "--input",
        &note_arg,
        "--input",
        "tag=release-1",
        "--script",
        "{ project: $inputs.data.project, row_count: ($inputs.rows | length), first_name: $inputs.rows.0.name, first_note: $inputs.rows.0.note, note: $inputs.note, tag: $inputs.tag }",
    ]);
    assert!(ok, "input bridge failed: stderr={stderr}");
    let val: JsonValue = serde_json::from_str(stdout.trim()).expect("valid JSON");
    assert_eq!(val["project"], "nucage");
    assert_eq!(val["row_count"], 2);
    assert_eq!(val["first_name"], "alpha, one");
    assert_eq!(val["first_note"], "quoted \"hi\"");
    assert_eq!(val["note"], "readonly host note");
    assert_eq!(val["tag"], "release-1");

    // Verify open, ^curl, and save remain blocked with sandbox_error even when --input is active!
    let open_script = format!("open \"{}\"", json_path.display());
    let save_script = format!("\"owned\" | save \"{}\"", dir.join("out.txt").display());
    for (label, script) in [
        ("open", open_script.as_str()),
        ("^curl", "^curl http://127.0.0.1"),
        ("save", save_script.as_str()),
    ] {
        let (ok, stdout, stderr) = run_cli(&["exec", "--input", &data_arg, "--script", script]);
        assert!(
            !ok,
            "{label} must fail with sandbox_error; stdout={stdout} stderr={stderr}"
        );
        let err_val = parse_cli_error_json(&stderr);
        assert_eq!(
            err_val["kind"], "sandbox_error",
            "{label} must be blocked with sandbox_error, got: {err_val}"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn upgrade_3_rest_shorthand_openapi_dx_and_allow_host() {
    let fx = LiveApiFixture::new("u3");
    let upstreams_str = fx.upstreams_path.to_string_lossy().into_owned();

    // 1. Mixed "type": "rest" (camelCase numericFilters -> --numeric-filters) + "type": "openapi"
    let script = r#"
        let stories = (hn search --query "rust" --tags "story" --numeric-filters "points>100" --hits-per-page 5)
        let repo = (gh get-repo --owner "rust-lang" --repo "rust")
        {
            numeric_filters: $stories.numericFilters,
            hits_per_page: $stories.hitsPerPage,
            hit_count: ($stories.hits | length),
            repo_name: $repo.full_name,
            stars: $repo.stargazers_count
        }
    "#;
    let (ok, stdout, stderr) = run_cli(&[
        "exec",
        "--upstreams",
        &upstreams_str,
        "--script",
        script,
    ]);
    assert!(ok, "mixed rest+openapi exec failed: stderr={stderr}");
    let val: JsonValue = serde_json::from_str(stdout.trim()).expect("valid JSON");
    assert_eq!(val["numeric_filters"], "points>100", "got: {val}");
    assert_eq!(val["hits_per_page"], 5, "got: {val}");
    assert_eq!(val["hit_count"], 2, "got: {val}");
    assert_eq!(val["repo_name"], "rust-lang/rust", "got: {val}");
    assert_eq!(val["stars"], 4200, "got: {val}");

    // 2. nucage tools --upstreams ... --validate
    let (ok, val_stdout, val_stderr) =
        run_cli(&["tools", "--upstreams", &upstreams_str, "--validate"]);
    assert!(ok, "tools --validate failed: stderr={val_stderr}");
    let report: JsonValue =
        serde_json::from_str(val_stdout.trim()).expect("validate output must be valid JSON");
    assert_eq!(report["valid"], true, "report: {report}");
    assert_eq!(report["servers_checked"], 2, "report: {report}");
    assert!(
        report["filtered_write_ops"].as_u64().unwrap_or(0) >= 1,
        "expected POST write op to be reported as filtered: {report}"
    );
    let mappings = report["camel_case_flags"]
        .as_array()
        .expect("camel_case_flags array");
    assert!(
        mappings.iter().any(|m| {
            m["param"] == "numericFilters" && m["flag"] == "--numeric-filters"
        }),
        "missing numericFilters -> --numeric-filters mapping in {report}"
    );

    // 3. nucage tools --upstreams ... --example
    let (ok, ex_stdout, ex_stderr) =
        run_cli(&["tools", "--upstreams", &upstreams_str, "--example"]);
    assert!(ok, "tools --example failed: stderr={ex_stderr}");
    assert!(
        !ex_stdout.trim().is_empty(),
        "tools --example returned empty snippet"
    );
    assert!(
        ex_stdout.contains("hn ") || ex_stdout.contains("gh "),
        "example snippet should reference loaded commands: {ex_stdout}"
    );

    // 4. --allow-host + --allow-private-net vs default blocked http get
    let ping_url = format!("{}/api/v1/ping", fx.hn_server.base_url());
    let ping_script = format!(r#"http get "{ping_url}""#);

    // 4a. Default nucage exec (NO --allow-host) blocks http get with sandbox_error
    let (ok, stdout, stderr) = run_cli(&["exec", "--script", &ping_script]);
    assert!(
        !ok,
        "default exec must fail on http get; stdout={stdout} stderr={stderr}"
    );
    let default_val = parse_cli_error_json(&stderr);
    assert_eq!(
        default_val["kind"], "sandbox_error",
        "default exec must block http get: {default_val}"
    );

    // 4b. --allow-host 127.0.0.1 --allow-private-net allows local fixture server
    let (ok, stdout, stderr) = run_cli(&[
        "exec",
        "--allow-host",
        "127.0.0.1",
        "--allow-private-net",
        "--script",
        &ping_script,
    ]);
    assert!(ok, "allow-host exec failed: stderr={stderr}");
    let allowed_val: JsonValue = serde_json::from_str(stdout.trim()).expect("valid JSON");
    assert_eq!(allowed_val["pong"], true, "got: {allowed_val}");
    assert_eq!(allowed_val["source"], "hn", "got: {allowed_val}");

    // 4c. --allow-host 127.0.0.1 blocks non-allowlisted host (http://example.com) with sandbox_error
    let (ok, stdout, stderr) = run_cli(&[
        "exec",
        "--allow-host",
        "127.0.0.1",
        "--allow-private-net",
        "--script",
        r#"http get "http://example.com""#,
    ]);
    assert!(
        !ok,
        "non-allowlisted host must fail; stdout={stdout} stderr={stderr}"
    );
    let blocked_val = parse_cli_error_json(&stderr);
    assert_eq!(
        blocked_val["kind"], "sandbox_error",
        "non-allowlisted host must return sandbox_error: {blocked_val}"
    );
}

#[test]
fn upgrade_4_rate_limits_retries_and_concurrency() {
    let fx = LiveApiFixture::new("u4");
    let sandbox = fx.sandbox();

    // 4a. Short 429 with Retry-After: 1 on GET auto-retries and succeeds!
    let flaky_out = sandbox.execute("hn flaky").expect("flaky execute");
    let flaky_val: JsonValue = serde_json::from_str(&flaky_out.json).expect("valid JSON");
    assert_eq!(flaky_val["ok"], true, "auto-retry should succeed: {flaky_val}");
    assert_eq!(flaky_val["attempt"], 2, "expected 2nd attempt: {flaky_val}");
    assert_eq!(
        fx.metrics.hn_flaky_attempts.load(Ordering::SeqCst),
        2,
        "server should have seen exactly 2 attempts"
    );

    // 4b. Long rate-limit 403 (X-RateLimit-Remaining: 0, X-RateLimit-Reset: now+1800) fails FAST
    let started = Instant::now();
    let rl_err = sandbox
        .execute("gh rate-limited")
        .expect_err("rate-limited must return structured error");
    let rl_elapsed = started.elapsed();
    assert!(
        rl_elapsed < Duration::from_secs(2),
        "long 403 rate limit must fail fast, took {rl_elapsed:?}"
    );
    let rl_val: JsonValue = serde_json::from_str(&rl_err.to_string()).expect("valid JSON");
    assert_eq!(rl_val["kind"], "rate_limited", "got: {rl_val}");
    assert_eq!(rl_val["upstream"], "gh", "got: {rl_val}");
    assert_eq!(rl_val["status"], 403, "got: {rl_val}");
    let reset_secs = rl_val["reset_in_secs"].as_u64().expect("reset_in_secs");
    assert!(
        (1700..=1810).contains(&reset_secs),
        "expected reset_in_secs near 1800, got {reset_secs} in {rl_val}"
    );
    assert!(
        rl_val["hint"].as_str().map(|s| !s.is_empty()).unwrap_or(false),
        "rate_limited missing hint: {rl_val}"
    );
    assert_eq!(
        fx.metrics.gh_rate_limit_hits.load(Ordering::SeqCst),
        1,
        "long rate limit must not retry"
    );

    // 4c. Per-host max_concurrency: 2 enforced across 8 parallel par-each calls
    let conc_out = sandbox
        .execute("1..8 | par-each { |i| hn work --id ($i | into string) } | length")
        .expect("concurrency execute");
    let conc_val: JsonValue = serde_json::from_str(&conc_out.json).expect("valid JSON");
    assert_eq!(conc_val, 8, "all 8 calls must succeed: {conc_val}");
    let peak = fx.metrics.hn_work_peak.load(Ordering::SeqCst);
    assert!(
        (1..=2).contains(&peak),
        "expected per-host peak in-flight <= 2, observed peak={peak}"
    );

    // 4d. Cross-host par-each across the 2 servers runs concurrently!
    let cross_out = sandbox
        .execute(
            r#"["hn", "gh"] | par-each { |s| if $s == "hn" { hn cross --id "1" } else { gh cross-work --id "1" } } | sort-by host"#,
        )
        .expect("cross-host par-each execute");
    let cross_val: JsonValue = serde_json::from_str(&cross_out.json).expect("valid JSON");
    assert_eq!(cross_val.as_array().map(Vec::len), Some(2), "got: {cross_val}");
    assert!(
        fx.metrics.cross_overlap_count.load(Ordering::SeqCst) > 0,
        "expected hn and gh calls to execute concurrently across hosts"
    );
}

#[test]
fn upgrade_5_nu_sharp_edges_hints() {
    let (registry, catalog) =
        ToolRegistry::load_with_sources(None, &[], true, Suite::Default).expect("load default");
    let sandbox = Sandbox::new(Arc::new(registry), catalog).expect("sandbox");

    // 5a. Empty-list [] | math sum -> runtime_error with help hinting is-empty / append 0
    let sum_err = sandbox
        .execute("[] | math sum")
        .expect_err("empty math sum must error");
    let sum_val: JsonValue = serde_json::from_str(&sum_err.to_string()).expect("valid JSON");
    assert_eq!(sum_val["kind"], "runtime_error", "got: {sum_val}");
    let sum_help = sum_val["help"].as_str().unwrap_or_default();
    assert!(
        sum_help.contains("is-empty") && sum_help.contains("append 0"),
        "expected help hinting is-empty & append 0, got: {sum_val}"
    );

    // 5b. Missing-field cell path -> runtime_error with help hinting $row.field? | default 0
    let col_err = sandbox
        .execute("[{a: 1}] | each { |row| $row.missing_field }")
        .expect_err("missing field must error");
    let col_val: JsonValue = serde_json::from_str(&col_err.to_string()).expect("valid JSON");
    assert_eq!(col_val["kind"], "runtime_error", "got: {col_val}");
    let col_help = col_val["help"].as_str().unwrap_or_default();
    assert!(
        col_help.contains("$row.field?") && col_help.contains("default 0"),
        "expected help hinting optional access '$row.field? | default 0', got: {col_val}"
    );
}

#[test]
fn upgrade_6_execution_audit_library_and_cli() {
    let fx = LiveApiFixture::new("u6");
    let sandbox = fx.sandbox();

    // 6a. Library ExecOutcome.audit across par-each multi-host calls
    let script = r#"
        let results = ([
            { kind: "hn", q: "rust" }
            { kind: "gh", owner: "rust-lang", repo: "rust" }
            { kind: "gh", owner: "nushell", repo: "nushell" }
        ] | par-each { |item|
            if $item.kind == "hn" {
                hn search --query $item.q --hits-per-page 2
            } else {
                gh get-repo --owner $item.owner --repo $item.repo
            }
        })
        { count: ($results | length) }
    "#;

    let outcome = sandbox
        .execute_with_options(script, ExecOptions::default())
        .expect("execute with audit");
    assert_eq!(outcome.value["count"], 3, "got: {}", outcome.json);
    assert_eq!(
        outcome.audit.upstream_calls, 3,
        "expected 3 upstream calls in audit: {:?}",
        outcome.audit
    );
    assert!(
        outcome.audit.hosts.contains(&fx.hn_server.host),
        "expected hn host {} in {:?}",
        fx.hn_server.host,
        outcome.audit.hosts
    );
    assert!(
        outcome.audit.hosts.contains(&fx.gh_server.host),
        "expected gh host {} in {:?}",
        fx.gh_server.host,
        outcome.audit.hosts
    );
    assert!(
        outcome.audit.response_bytes > 0,
        "expected response_bytes > 0: {:?}",
        outcome.audit
    );
    assert_eq!(
        outcome.audit.output_bytes,
        outcome.json.len(),
        "output_bytes should match json len: {:?}",
        outcome.audit
    );
    assert_eq!(
        outcome.audit.elapsed_ms, outcome.elapsed_ms,
        "audit elapsed_ms should match outcome elapsed_ms"
    );

    // 6b. CLI nucage exec --audit: stdout stays pure JSON, stderr has valid JSON audit
    let upstreams_str = fx.upstreams_path.to_string_lossy().into_owned();
    let (ok, stdout, stderr) = run_cli(&[
        "exec",
        "--upstreams",
        &upstreams_str,
        "--audit",
        "--script",
        script,
    ]);
    assert!(ok, "CLI --audit failed: stderr={stderr}");

    // stdout MUST be pure JSON (not mixed with audit output!)
    let stdout_val: JsonValue =
        serde_json::from_str(stdout.trim()).expect("stdout must stay pure JSON");
    assert_eq!(stdout_val["count"], 3, "stdout: {stdout}");

    // stderr MUST contain the compact JSON audit line
    let audit_line = stderr
        .lines()
        .rev()
        .find(|l| l.trim_start().starts_with('{'))
        .expect("expected JSON audit line on stderr");
    let audit_val: JsonValue =
        serde_json::from_str(audit_line).expect("stderr audit line must be valid JSON");
    assert_eq!(audit_val["upstream_calls"], 3, "audit: {audit_val}");
    let hosts = audit_val["hosts"].as_array().expect("hosts array");
    assert!(
        hosts.iter().any(|h| h == fx.hn_server.host.as_str()),
        "missing hn host in CLI audit: {audit_val}"
    );
    assert!(
        hosts.iter().any(|h| h == fx.gh_server.host.as_str()),
        "missing gh host in CLI audit: {audit_val}"
    );
    assert!(
        audit_val["response_bytes"].as_u64().unwrap_or(0) > 0,
        "response_bytes must be > 0: {audit_val}"
    );
    assert_eq!(
        audit_val["output_bytes"].as_u64().unwrap_or(0) as usize,
        stdout.trim().len(),
        "output_bytes must match stdout JSON byte len: {audit_val}"
    );
    assert!(
        audit_val["elapsed_ms"].is_u64(),
        "elapsed_ms must be present: {audit_val}"
    );
}
