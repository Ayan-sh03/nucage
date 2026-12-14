use crate::data::{Catalog, ToolDef, ToolRegistry};
use crate::value::{find_value_error, json_to_nu, nu_to_json};
use anyhow::{anyhow, Result};
use nu_engine::{eval_block, CallExt};
use nu_parser::{lex, parse, TokenContents};
use nu_protocol::ast::{
    Block, Expr, Expression, MatchPattern, Pattern, PipelineRedirection, RecordItem,
    RedirectionTarget,
};
use nu_protocol::debugger::WithoutDebug;
use nu_protocol::engine::{Call, Command, EngineState, Stack, StateWorkingSet};
use nu_protocol::{
    BlockId, Category, IntoPipelineData, ParseError, PipelineData, ShellError, Signals, Signature,
    Span, SyntaxShape, Type, Value,
};
use serde_json::{Map, Value as JsonValue};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub const TIMEOUT: Duration = Duration::from_secs(10);
pub const MAX_OUTPUT_BYTES: usize = 32 * 1024;
const MAX_IDLE_WORKERS: usize = 4;

/// A tool from the upstream catalog, registered as a typed Nushell command.
#[derive(Clone)]
struct ApiCommand {
    def: ToolDef,
    registry: Arc<ToolRegistry>,
}

impl Command for ApiCommand {
    fn name(&self) -> &str {
        &self.def.command
    }

    fn signature(&self) -> Signature {
        let mut sig = Signature::build(self.def.command.clone())
            .description(self.def.description.clone())
            .category(Category::Experimental);
        for p in &self.def.params {
            let shape = match p.kind.as_str() {
                "int" | "integer" => SyntaxShape::Int,
                "float" | "number" => SyntaxShape::Number,
                "bool" | "boolean" => SyntaxShape::Boolean,
                "any" => SyntaxShape::Any,
                _ => SyntaxShape::String,
            };
            sig = sig.named(p.name.clone(), shape, p.desc.clone(), None);
        }
        sig.input_output_type(Type::Nothing, Type::Any)
    }

    fn description(&self) -> &str {
        &self.def.description
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        _input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let mut args = Map::new();
        for p in &self.def.params {
            let found = match p.kind.as_str() {
                "int" | "integer" => call
                    .get_flag::<i64>(engine_state, stack, &p.name)
                    .map_err(to_shell_err)?
                    .map(JsonValue::from),
                "float" | "number" => call
                    .get_flag::<f64>(engine_state, stack, &p.name)
                    .map_err(to_shell_err)?
                    .and_then(|n| serde_json::Number::from_f64(n))
                    .map(JsonValue::Number),
                "bool" | "boolean" => call
                    .get_flag::<bool>(engine_state, stack, &p.name)
                    .map_err(to_shell_err)?
                    .map(JsonValue::Bool),
                "any" => {
                    let value = call
                        .get_flag::<Value>(engine_state, stack, &p.name)
                        .map_err(to_shell_err)?;
                    match value {
                        Some(value) => {
                            Some(nu_to_json(&value).map_err(|e| ShellError::GenericError {
                                error: "cannot convert argument".into(),
                                msg: e,
                                span: Some(call.head),
                                help: None,
                                inner: vec![],
                            })?)
                        }
                        None => None,
                    }
                }
                _ => call
                    .get_flag::<String>(engine_state, stack, &p.name)
                    .map_err(to_shell_err)?
                    .map(JsonValue::String),
            };
            if let Some(v) = found {
                args.insert(p.argument_name().to_string(), v);
            } else if p.required {
                return Err(ShellError::GenericError {
                    error: format!("missing required flag --{}", p.name),
                    msg: format!("{} requires --{}", self.def.command, p.name),
                    span: Some(call.head),
                    help: None,
                    inner: vec![],
                });
            }
        }

        let result =
            self.registry
                .call(&self.def.op, &args)
                .map_err(|e| ShellError::GenericError {
                    error: format!("{} failed", self.def.command),
                    msg: e,
                    span: Some(call.head),
                    help: None,
                    inner: vec![],
                })?;

        Ok(json_to_nu(&result, call.head).into_pipeline_data())
    }
}

fn to_shell_err(e: ShellError) -> ShellError {
    e
}

#[derive(Debug)]
pub struct ExecOutcome {
    pub value: JsonValue,
    pub json: String,
    pub truncated: bool,
    pub elapsed_ms: u128,
}

enum EvalError {
    Shell(ShellError),
    Serialize(String),
}

type EvalJob = (
    EngineState,
    Arc<Block>,
    Span,
    mpsc::Sender<Result<JsonValue, EvalError>>,
);

struct EvalWorker {
    tx: mpsc::Sender<EvalJob>,
}

impl EvalWorker {
    fn spawn() -> Self {
        let (tx, rx) = mpsc::channel::<EvalJob>();
        thread::spawn(move || {
            while let Ok((engine_state, block, span, reply_tx)) = rx.recv() {
                let mut stack = Stack::new();
                let res = eval_block::<WithoutDebug>(
                    &engine_state,
                    &mut stack,
                    &block,
                    PipelineData::empty(),
                )
                .and_then(|data| data.body.into_value(span))
                .map_err(EvalError::Shell)
                .and_then(|v| {
                    if let Some(err) = find_value_error(&v) {
                        return Err(EvalError::Shell(err.clone()));
                    }
                    nu_to_json(&v).map_err(EvalError::Serialize)
                });
                let _ = reply_tx.send(res);
            }
        });
        Self { tx }
    }
}

pub struct Sandbox {
    engine_state: EngineState,
    registry: Arc<ToolRegistry>,
    catalog: Catalog,
    exec_count: AtomicU64,
    workers: Mutex<Vec<EvalWorker>>,
}

impl Sandbox {
    pub fn new(registry: Arc<ToolRegistry>, catalog: Catalog) -> Result<Self> {
        // Build from a bare EngineState instead of `nu_cmd_lang::create_default_context()`
        // so file-loading and module/overlay/extern declarations (`use`, `module`,
        // `overlay*`, `export*`, `extern`, `source`, `source-env`, `hide-env`, `scope*`)
        // never exist in the engine at all.
        let mut engine_state = EngineState::new();
        let mut config = nu_protocol::Config::default();
        config.use_ansi_coloring = nu_protocol::UseAnsiColoring::False;
        engine_state.config = Arc::new(config);

        let delta = {
            let mut working_set = StateWorkingSet::new(&engine_state);

            macro_rules! bind {
                ( $( $command:expr ),* $(,)? ) => {
                    $( working_set.add_decl(Box::new($command)); )*
                };
            }

            // Pure core language constructs only (no `use`, `module`, `overlay*`,
            // `export*`, `extern`, `hide-env`, or `scope*`).
            bind! {
                nu_cmd_lang::Alias,
                nu_cmd_lang::Break,
                nu_cmd_lang::Collect,
                nu_cmd_lang::Const,
                nu_cmd_lang::Continue,
                nu_cmd_lang::Def,
                nu_cmd_lang::Describe,
                nu_cmd_lang::Do,
                nu_cmd_lang::Echo,
                nu_cmd_lang::Error,
                nu_cmd_lang::ErrorMake,
                nu_cmd_lang::For,
                nu_cmd_lang::Hide,
                nu_cmd_lang::If,
                nu_cmd_lang::Ignore,
                nu_cmd_lang::Let,
                nu_cmd_lang::Loop,
                nu_cmd_lang::Match,
                nu_cmd_lang::Mut,
                nu_cmd_lang::Return,
                nu_cmd_lang::Try,
                nu_cmd_lang::Version,
                nu_cmd_lang::While,
            };

            // Explicit, audited allowlist of pure data commands. No filesystem,
            // process, network, or plugin commands ever enter the engine.
            // Note: `ToJson` is intentionally omitted so agents return structured
            // Nushell values directly instead of double-encoding JSON strings.
            bind! {
                // Filters & tables
                nu_command::All,
                nu_command::Any,
                nu_command::Append,
                nu_command::Columns,
                nu_command::Compact,
                nu_command::Default,
                nu_command::Drop,
                nu_command::Each,
                nu_command::Enumerate,
                nu_command::Find,
                nu_command::First,
                nu_command::Flatten,
                nu_command::Get,
                nu_command::GroupBy,
                nu_command::Insert,
                nu_command::IsEmpty,
                nu_command::IsNotEmpty,
                nu_command::Items,
                nu_command::Join,
                nu_command::Last,
                nu_command::Length,
                nu_command::Merge,
                nu_command::ParEach,
                nu_command::Prepend,
                nu_command::Reduce,
                nu_command::Reject,
                nu_command::Rename,
                nu_command::Reverse,
                nu_command::Select,
                nu_command::Skip,
                nu_command::Slice,
                nu_command::Sort,
                nu_command::SortBy,
                nu_command::Take,
                nu_command::Transpose,
                nu_command::Uniq,
                nu_command::UniqBy,
                nu_command::Update,
                nu_command::Upsert,
                nu_command::Values,
                nu_command::Where,
                nu_command::Zip,
                // Formats (decode only; output is auto-serialized to JSON)
                nu_command::FromJson,
                // Math
                nu_command::MathAvg,
                nu_command::MathMax,
                nu_command::MathMedian,
                nu_command::MathMin,
                nu_command::MathRound,
                nu_command::MathSum,
                // Strings
                nu_command::Parse,
                nu_command::SplitRow,
                nu_command::StrContains,
                nu_command::StrDowncase,
                nu_command::StrEndswith,
                nu_command::StrJoin,
                nu_command::StrLength,
                nu_command::StrReplace,
                nu_command::StrStartsWith,
                nu_command::StrSubstring,
                nu_command::StrTrim,
                nu_command::StrUpcase,
                // Conversions
                nu_command::IntoDatetime,
                nu_command::IntoFloat,
                nu_command::IntoInt,
                nu_command::IntoString,
            };

            for def in &catalog.tools {
                working_set.add_decl(Box::new(ApiCommand {
                    def: def.clone(),
                    registry: registry.clone(),
                }));
            }

            working_set.render()
        };

        engine_state
            .merge_delta(delta)
            .map_err(|e| anyhow!("building engine: {e:?}"))?;

        Ok(Self {
            engine_state,
            registry,
            catalog,
            exec_count: AtomicU64::new(0),
            workers: Mutex::new(Vec::new()),
        })
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn registry(&self) -> &Arc<ToolRegistry> {
        &self.registry
    }

    pub fn execute(&self, script: &str) -> Result<ExecOutcome> {
        self.exec_count.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        tracing::info!(script_bytes = script.len(), "execute_nu start");
        let result = self.execute_inner(script);
        match &result {
            Ok(out) => tracing::info!(
                elapsed_ms = started.elapsed().as_millis() as u64,
                output_bytes = out.json.len(),
                truncated = out.truncated,
                "execute_nu ok"
            ),
            Err(e) => tracing::warn!(
                elapsed_ms = started.elapsed().as_millis() as u64,
                error = %e,
                "execute_nu error"
            ),
        }
        result
    }

    fn acquire_worker(&self) -> EvalWorker {
        if let Ok(mut pool) = self.workers.lock() {
            if let Some(worker) = pool.pop() {
                return worker;
            }
        }
        EvalWorker::spawn()
    }

    fn release_worker(&self, worker: EvalWorker) {
        if let Ok(mut pool) = self.workers.lock() {
            if pool.len() < MAX_IDLE_WORKERS {
                pool.push(worker);
            }
        }
    }

    fn execute_inner(&self, script: &str) -> Result<ExecOutcome> {
        let started = Instant::now();

        if let Some(hit) = blocked_source(script) {
            return Err(error_payload(
                "sandbox_error",
                format!(
                    "sandbox: blocked construct `{hit}` (no file, process or network access)"
                ),
            ));
        }

        let mut working_set = StateWorkingSet::new(&self.engine_state);
        let block = parse(
            &mut working_set,
            Some("execute_nu"),
            script.as_bytes(),
            false,
        );

        if !working_set.parse_errors.is_empty() {
            if let Some(hit) = blocked_parse_error(&working_set.parse_errors) {
                return Err(error_payload(
                    "sandbox_error",
                    format!(
                        "sandbox: blocked construct `{hit}` (no file, process or network access)"
                    ),
                ));
            }
            return Err(parse_error_payload(&working_set.parse_errors, script));
        }

        if let Some(violation) = find_sandbox_violation(&block, &working_set) {
            let message = match violation {
                SandboxViolation::ExternalCall {
                    token,
                    explicit_external,
                } => {
                    let token = token.trim();
                    if explicit_external || token.starts_with('^') {
                        format!(
                            "sandbox: blocked external call '{token}'. OS commands are not available."
                        )
                    } else {
                        format!(
                            "sandbox: blocked external call '{token}'. If this is a string literal (such as a repo name), quote it: \"{token}\"."
                        )
                    }
                }
                SandboxViolation::BlockedConstruct(name) => {
                    format!(
                        "sandbox: blocked construct `{name}` (no file, process or network access)"
                    )
                }
            };
            return Err(error_payload("sandbox_error", message));
        }

        let delta = working_set.render();
        let mut engine_state = self.engine_state.clone();
        engine_state
            .merge_delta(delta)
            .map_err(|e| error_payload("internal_error", format!("compiling script: {e:?}")))?;

        let interrupt = Arc::new(AtomicBool::new(false));
        engine_state.set_signals(Signals::new(interrupt.clone()));

        let span = block.span.unwrap_or(Span::unknown());
        let (reply_tx, reply_rx) = mpsc::channel();
        let worker = self.acquire_worker();
        if worker.tx.send((engine_state, block, span, reply_tx)).is_err() {
            return Err(error_payload(
                "internal_error",
                "execution worker channel closed".into(),
            ));
        }

        let result = match reply_rx.recv_timeout(TIMEOUT) {
            Ok(v) => {
                self.release_worker(worker);
                v
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                // Signal the Nu IR evaluator to stop immediately so the worker
                // thread exits cleanly instead of burning CPU forever.
                interrupt.store(true, Ordering::Relaxed);
                drop(worker);
                return Err(error_payload(
                    "timeout",
                    format!("timeout: script exceeded {}s", TIMEOUT.as_secs()),
                ));
            }
            Err(e) => {
                drop(worker);
                return Err(error_payload(
                    "internal_error",
                    format!("execution channel error: {e}"),
                ));
            }
        };

        let value = match result {
            Ok(v) => v,
            Err(EvalError::Shell(ShellError::Interrupted { .. })) => {
                return Err(error_payload(
                    "timeout",
                    format!("timeout: script exceeded {}s", TIMEOUT.as_secs()),
                ));
            }
            Err(EvalError::Shell(err)) => return Err(shell_error_payload(&err, script)),
            Err(EvalError::Serialize(msg)) => {
                return Err(error_payload("runtime_error", format!("serialize: {msg}")));
            }
        };

        let raw_json = serde_json::to_string(&value)?;
        let (json, truncated) = if raw_json.len() > MAX_OUTPUT_BYTES {
            (truncate_json_output(&raw_json, MAX_OUTPUT_BYTES), true)
        } else {
            (raw_json, false)
        };

        Ok(ExecOutcome {
            value,
            json,
            truncated,
            elapsed_ms: started.elapsed().as_millis(),
        })
    }
}

fn error_payload(kind: &str, message: String) -> anyhow::Error {
    anyhow!(
        "{}",
        serde_json::json!({
            "kind": kind,
            "message": message,
        })
    )
}

fn diagnostic_to_json(diag: &dyn miette::Diagnostic, script: &str) -> JsonValue {
    let labels: Vec<JsonValue> = diag
        .labels()
        .map(|labels| {
            labels
                .map(|label| {
                    let offset = label.offset();
                    let len = label.len();
                    let snippet = offset
                        .checked_add(len)
                        .filter(|&end| {
                            len > 0
                                && end <= script.len()
                                && script.is_char_boundary(offset)
                                && script.is_char_boundary(end)
                        })
                        .map(|end| &script[offset..end]);
                    let mut obj = Map::new();
                    obj.insert("offset".into(), JsonValue::from(offset));
                    obj.insert("len".into(), JsonValue::from(len));
                    obj.insert(
                        "label".into(),
                        label
                            .label()
                            .map(|l| JsonValue::String(l.to_string()))
                            .unwrap_or(JsonValue::Null),
                    );
                    if let Some(s) = snippet {
                        obj.insert("snippet".into(), JsonValue::String(s.to_string()));
                    }
                    JsonValue::Object(obj)
                })
                .collect()
        })
        .unwrap_or_default();

    let related: Vec<JsonValue> = diag
        .related()
        .map(|rel| rel.map(|d| diagnostic_to_json(d, script)).collect())
        .unwrap_or_default();

    let mut obj = Map::new();
    obj.insert("message".into(), JsonValue::String(diag.to_string()));
    obj.insert(
        "code".into(),
        diag.code()
            .map(|c| JsonValue::String(c.to_string()))
            .unwrap_or(JsonValue::Null),
    );
    obj.insert(
        "help".into(),
        diag.help()
            .map(|h| JsonValue::String(h.to_string()))
            .unwrap_or(JsonValue::Null),
    );
    obj.insert("labels".into(), JsonValue::Array(labels));
    if !related.is_empty() {
        obj.insert("related".into(), JsonValue::Array(related));
    }
    JsonValue::Object(obj)
}

fn parse_error_payload(errors: &[ParseError], script: &str) -> anyhow::Error {
    let errors: Vec<JsonValue> = errors
        .iter()
        .map(|error| diagnostic_to_json(error, script))
        .collect();

    anyhow!(
        "{}",
        serde_json::json!({
            "kind": "parse_error",
            "errors": errors,
        })
    )
}

fn shell_error_payload(error: &ShellError, script: &str) -> anyhow::Error {
    let mut payload = match diagnostic_to_json(error, script) {
        JsonValue::Object(map) => map,
        _ => Map::new(),
    };
    payload.insert("kind".into(), JsonValue::String("runtime_error".into()));
    anyhow!("{}", JsonValue::Object(payload))
}

/// Truncate an oversized JSON string on a valid UTF-8 char boundary and wrap it
/// in a valid compact JSON object whose total serialized size fits within `max_bytes`.
fn truncate_json_output(raw_json: &str, max_bytes: usize) -> String {
    const HINT: &str = "Output exceeded 32 KiB. Filter with where/select/first.";
    let total_bytes = raw_json.len();

    // Compute exact wrapper overhead with an empty preview and worst-case shown_bytes digits.
    let skeleton = serde_json::json!({
        "truncated": true,
        "total_bytes": total_bytes,
        "shown_bytes": max_bytes,
        "hint": HINT,
        "preview": "",
    });
    let overhead = serde_json::to_string(&skeleton)
        .map(|s| s.len())
        .unwrap_or(160);
    let escaped_budget = max_bytes.saturating_sub(overhead);

    // Advance on whole UTF-8 chars so we never split mid-codepoint and never exceed max_bytes
    // once serde_json escapes quotes/backslashes/control chars inside `preview`.
    let mut cut_byte = 0usize;
    let mut escaped_len = 0usize;
    for (idx, ch) in raw_json.char_indices() {
        let ch_escaped = match ch {
            '"' | '\\' | '\x08' | '\x0c' | '\n' | '\r' | '\t' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        };
        if escaped_len + ch_escaped > escaped_budget {
            break;
        }
        escaped_len += ch_escaped;
        cut_byte = idx + ch.len_utf8();
    }

    let preview = &raw_json[..cut_byte];
    let wrapper = serde_json::json!({
        "truncated": true,
        "total_bytes": total_bytes,
        "shown_bytes": preview.len(),
        "hint": HINT,
        "preview": preview,
    });
    serde_json::to_string(&wrapper).unwrap_or_else(|_| {
        format!(
            "{{\"truncated\":true,\"total_bytes\":{total_bytes},\"shown_bytes\":0,\"hint\":\"{HINT}\",\"preview\":\"\"}}"
        )
    })
}

/// Reject file-loading, module/overlay, and file-redirection constructs using
/// Nushell's own lexer recursively across `;`, `|`, `\n`, `=`, `(...)`, `{...}`,
/// `[...]`, and interpolated strings.
fn blocked_source(script: &str) -> Option<&'static str> {
    check_blocked_bytes(script.as_bytes(), true)
}

fn check_blocked_bytes(bytes: &[u8], check_command_heads: bool) -> Option<&'static str> {
    let (tokens, _) = lex(bytes, 0, &[], &[], true);
    let mut at_head = check_command_heads;

    for (idx, token) in tokens.iter().enumerate() {
        match token.contents {
            TokenContents::OutGreaterThan
            | TokenContents::OutGreaterGreaterThan
            | TokenContents::ErrGreaterThan
            | TokenContents::ErrGreaterGreaterThan
            | TokenContents::OutErrGreaterThan
            | TokenContents::OutErrGreaterGreaterThan => {
                return Some("file redirection");
            }
            TokenContents::Pipe
            | TokenContents::PipePipe
            | TokenContents::Semicolon
            | TokenContents::Eol
            | TokenContents::ErrGreaterPipe
            | TokenContents::OutErrGreaterPipe
            | TokenContents::AssignmentOperator => {
                at_head = check_command_heads;
            }
            TokenContents::Comment => {}
            TokenContents::Item => {
                let raw = bytes.get(token.span.start..token.span.end)?;
                if at_head {
                    let next_item = tokens[idx + 1..]
                        .iter()
                        .find(|t| t.contents != TokenContents::Comment)
                        .filter(|t| t.contents == TokenContents::Item)
                        .and_then(|t| bytes.get(t.span.start..t.span.end));

                    // Do not flag record keys like `{ use : 1 }`.
                    let is_record_key = next_item == Some(b":");
                    if !is_record_key {
                        if let Some(hit) = match_blocked_head(raw, next_item) {
                            return Some(hit);
                        }
                    }
                    at_head = false;
                }

                if let Some(hit) = check_nested_delimiters(raw) {
                    return Some(hit);
                }
            }
        }
    }

    None
}

fn match_blocked_head(head: &[u8], next: Option<&[u8]>) -> Option<&'static str> {
    match head {
        b"source" => Some("source"),
        b"source-env" => Some("source-env"),
        b"use" => Some("use"),
        b"module" => Some("module"),
        b"extern" => Some("extern"),
        b"export-env" => Some("export-env"),
        b"export" => match next {
            Some(b"use") => Some("export use"),
            Some(b"module") => Some("export module"),
            Some(b"extern") => Some("export extern"),
            _ => Some("export"),
        },
        b"overlay" => match next {
            Some(b"use") => Some("overlay use"),
            _ => Some("overlay"),
        },
        b"plugin" if next == Some(b"use") => Some("plugin use"),
        b"open" => Some("open"),
        b"save" => Some("save"),
        b"cd" => Some("cd"),
        _ => None,
    }
}

fn check_nested_delimiters(raw: &[u8]) -> Option<&'static str> {
    if raw.len() >= 2 && raw.starts_with(b"(") && raw.ends_with(b")") {
        return check_blocked_bytes(&raw[1..raw.len() - 1], true);
    }

    if raw.len() >= 2 && raw.starts_with(b"{") && raw.ends_with(b"}") {
        let inner = trim_ascii_bytes(&raw[1..raw.len() - 1]);
        let is_closure = inner.starts_with(b"|");
        let body = strip_closure_params(inner);
        let is_record = !is_closure && looks_like_record(body);
        return check_blocked_bytes(body, !is_record);
    }

    if raw.len() >= 2 && raw.starts_with(b"[") && raw.ends_with(b"]") {
        // Inside list literals, barewords like `[open closed]` are strings, not commands.
        // Only scan nested `( ... )`, `{ ... }`, `[ ... ]`, and interpolated strings.
        return check_blocked_bytes(&raw[1..raw.len() - 1], false);
    }

    if raw.len() >= 3 && (raw.starts_with(b"$\"") || raw.starts_with(b"$'")) {
        let quote = raw[1];
        let inner = &raw[2..raw.len().saturating_sub(1)];
        return check_string_interpolation(inner, quote == b'"');
    }

    None
}

fn trim_ascii_bytes(mut bytes: &[u8]) -> &[u8] {
    while let Some(&b) = bytes.first() {
        if b.is_ascii_whitespace() {
            bytes = &bytes[1..];
        } else {
            break;
        }
    }
    while let Some(&b) = bytes.last() {
        if b.is_ascii_whitespace() {
            bytes = &bytes[..bytes.len() - 1];
        } else {
            break;
        }
    }
    bytes
}

fn strip_closure_params(inner: &[u8]) -> &[u8] {
    if !inner.starts_with(b"|") {
        return inner;
    }
    let mut i = 1;
    let mut in_quote: Option<u8> = None;
    while i < inner.len() {
        let b = inner[i];
        if let Some(q) = in_quote {
            if b == b'\\' && q == b'"' {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
        } else if b == b'"' || b == b'\'' {
            in_quote = Some(b);
        } else if b == b'|' {
            return &inner[i + 1..];
        }
        i += 1;
    }
    inner
}

fn looks_like_record(body: &[u8]) -> bool {
    let (tokens, _) = lex(body, 0, &[], &[], true);
    if tokens.iter().any(|t| {
        matches!(
            t.contents,
            TokenContents::Semicolon | TokenContents::Pipe | TokenContents::PipePipe
        )
    }) {
        return false;
    }
    let mut items = tokens
        .iter()
        .filter(|t| t.contents == TokenContents::Item)
        .filter_map(|t| body.get(t.span.start..t.span.end));
    let Some(first) = items.next() else {
        return false;
    };
    if first.ends_with(b":") {
        return true;
    }
    items.next() == Some(b":")
}

fn check_string_interpolation(inner: &[u8], supports_escape: bool) -> Option<&'static str> {
    let mut i = 0;
    while i < inner.len() {
        let b = inner[i];
        if supports_escape && b == b'\\' {
            i += 2;
            continue;
        }
        if b == b'(' {
            let start = i + 1;
            let mut depth = 1usize;
            let mut quote: Option<u8> = None;
            i += 1;
            while i < inner.len() && depth > 0 {
                let c = inner[i];
                if let Some(q) = quote {
                    if c == b'\\' && q == b'"' {
                        i += 2;
                        continue;
                    }
                    if c == q {
                        quote = None;
                    }
                } else if c == b'"' || c == b'\'' {
                    quote = Some(c);
                } else if c == b'(' {
                    depth += 1;
                } else if c == b')' {
                    depth -= 1;
                    if depth == 0 {
                        if let Some(hit) = check_blocked_bytes(&inner[start..i], true) {
                            return Some(hit);
                        }
                        break;
                    }
                }
                i += 1;
            }
        }
        i += 1;
    }
    None
}

fn blocked_parse_error(errors: &[ParseError]) -> Option<&'static str> {
    for err in errors {
        if let ParseError::UnknownState(msg, _) = err {
            if msg.contains("source statement unparsable") {
                return Some("source");
            }
            for kw in [
                "use",
                "source-env",
                "source",
                "module",
                "export-env",
                "export",
                "extern",
            ] {
                if msg.contains(&format!("'{kw}'")) || msg.contains(&format!("'{kw} ")) {
                    return Some(kw);
                }
            }
        }
    }
    None
}

enum SandboxViolation {
    ExternalCall {
        token: String,
        explicit_external: bool,
    },
    BlockedConstruct(&'static str),
}

fn find_sandbox_violation(block: &Block, ws: &StateWorkingSet) -> Option<SandboxViolation> {
    let mut visited = HashSet::new();
    if let Some(v) = find_violation_in_block(block, ws, &mut visited) {
        return Some(v);
    }
    // Also inspect every block compiled into this script's delta (e.g. `def` bodies)
    // so nothing can hide inside a custom command definition.
    for delta_block in &ws.delta.blocks {
        if let Some(v) = find_violation_in_block(delta_block, ws, &mut visited) {
            return Some(v);
        }
    }
    None
}

fn find_violation_in_block_id(
    id: BlockId,
    ws: &StateWorkingSet,
    visited: &mut HashSet<BlockId>,
) -> Option<SandboxViolation> {
    if !visited.insert(id) {
        return None;
    }
    find_violation_in_block(ws.get_block(id), ws, visited)
}

fn find_violation_in_block(
    block: &Block,
    ws: &StateWorkingSet,
    visited: &mut HashSet<BlockId>,
) -> Option<SandboxViolation> {
    for pipeline in &block.pipelines {
        for element in &pipeline.elements {
            if let Some(redir) = &element.redirection {
                if redirection_touches_file(redir) {
                    return Some(SandboxViolation::BlockedConstruct("file redirection"));
                }
            }
            if let Some(v) = find_violation_in_expr(&element.expr, ws, visited) {
                return Some(v);
            }
        }
    }
    None
}

fn redirection_touches_file(redir: &PipelineRedirection) -> bool {
    match redir {
        PipelineRedirection::Single { target, .. } => matches!(target, RedirectionTarget::File { .. }),
        PipelineRedirection::Separate { out, err } => {
            matches!(out, RedirectionTarget::File { .. })
                || matches!(err, RedirectionTarget::File { .. })
        }
    }
}

fn find_violation_in_pattern(
    pat: &MatchPattern,
    ws: &StateWorkingSet,
    visited: &mut HashSet<BlockId>,
) -> Option<SandboxViolation> {
    if let Some(guard) = &pat.guard {
        if let Some(v) = find_violation_in_expr(guard, ws, visited) {
            return Some(v);
        }
    }
    match &pat.pattern {
        Pattern::Expression(e) => find_violation_in_expr(e, ws, visited),
        Pattern::Record(items) => items
            .iter()
            .find_map(|(_, p)| find_violation_in_pattern(p, ws, visited)),
        Pattern::List(items) | Pattern::Or(items) => items
            .iter()
            .find_map(|p| find_violation_in_pattern(p, ws, visited)),
        Pattern::Value(_)
        | Pattern::Variable(_)
        | Pattern::Rest(_)
        | Pattern::IgnoreRest
        | Pattern::IgnoreValue
        | Pattern::Garbage => None,
    }
}

fn find_violation_in_expr(
    expr: &Expression,
    ws: &StateWorkingSet,
    visited: &mut HashSet<BlockId>,
) -> Option<SandboxViolation> {
    match &expr.expr {
        Expr::ExternalCall(head, _) => {
            let token = String::from_utf8_lossy(ws.get_span_contents(head.span)).into_owned();
            let raw = String::from_utf8_lossy(ws.get_span_contents(expr.span));
            let explicit_external = raw.trim_start().starts_with('^');
            Some(SandboxViolation::ExternalCall {
                token,
                explicit_external,
            })
        }
        Expr::Call(call) => {
            for arg in &call.arguments {
                if let Some(arg_expr) = arg.expr() {
                    if let Some(v) = find_violation_in_expr(arg_expr, ws, visited) {
                        return Some(v);
                    }
                }
            }
            for info_expr in call.parser_info.values() {
                if let Some(v) = find_violation_in_expr(info_expr, ws, visited) {
                    return Some(v);
                }
            }
            None
        }
        Expr::Keyword(kw) => find_violation_in_expr(&kw.expr, ws, visited),
        Expr::Subexpression(id)
        | Expr::Block(id)
        | Expr::Closure(id)
        | Expr::RowCondition(id) => find_violation_in_block_id(*id, ws, visited),
        Expr::FullCellPath(f) => find_violation_in_expr(&f.head, ws, visited),
        Expr::BinaryOp(a, op, b) => find_violation_in_expr(a, ws, visited)
            .or_else(|| find_violation_in_expr(op, ws, visited))
            .or_else(|| find_violation_in_expr(b, ws, visited)),
        Expr::UnaryNot(e) | Expr::Collect(_, e) => find_violation_in_expr(e, ws, visited),
        Expr::Range(range) => range
            .from
            .as_ref()
            .and_then(|e| find_violation_in_expr(e, ws, visited))
            .or_else(|| {
                range
                    .next
                    .as_ref()
                    .and_then(|e| find_violation_in_expr(e, ws, visited))
            })
            .or_else(|| {
                range
                    .to
                    .as_ref()
                    .and_then(|e| find_violation_in_expr(e, ws, visited))
            }),
        Expr::List(items) => items
            .iter()
            .find_map(|i| find_violation_in_expr(i.expr(), ws, visited)),
        Expr::Table(table) => table
            .columns
            .iter()
            .find_map(|c| find_violation_in_expr(c, ws, visited))
            .or_else(|| {
                table.rows.iter().find_map(|row| {
                    row.iter()
                        .find_map(|cell| find_violation_in_expr(cell, ws, visited))
                })
            }),
        Expr::Record(items) => items.iter().find_map(|item| match item {
            RecordItem::Pair(k, v) => find_violation_in_expr(k, ws, visited)
                .or_else(|| find_violation_in_expr(v, ws, visited)),
            RecordItem::Spread(_, e) => find_violation_in_expr(e, ws, visited),
        }),
        Expr::StringInterpolation(es) | Expr::GlobInterpolation(es, _) => {
            es.iter().find_map(|e| find_violation_in_expr(e, ws, visited))
        }
        Expr::MatchBlock(arms) => arms.iter().find_map(|(pat, e)| {
            find_violation_in_pattern(pat, ws, visited)
                .or_else(|| find_violation_in_expr(e, ws, visited))
        }),
        Expr::AttributeBlock(ab) => ab
            .attributes
            .iter()
            .find_map(|a| find_violation_in_expr(&a.expr, ws, visited))
            .or_else(|| find_violation_in_expr(&ab.item, ws, visited)),
        Expr::ValueWithUnit(vu) => find_violation_in_expr(&vu.expr, ws, visited),
        Expr::ImportPattern(_) => Some(SandboxViolation::BlockedConstruct("use")),
        Expr::Overlay(_) => Some(SandboxViolation::BlockedConstruct("overlay")),
        Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::Binary(_)
        | Expr::Var(_)
        | Expr::VarDecl(_)
        | Expr::Operator(_)
        | Expr::DateTime(_)
        | Expr::Filepath(_, _)
        | Expr::Directory(_, _)
        | Expr::GlobPattern(_, _)
        | Expr::String(_)
        | Expr::RawString(_)
        | Expr::CellPath(_)
        | Expr::Signature(_)
        | Expr::Nothing
        | Expr::Garbage => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::{Catalog, ToolRegistry};

    fn sandbox() -> Sandbox {
        let registry = Arc::new(ToolRegistry::load(ToolRegistry::default_path()).unwrap());
        let catalog = Catalog::load(Catalog::default_path()).unwrap();
        Sandbox::new(registry, catalog).unwrap()
    }

    #[test]
    fn valid_pipeline_runs() {
        let out = sandbox()
            .execute("github list-prs --repo acme/api --state open | length")
            .unwrap();
        assert!(out.value.as_i64().unwrap() > 0);
    }

    #[test]
    fn external_command_is_blocked() {
        let err = sandbox().execute("^ls").unwrap_err().to_string();
        assert!(err.contains("blocked external call"), "{err}");
        assert!(err.contains("'ls'"), "{err}");
    }

    #[test]
    fn nested_external_calls_are_blocked() {
        let err = sandbox()
            .execute("[1] | each {|_| acme/api}")
            .unwrap_err()
            .to_string();
        let payload: JsonValue = serde_json::from_str(&err).unwrap();
        assert_eq!(payload["kind"], "sandbox_error");
        assert!(err.contains("blocked external call 'acme/api'"), "{err}");
        assert!(err.contains("quote it: \"acme/api\""), "{err}");

        let err2 = sandbox().execute("if true { ^ls }").unwrap_err().to_string();
        let payload2: JsonValue = serde_json::from_str(&err2).unwrap();
        assert_eq!(payload2["kind"], "sandbox_error");
        assert!(err2.contains("blocked external call 'ls'"), "{err2}");
    }

    #[test]
    fn unquoted_string_names_the_offending_token() {
        let err = sandbox().execute("acme/api").unwrap_err().to_string();
        assert!(err.contains("blocked external call 'acme/api'"), "{err}");
        assert!(err.contains("quote it: \"acme/api\""), "{err}");
    }

    #[test]
    fn parse_errors_are_structured() {
        let err = sandbox()
            .execute("github list-prs --bogus")
            .unwrap_err()
            .to_string();
        let payload: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert_eq!(payload["kind"], "parse_error");
        assert_eq!(payload["errors"][0]["code"], "nu::parser::unknown_flag");
    }

    #[test]
    fn runtime_shell_errors_are_structured() {
        let err = sandbox()
            .execute("[{a: 1}, {a: 2}] | sort-by foo")
            .unwrap_err()
            .to_string();
        let payload: JsonValue = serde_json::from_str(&err).unwrap();
        assert_eq!(payload["kind"], "runtime_error");
        assert_eq!(payload["code"], "nu::shell::column_not_found");
        assert!(payload["message"].is_string(), "{err}");
        assert!(payload["labels"].is_array(), "{err}");
    }

    #[test]
    fn file_loading_constructs_are_blocked() {
        for script in [
            "1; use /etc/passwd *",
            "1; source Cargo.toml",
            "source-env /etc/hostname",
            "overlay use /etc/hostname",
            "export use /etc/hostname",
            "if true { use /etc/passwd * }",
            "\"hi\" o> /tmp/nucage_should_not_exist",
        ] {
            let err = sandbox().execute(script).unwrap_err().to_string();
            let payload: JsonValue = serde_json::from_str(&err).unwrap();
            assert_eq!(payload["kind"], "sandbox_error", "{script} => {err}");
        }
    }

    #[test]
    fn utf8_truncation_returns_valid_json() {
        let sb = sandbox();
        for pad in ["", "a", "ab", "abc"] {
            let script = format!("[\"{pad}\"] | append (0..5000 | each {{|_| \"🔥🔥🔥🔥\"}})");
            let out = sb.execute(&script).unwrap();
            assert!(out.truncated);
            assert!(out.json.len() <= MAX_OUTPUT_BYTES);
            let parsed: JsonValue = serde_json::from_str(&out.json).unwrap();
            assert_eq!(parsed["truncated"], true);
            assert!(parsed["total_bytes"].as_u64().unwrap() > MAX_OUTPUT_BYTES as u64);
            assert_eq!(
                parsed["shown_bytes"].as_u64().unwrap(),
                parsed["preview"].as_str().unwrap().len() as u64
            );
        }
    }

    #[test]
    fn allowlist_has_no_filesystem_or_network_commands() {
        let sandbox = sandbox();
        for (name, id) in sandbox.engine_state.get_decls_sorted(false) {
            let category = sandbox.engine_state.get_decl(id).signature().category();
            assert!(
                !matches!(
                    category,
                    Category::FileSystem
                        | Category::Network
                        | Category::Platform
                        | Category::Shells
                        | Category::Plugin
                ),
                "unsafe command `{}` has category {:?}",
                String::from_utf8_lossy(&name),
                category
            );
        }
    }

    #[test]
    fn added_pure_commands_run() {
        let cases = [
            ("[1 2 3] | math sum", "6"),
            ("\"ABC\" | str downcase", "\"abc\""),
            ("\"a,b\" | split row \",\" | length", "2"),
            ("\"42\" | into int", "42"),
            ("[\"a\" \"b\" \"c\"] | str join \"-\"", "\"a-b-c\""),
            ("[1 2 3 4] | reduce {|it, acc| $acc + $it }", "10"),
            ("[1 2 3] | any {|x| $x > 2 }", "true"),
            ("[1 2 3] | all {|x| $x > 0 }", "true"),
            ("[1 2 3 4] | skip 1 | take 2", "[2,3]"),
            ("[] | is-empty", "true"),
            ("[1] | is-not-empty", "true"),
            ("[1 2 3] | par-each --keep-order {|x| $x * 2 }", "[2,4,6]"),
        ];
        let sb = sandbox();
        for (script, expected) in cases {
            let out = sb.execute(script).unwrap();
            assert_eq!(out.json, expected, "{script}");
        }
        assert!(sb.execute("{a: 1} | to json").is_err());
    }

    #[test]
    fn fs_commands_are_absent() {
        for script in ["rm foo.txt", "open Cargo.toml", "ls", "cd /tmp"] {
            let err = sandbox().execute(script).unwrap_err().to_string();
            assert!(
                err.contains("parse error") || err.contains("blocked") || err.contains("external"),
                "{script} => {err}"
            );
        }
    }
}
