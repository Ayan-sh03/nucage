use crate::data::{Catalog, ToolDef, ToolRegistry};
use crate::openapi::{HostHttpClient, OpenApiResponse};
use crate::upstream::MAX_UPSTREAM_BYTES;
use crate::value::{
    json_bytes_to_pipeline, json_to_nu_owned, nu_to_json, write_pipeline_json_bounded,
    PipelineJsonError,
};
use anyhow::{anyhow, Result};
use nu_engine::{eval_block, get_eval_block, redirect_env, CallExt};
use nu_parser::{lex, parse, TokenContents};
use nu_protocol::ast::{
    Block, Expr, Expression, MatchPattern, Pattern, PipelineRedirection, RecordItem,
    RedirectionTarget,
};
use nu_protocol::debugger::{DebugContext, Debugger, NoopDebugger, WithDebug};
use nu_protocol::engine::{Call, Closure, Command, EngineState, Stack, StateWorkingSet};
use nu_protocol::ir::{Instruction, IrBlock};
use nu_protocol::{
    BlockId, Category, IntoPipelineData, ParseError, PipelineData, PipelineExecutionData, Record,
    RegId, ShellError, Signals, Signature, Span, SyntaxShape, Type, Value, VarId,
};
use serde::Serialize;
use serde_json::{Map, Value as JsonValue};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read as _, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const TIMEOUT: Duration = Duration::from_secs(10);
pub const MAX_OUTPUT_BYTES: usize = 32 * 1024;
pub const MAX_SCRIPT_BYTES: usize = 256 * 1024;

const MAX_CONCURRENT_EXECS: usize = 64;
const WATCHDOG_POLL_MS: u64 = 5;
const WATCHDOG_IDLE_TICKS: u32 = 10;
const SCRIPT_CACHE_CAPACITY: usize = 256;
const SCRIPT_CACHE_MAX_BYTES: usize = 16 * 1024;
const RECURSION_LIMIT: i64 = 64;
const MAX_NESTING_DEPTH: usize = 128;
const MAX_ALLOC_STRING_BYTES: usize = 4 * 1024 * 1024;
const MAX_ALLOC_LIST_LEN: usize = 250_000;
const DEFAULT_IO_PAR_EACH_THREADS: usize = 16;
const MAX_IO_PAR_EACH_THREADS: usize = 32;
const SESSION_MAX_KEYS: usize = 64;
const SESSION_MAX_ENTRY_BYTES: usize = 16 * 1024 * 1024;
const SESSION_MAX_TOTAL_BYTES: usize = 32 * 1024 * 1024;
const SESSION_PREVIEW_MAX_CHARS: usize = 256;
const SESSION_MAX_DEPTH: usize = 128;

static SESSION_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy)]
enum ParamKind {
    Int,
    Float,
    Bool,
    Any,
    String,
}

struct ParamSpec {
    flag_name: String,
    arg_name: String,
    kind: ParamKind,
    required: bool,
}

struct ApiCommandInner {
    def: ToolDef,
    signature: Signature,
    params: Box<[ParamSpec]>,
    registry: Arc<ToolRegistry>,
    audit_table: Arc<AuditTable>,
}

/// A tool from the upstream catalog, registered as a typed Nushell command.
///
/// Backed by a single `Arc<ApiCommandInner>` with pre-built `Signature` and
/// pre-classified `ParamSpec`s so `EngineState::clone()` / `ApiCommand::clone()`
/// performs a single atomic refcount increment regardless of catalog size.
#[derive(Clone)]
struct ApiCommand(Arc<ApiCommandInner>);

impl ApiCommand {
    fn new(def: ToolDef, registry: Arc<ToolRegistry>, audit_table: Arc<AuditTable>) -> Self {
        let mut sig = Signature::build(def.command.clone())
            .description(def.description.clone())
            .category(Category::Experimental);
        let mut params = Vec::with_capacity(def.params.len());
        for p in &def.params {
            let (kind, shape) = match p.kind.as_str() {
                "int" | "integer" => (ParamKind::Int, SyntaxShape::Int),
                "float" | "number" => (ParamKind::Float, SyntaxShape::Number),
                "bool" | "boolean" => (ParamKind::Bool, SyntaxShape::Boolean),
                "any" => (ParamKind::Any, SyntaxShape::Any),
                _ => (ParamKind::String, SyntaxShape::String),
            };
            sig = sig.named(p.name.clone(), shape, p.desc.clone(), None);
            params.push(ParamSpec {
                flag_name: p.name.clone(),
                arg_name: p.argument_name().to_string(),
                kind,
                required: p.required,
            });
        }
        let signature = sig.input_output_type(Type::Nothing, Type::Any);
        Self(Arc::new(ApiCommandInner {
            def,
            signature,
            params: params.into_boxed_slice(),
            registry,
            audit_table,
        }))
    }
}

impl Command for ApiCommand {
    fn name(&self) -> &str {
        &self.0.def.command
    }

    fn signature(&self) -> Signature {
        self.0.signature.clone()
    }

    fn description(&self) -> &str {
        &self.0.def.description
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        _input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let inner = &self.0;
        let mut args = Map::new();
        for p in inner.params.iter() {
            let found = match p.kind {
                ParamKind::Int => call
                    .get_flag::<i64>(engine_state, stack, &p.flag_name)?
                    .map(JsonValue::from),
                ParamKind::Float => call
                    .get_flag::<f64>(engine_state, stack, &p.flag_name)?
                    .and_then(serde_json::Number::from_f64)
                    .map(JsonValue::Number),
                ParamKind::Bool => call
                    .get_flag::<bool>(engine_state, stack, &p.flag_name)?
                    .map(JsonValue::Bool),
                ParamKind::Any => {
                    match call.get_flag::<Value>(engine_state, stack, &p.flag_name)? {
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
                ParamKind::String => call
                    .get_flag::<String>(engine_state, stack, &p.flag_name)?
                    .map(JsonValue::String),
            };
            if let Some(v) = found {
                args.insert(p.arg_name.clone(), v);
            } else if p.required {
                return Err(ShellError::GenericError {
                    error: format!("missing required flag --{}", p.flag_name),
                    msg: format!("{} requires --{}", inner.def.command, p.flag_name),
                    span: Some(call.head),
                    help: None,
                    inner: vec![],
                });
            }
        }

        let _audit_guard = AuditThreadGuard::enter(inner.audit_table.lookup_for_engine(engine_state));
        inner
            .registry
            .call_nu(
                &inner.def.op,
                &args,
                call.head,
                engine_state.signals().clone(),
            )
            .map_err(|e| ShellError::GenericError {
                error: format!("{} failed", inner.def.command),
                msg: e,
                span: Some(call.head),
                help: None,
                inner: vec![],
            })
    }
}

/// Opt-in read-only `http get` command registered ONLY when `--allow-host` is configured.
///
/// Backed by `HostHttpClient` which enforces host allowlisting, DNS-resolved SSRF
/// checks, redirect host/IP validation, per-host concurrency limits, and bounded reads.
#[derive(Clone)]
struct HttpGet {
    client: Arc<HostHttpClient>,
    signature: Signature,
    audit_table: Arc<AuditTable>,
}

impl HttpGet {
    fn new(client: Arc<HostHttpClient>, audit_table: Arc<AuditTable>) -> Self {
        let signature = Signature::build("http get")
            .required(
                "url",
                SyntaxShape::String,
                "URL to fetch (must match an allowlisted --allow-host entry)",
            )
            .switch(
                "paginate",
                "Follow Link/cursor pagination automatically",
                None,
            )
            .named(
                "max-pages",
                SyntaxShape::Int,
                "Maximum pages to fetch when --paginate is set (default 5, max 20)",
                None,
            )
            .description("Perform a read-only HTTP GET request to an allowlisted host.")
            .input_output_type(Type::Nothing, Type::Any)
            .category(Category::Experimental);
        Self {
            client,
            signature,
            audit_table,
        }
    }
}

impl Command for HttpGet {
    fn name(&self) -> &str {
        "http get"
    }

    fn signature(&self) -> Signature {
        self.signature.clone()
    }

    fn description(&self) -> &str {
        "Perform a read-only HTTP GET request to an allowlisted host."
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        _input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let url: String = call.req(engine_state, stack, 0)?;
        let paginate = call.has_flag(engine_state, stack, "paginate")?;
        let max_pages_arg: Option<i64> = call.get_flag(engine_state, stack, "max-pages")?;
        let max_pages = max_pages_arg.unwrap_or(5).clamp(1, 20) as usize;
        let _audit_guard = AuditThreadGuard::enter(self.audit_table.lookup_for_engine(engine_state));
        let response = if paginate {
            self.client.get_raw_paginated(&url, max_pages)
        } else {
            self.client.get_raw(&url)
        }
        .map_err(|e| {
            let msg = if e.trim_start().starts_with("sandbox: ") {
                serde_json::json!({
                    "kind": "sandbox_error",
                    "message": e,
                })
                .to_string()
            } else {
                e
            };
            ShellError::GenericError {
                error: "http get failed".into(),
                msg,
                span: Some(call.head),
                help: None,
                inner: vec![],
            }
        })?;

        match response {
            OpenApiResponse::Empty => Ok(PipelineData::value(Value::nothing(call.head), None)),
            OpenApiResponse::Text(text) => {
                Ok(PipelineData::value(Value::string(text, call.head), None))
            }
            OpenApiResponse::JsonBytes(bytes) => {
                json_bytes_to_pipeline(bytes, call.head, engine_state.signals().clone()).map_err(
                    |e| ShellError::GenericError {
                        error: "http get decode failed".into(),
                        msg: e,
                        span: Some(call.head),
                        help: None,
                        inner: vec![],
                    },
                )
            }
        }
    }
}

/// Drop-in bounded replacement for `nu_cmd_lang::Collect` that enforces
/// `MAX_ALLOC_LIST_LEN` / `MAX_ALLOC_STRING_BYTES` and honors `Signals` so
/// `0..5000000 | each {|x| $x} | collect` cannot OOM the process.
#[derive(Clone)]
struct BoundedCollect;

impl Command for BoundedCollect {
    fn name(&self) -> &str {
        "collect"
    }

    fn signature(&self) -> Signature {
        Signature::build("collect")
            .input_output_types(vec![(Type::Any, Type::Any)])
            .optional(
                "closure",
                SyntaxShape::Closure(Some(vec![SyntaxShape::Any])),
                "The closure to run once the stream is collected.",
            )
            .switch(
                "keep-env",
                "let the closure affect environment variables",
                None,
            )
            .category(Category::Filters)
    }

    fn description(&self) -> &str {
        "Collect a stream into a value (bounded by sandbox memory limits)."
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let closure: Option<Closure> = call.opt(engine_state, stack, 0)?;
        let metadata = input.metadata().and_then(|m| m.for_collect());
        let span = call.head;

        let collected = match input {
            PipelineData::Empty => Value::nothing(span),
            PipelineData::Value(val, _) => {
                match &val {
                    Value::List { vals, .. } if vals.len() > MAX_ALLOC_LIST_LEN => {
                        return Err(memory_limit_shell_err(
                            format!("sandbox: collect exceeded maximum of {MAX_ALLOC_LIST_LEN} elements"),
                            span,
                        ));
                    }
                    Value::String { val: s, .. } if s.len() > MAX_ALLOC_STRING_BYTES => {
                        return Err(memory_limit_shell_err(
                            "sandbox: collect exceeded maximum string size (4 MiB)".into(),
                            span,
                        ));
                    }
                    Value::Binary { val: b, .. } if b.len() > MAX_ALLOC_STRING_BYTES => {
                        return Err(memory_limit_shell_err(
                            "sandbox: collect exceeded maximum binary size (4 MiB)".into(),
                            span,
                        ));
                    }
                    _ => {}
                }
                if val.span() == Span::unknown() {
                    val.with_span(span)
                } else {
                    val
                }
            }
            PipelineData::ListStream(stream, _) => {
                let mut vals = Vec::new();
                for (i, item) in stream.into_iter().enumerate() {
                    if (i & 4095) == 0 {
                        engine_state.signals().check(&span)?;
                    }
                    if vals.len() >= MAX_ALLOC_LIST_LEN {
                        return Err(memory_limit_shell_err(
                            format!("sandbox: collect exceeded maximum of {MAX_ALLOC_LIST_LEN} elements"),
                            span,
                        ));
                    }
                    vals.push(item.unwrap_error()?);
                }
                Value::list(vals, span)
            }
            PipelineData::ByteStream(stream, _) => {
                if let Some(reader) = stream.reader() {
                    let cap = MAX_ALLOC_STRING_BYTES + 1;
                    let mut buf = Vec::new();
                    reader
                        .take(cap as u64)
                        .read_to_end(&mut buf)
                        .map_err(|e| ShellError::GenericError {
                            error: "stream read failed".into(),
                            msg: e.to_string(),
                            span: Some(span),
                            help: None,
                            inner: vec![],
                        })?;
                    if buf.len() > MAX_ALLOC_STRING_BYTES {
                        return Err(memory_limit_shell_err(
                            "sandbox: collect exceeded maximum byte stream size (4 MiB)".into(),
                            span,
                        ));
                    }
                    match String::from_utf8(buf) {
                        Ok(s) => Value::string(s, span),
                        Err(e) => Value::binary(e.into_bytes(), span),
                    }
                } else {
                    Value::nothing(span)
                }
            }
        };

        if let Some(closure) = closure {
            let block = engine_state.get_block(closure.block_id);
            let mut stack_captures =
                stack.captures_to_stack_preserve_out_dest(closure.captures.clone());

            let mut saved_positional = None;
            if let Some(var) = block.signature.get_positional(0) {
                if let Some(var_id) = &var.var_id {
                    stack_captures.add_var(*var_id, collected.clone());
                    saved_positional = Some(*var_id);
                }
            }

            let eval_fn = get_eval_block(engine_state);
            let result = eval_fn(
                engine_state,
                &mut stack_captures,
                block,
                collected.into_pipeline_data_with_metadata(metadata),
            )
            .map(|p| p.body);

            if call.has_flag(engine_state, stack, "keep-env")? {
                redirect_env(engine_state, stack, &stack_captures);
                for (var_id, _) in closure.captures {
                    stack_captures.remove_var(var_id);
                }
                if let Some(u) = saved_positional {
                    stack_captures.remove_var(u);
                }
                stack.vars.extend(stack_captures.vars);
            }
            result
        } else {
            Ok(collected.into_pipeline_data_with_metadata(metadata))
        }
    }
}

fn memory_limit_shell_err(msg: String, span: Span) -> ShellError {
    ShellError::GenericError {
        error: "memory limit exceeded".into(),
        msg,
        span: Some(span),
        help: None,
        inner: vec![],
    }
}

/// Cap a `PipelineData` stream/list before handing it to a stream-materializing
/// Nushell command (`reverse`, `sort`, `sort-by`, `group-by`, `uniq`, `uniq-by`,
/// `transpose`), enforcing `MAX_ALLOC_LIST_LEN` and honoring `Signals`.
fn cap_materializing_input(
    cmd_name: &str,
    engine_state: &EngineState,
    span: Span,
    input: PipelineData,
) -> Result<PipelineData, ShellError> {
    match input {
        PipelineData::ListStream(stream, meta) => {
            let mut vals = Vec::new();
            for (i, item) in stream.into_iter().enumerate() {
                if (i & 4095) == 0 {
                    engine_state.signals().check(&span)?;
                }
                if vals.len() >= MAX_ALLOC_LIST_LEN {
                    return Err(memory_limit_shell_err(
                        format!(
                            "sandbox: {cmd_name} exceeded maximum of {MAX_ALLOC_LIST_LEN} elements"
                        ),
                        span,
                    ));
                }
                vals.push(item.unwrap_error()?);
            }
            Ok(Value::list(vals, span).into_pipeline_data_with_metadata(meta))
        }
        PipelineData::Value(Value::List { ref vals, .. }, _) if vals.len() > MAX_ALLOC_LIST_LEN => {
            Err(memory_limit_shell_err(
                format!("sandbox: {cmd_name} exceeded maximum of {MAX_ALLOC_LIST_LEN} elements"),
                span,
            ))
        }
        other => Ok(other),
    }
}

#[derive(Clone)]
struct BoundedMaterializingCommand<C: Command + Clone + 'static>(C);

impl<C: Command + Clone + 'static> Command for BoundedMaterializingCommand<C> {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> Signature {
        self.0.signature()
    }

    fn description(&self) -> &str {
        self.0.description()
    }

    fn extra_description(&self) -> &str {
        self.0.extra_description()
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let bounded = cap_materializing_input(self.0.name(), engine_state, call.head, input)?;
        self.0.run(engine_state, stack, call, bounded)
    }
}

/// I/O-aware wrapper around `nu_command::ParEach` that defaults `--threads` to
/// `16` (instead of Rayon's `num_cpus`, which stalls 6–8 concurrent HTTP calls into
/// multiple waves on 4-vCPU hosts) and caps any explicit `--threads` to `1..=32`
/// to prevent thread-bomb DoS.
#[derive(Clone)]
struct IoParEach(nu_command::ParEach);

impl Command for IoParEach {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> Signature {
        self.0.signature()
    }

    fn description(&self) -> &str {
        self.0.description()
    }

    fn extra_description(&self) -> &str {
        self.0.extra_description()
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let closure: Value = call.req(engine_state, stack, 0)?;
        let requested_threads: Option<i64> = call.get_flag(engine_state, stack, "threads")?;
        let keep_order = call.has_flag(engine_state, stack, "keep-order")?;

        let mut effective_threads = match requested_threads {
            Some(n) => n.clamp(1, MAX_IO_PAR_EACH_THREADS as i64) as usize,
            None => DEFAULT_IO_PAR_EACH_THREADS,
        };
        if let PipelineData::Value(Value::List { ref vals, .. }, _) = input {
            effective_threads = effective_threads.min(vals.len().max(1));
        }

        let mut builder = nu_protocol::ir::Call::build(call.decl_id, call.head);
        builder.add_positional(stack, closure.span(), closure);
        builder.add_named(
            stack,
            "threads",
            "t",
            call.head,
            Value::int(effective_threads as i64, call.head),
        );
        if keep_order {
            builder.add_flag(stack, "keep-order", "k", call.head);
        }
        builder.with(stack, |stack, delegated_call| {
            self.0.run(engine_state, stack, delegated_call, input)
        })
    }
}

/// Safe wrapper around `nu_command::MathMedian` that rejects empty lists/streams
/// with a clean `ShellError` instead of panicking on `len - 1` underflow in `nu-command`.
#[derive(Clone)]
struct SafeMathMedian(nu_command::MathMedian);

impl Command for SafeMathMedian {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> Signature {
        self.0.signature()
    }

    fn description(&self) -> &str {
        self.0.description()
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let span = call.head;
        let empty_err = || ShellError::GenericError {
            error: "empty input".into(),
            msg: "math median received an empty list".into(),
            span: Some(span),
            help: None,
            inner: vec![],
        };
        let input = match input {
            PipelineData::Empty => return Err(empty_err()),
            PipelineData::Value(Value::List { ref vals, .. }, _) if vals.is_empty() => {
                return Err(empty_err());
            }
            PipelineData::ListStream(stream, meta) => {
                let signals = engine_state.signals().clone();
                let mut iter = stream.into_iter();
                let Some(first) = iter.next() else {
                    return Err(empty_err());
                };
                PipelineData::list_stream(
                    nu_protocol::ListStream::new(std::iter::once(first).chain(iter), span, signals),
                    meta,
                )
            }
            other => other,
        };
        self.0.run(engine_state, stack, call, input)
    }
}

/// Bounded replacement for `nu_command::StrJoin` that materializes `ByteStream`
/// output up to `MAX_ALLOC_STRING_BYTES` (4 MiB) so `str join` cannot stream
/// unbounded multi-hundred-MB strings into downstream commands like `str length`.
#[derive(Clone)]
struct BoundedStrJoin(nu_command::StrJoin);

impl Command for BoundedStrJoin {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> Signature {
        self.0.signature()
    }

    fn description(&self) -> &str {
        self.0.description()
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let span = call.head;
        let out = self.0.run(engine_state, stack, call, input)?;
        match out {
            PipelineData::ByteStream(stream, meta) => {
                if let Some(mut reader) = stream.reader() {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 8192];
                    loop {
                        engine_state.signals().check(&span)?;
                        let n = reader.read(&mut chunk).map_err(|e| ShellError::GenericError {
                            error: "str join failed".into(),
                            msg: e.to_string(),
                            span: Some(span),
                            help: None,
                            inner: vec![],
                        })?;
                        if n == 0 {
                            break;
                        }
                        if buf.len() + n > MAX_ALLOC_STRING_BYTES {
                            return Err(memory_limit_shell_err(
                                "sandbox: str join exceeded maximum string size (4 MiB)".into(),
                                span,
                            ));
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let s = String::from_utf8_lossy(&buf).into_owned();
                    Ok(Value::string(s, span).into_pipeline_data_with_metadata(meta))
                } else {
                    Ok(Value::string(String::new(), span).into_pipeline_data_with_metadata(meta))
                }
            }
            PipelineData::Value(Value::String { ref val, .. }, _)
                if val.len() > MAX_ALLOC_STRING_BYTES =>
            {
                Err(memory_limit_shell_err(
                    "sandbox: str join exceeded maximum string size (4 MiB)".into(),
                    span,
                ))
            }
            other => Ok(other),
        }
    }
}

const ALLOC_OK: u8 = 0;
const ALLOC_REASON_STRING: u8 = 1;
const ALLOC_REASON_BINARY: u8 = 2;
const ALLOC_REASON_LIST: u8 = 3;

#[inline]
fn alloc_reason_message(code: u8) -> Option<&'static str> {
    match code {
        ALLOC_REASON_STRING => Some("sandbox: memory limit exceeded (string exceeded 4 MiB)"),
        ALLOC_REASON_BINARY => Some("sandbox: memory limit exceeded (binary exceeded 4 MiB)"),
        ALLOC_REASON_LIST => Some("sandbox: memory limit exceeded (list exceeded 250000 elements)"),
        _ => None,
    }
}

#[inline]
fn check_register_alloc(registers: &[PipelineExecutionData], reg: RegId) -> u8 {
    let Some(slot) = registers.get(reg.get() as usize) else {
        return ALLOC_OK;
    };
    match &slot.body {
        PipelineData::Value(Value::String { val, .. }, _) if val.len() > MAX_ALLOC_STRING_BYTES => {
            ALLOC_REASON_STRING
        }
        PipelineData::Value(Value::Binary { val, .. }, _) if val.len() > MAX_ALLOC_STRING_BYTES => {
            ALLOC_REASON_BINARY
        }
        PipelineData::Value(Value::List { vals, .. }, _) if vals.len() > MAX_ALLOC_LIST_LEN => {
            ALLOC_REASON_LIST
        }
        _ => ALLOC_OK,
    }
}

#[inline]
fn target_reg_for_alloc_check(inst: &Instruction) -> Option<RegId> {
    match *inst {
        Instruction::BinaryOp { lhs_dst, .. } => Some(lhs_dst),
        Instruction::StringAppend { src_dst, .. }
        | Instruction::ListPush { src_dst, .. }
        | Instruction::ListSpread { src_dst, .. }
        | Instruction::Collect { src_dst }
        | Instruction::Call { src_dst, .. } => Some(src_dst),
        Instruction::LoadVariable { dst, .. }
        | Instruction::Clone { dst, .. }
        | Instruction::Move { dst, .. } => Some(dst),
        _ => None,
    }
}

/// Zero-lock, statically dispatched IR instruction guard that stops exponential
/// string-doubling and list-doubling allocation bombs in milliseconds.
struct AllocGuardState {
    interrupt: Arc<AtomicBool>,
    tripped: Option<&'static str>,
}

thread_local! {
    static ALLOC_GUARD: RefCell<Option<AllocGuardState>> = const { RefCell::new(None) };
}

struct AllocGuardScope;

impl AllocGuardScope {
    fn enter(interrupt: Arc<AtomicBool>) -> Self {
        ALLOC_GUARD.with(|cell| {
            *cell.borrow_mut() = Some(AllocGuardState {
                interrupt,
                tripped: None,
            });
        });
        Self
    }

    fn take_tripped(&self) -> Option<&'static str> {
        ALLOC_GUARD.with(|cell| {
            cell.borrow_mut()
                .as_mut()
                .and_then(|state| state.tripped.take())
        })
    }
}

impl Drop for AllocGuardScope {
    fn drop(&mut self) {
        ALLOC_GUARD.with(|cell| {
            *cell.borrow_mut() = None;
        });
    }
}

#[derive(Clone, Copy, Debug)]
struct AllocGuard;

impl AllocGuard {
    #[cold]
    fn trip(reason: &'static str) {
        ALLOC_GUARD.with(|cell| {
            if let Some(state) = cell.borrow_mut().as_mut() {
                if state.tripped.is_none() {
                    state.tripped = Some(reason);
                    state.interrupt.store(true, Ordering::Relaxed);
                }
            }
        });
    }
}

impl DebugContext for AllocGuard {
    #[inline]
    fn leave_instruction(
        _engine_state: &EngineState,
        ir_block: &IrBlock,
        instruction_index: usize,
        registers: &[PipelineExecutionData],
        _error: Option<&ShellError>,
    ) {
        if let Some(reg) = target_reg_for_alloc_check(&ir_block.instructions[instruction_index]) {
            let code = check_register_alloc(registers, reg);
            if code != ALLOC_OK {
                if let Some(msg) = alloc_reason_message(code) {
                    Self::trip(msg);
                }
            }
        }
    }
}

/// Cross-thread `Debugger` activated ONLY for scripts that contain closures or
/// nested blocks with allocation-growing instructions (e.g. `par-each`, `reduce`,
/// `do`, `each` loops) so rayon worker threads are guarded identically to the
/// caller thread without adding any overhead to normal pipeline queries.
#[derive(Debug)]
struct AllocDebugger {
    interrupt: Arc<AtomicBool>,
    tripped: Arc<AtomicU8>,
}

impl Debugger for AllocDebugger {
    fn leave_instruction(
        &mut self,
        _engine_state: &EngineState,
        ir_block: &IrBlock,
        instruction_index: usize,
        registers: &[PipelineExecutionData],
        _error: Option<&ShellError>,
    ) {
        if let Some(reg) = target_reg_for_alloc_check(&ir_block.instructions[instruction_index]) {
            let code = check_register_alloc(registers, reg);
            if code != ALLOC_OK {
                let _ = self.tripped.compare_exchange(
                    ALLOC_OK,
                    code,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
                self.interrupt.store(true, Ordering::Release);
            }
        }
    }
}

/// Returns true if any child block (closure / `def` / `do` block) compiled for
/// this script contains allocation-growing instructions or commands that could
/// run inside `get_eval_block` (including rayon threads in `par-each`).
fn script_needs_closure_debugger(ws: &StateWorkingSet) -> bool {
    for block in &ws.delta.blocks {
        let Some(ir) = &block.ir_block else {
            continue;
        };
        for (pc, inst) in ir.instructions.iter().enumerate() {
            match inst {
                Instruction::Iterate { .. }
                | Instruction::BinaryOp { .. }
                | Instruction::StringAppend { .. }
                | Instruction::ListPush { .. }
                | Instruction::ListSpread { .. } => return true,
                Instruction::Jump { index } if *index <= pc => return true,
                Instruction::Call { decl_id, .. } => {
                    let name = ws.get_decl(*decl_id).name();
                    if matches!(
                        name,
                        "par-each"
                            | "reduce"
                            | "append"
                            | "prepend"
                            | "str join"
                            | "collect"
                            | "reverse"
                            | "sort"
                            | "sort-by"
                            | "group-by"
                            | "uniq"
                            | "uniq-by"
                            | "transpose"
                    ) {
                        return true;
                    }
                }
                _ => {}
            }
        }
    }
    false
}

#[cfg(target_os = "linux")]
#[inline]
fn thread_cpu_time_us() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid mutable pointer to `libc::timespec`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    if rc != 0 || ts.tv_sec < 0 || ts.tv_nsec < 0 {
        return 0;
    }
    (ts.tv_sec as u64)
        .saturating_mul(1_000_000)
        .saturating_add((ts.tv_nsec as u64) / 1_000)
}

#[cfg(not(target_os = "linux"))]
#[inline]
fn thread_cpu_time_us() -> u64 {
    0
}

fn validate_cache_key(key: &str) -> std::result::Result<(), String> {
    if key.is_empty() || key.len() > 64 {
        return Err(
            "sandbox: cache key must be 1..=64 ASCII characters matching [a-zA-Z0-9_-]".to_string(),
        );
    }
    if !key
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(format!(
            "sandbox: invalid cache key `{key}` (only [a-zA-Z0-9_-] characters are allowed)"
        ));
    }
    Ok(())
}

fn normalize_and_measure_nu_value(
    val: Value,
    max_bytes: usize,
    span: Span,
    depth: usize,
    acc_bytes: &mut usize,
) -> std::result::Result<Value, ShellError> {
    if depth > SESSION_MAX_DEPTH {
        return Err(ShellError::GenericError {
            error: "nesting depth exceeded".into(),
            msg: format!("sandbox: cache value nesting depth exceeded {SESSION_MAX_DEPTH} levels"),
            span: Some(span),
            help: None,
            inner: vec![],
        });
    }
    let add_bytes = |acc: &mut usize, delta: usize| -> std::result::Result<(), ShellError> {
        *acc = acc.saturating_add(delta);
        if *acc > max_bytes {
            return Err(memory_limit_shell_err(
                format!(
                    "sandbox: cache entry exceeded maximum size ({} MiB)",
                    max_bytes / (1024 * 1024)
                ),
                span,
            ));
        }
        Ok(())
    };

    match val {
        Value::Nothing { .. } => {
            add_bytes(acc_bytes, 4)?;
            Ok(Value::nothing(Span::unknown()))
        }
        Value::Bool { val, .. } => {
            add_bytes(acc_bytes, 5)?;
            Ok(Value::bool(val, Span::unknown()))
        }
        Value::Int { val, .. } => {
            add_bytes(acc_bytes, 8)?;
            Ok(Value::int(val, Span::unknown()))
        }
        Value::Float { val, .. } => {
            add_bytes(acc_bytes, 8)?;
            Ok(Value::float(val, Span::unknown()))
        }
        Value::Date { val, .. } => {
            add_bytes(acc_bytes, 32)?;
            Ok(Value::date(val, Span::unknown()))
        }
        Value::String { val, .. } => {
            add_bytes(acc_bytes, val.len().saturating_add(2))?;
            Ok(Value::string(val, Span::unknown()))
        }
        Value::List { vals, .. } => {
            if vals.len() > MAX_ALLOC_LIST_LEN {
                return Err(memory_limit_shell_err(
                    format!(
                        "sandbox: cache set exceeded maximum of {MAX_ALLOC_LIST_LEN} list elements"
                    ),
                    span,
                ));
            }
            add_bytes(acc_bytes, 2)?;
            let mut out = Vec::with_capacity(vals.len());
            for (i, item) in vals.into_iter().enumerate() {
                if i > 0 {
                    add_bytes(acc_bytes, 1)?;
                }
                out.push(normalize_and_measure_nu_value(
                    item,
                    max_bytes,
                    span,
                    depth + 1,
                    acc_bytes,
                )?);
            }
            Ok(Value::list(out, Span::unknown()))
        }
        Value::Record { val, .. } => {
            add_bytes(acc_bytes, 2)?;
            let inner = val.into_owned();
            let mut out = Record::with_capacity(inner.len());
            for (i, (k, v)) in inner.into_iter().enumerate() {
                if i > 0 {
                    add_bytes(acc_bytes, 1)?;
                }
                add_bytes(acc_bytes, k.len().saturating_add(3))?;
                let norm_v =
                    normalize_and_measure_nu_value(v, max_bytes, span, depth + 1, acc_bytes)?;
                out.push(k, norm_v);
            }
            Ok(Value::record(out, Span::unknown()))
        }
        Value::Error { error, .. } => Err(*error),
        other => Err(ShellError::GenericError {
            error: "unsupported cache value type".into(),
            msg: format!(
                "cannot store {} in session cache (only JSON-compatible values are supported)",
                other.get_type()
            ),
            span: Some(span),
            help: None,
            inner: vec![],
        }),
    }
}

fn materialize_cache_input(
    engine_state: &EngineState,
    span: Span,
    input: PipelineData,
) -> std::result::Result<(Value, usize), ShellError> {
    match input {
        PipelineData::Empty => Ok((Value::nothing(Span::unknown()), 4)),
        PipelineData::Value(val, _) => {
            let mut bytes = 0usize;
            let norm =
                normalize_and_measure_nu_value(val, SESSION_MAX_ENTRY_BYTES, span, 0, &mut bytes)?;
            Ok((norm, bytes))
        }
        PipelineData::ListStream(stream, _) => {
            let mut vals = Vec::new();
            let mut bytes = 2usize;
            for (i, item) in stream.into_iter().enumerate() {
                if (i & 4095) == 0 {
                    engine_state.signals().check(&span)?;
                }
                if vals.len() >= MAX_ALLOC_LIST_LEN {
                    return Err(memory_limit_shell_err(
                        format!(
                            "sandbox: cache set exceeded maximum of {MAX_ALLOC_LIST_LEN} list elements"
                        ),
                        span,
                    ));
                }
                if i > 0 {
                    bytes = bytes.saturating_add(1);
                    if bytes > SESSION_MAX_ENTRY_BYTES {
                        return Err(memory_limit_shell_err(
                            format!(
                                "sandbox: cache entry exceeded maximum size ({} MiB)",
                                SESSION_MAX_ENTRY_BYTES / (1024 * 1024)
                            ),
                            span,
                        ));
                    }
                }
                let norm = normalize_and_measure_nu_value(
                    item.unwrap_error()?,
                    SESSION_MAX_ENTRY_BYTES,
                    span,
                    1,
                    &mut bytes,
                )?;
                vals.push(norm);
            }
            Ok((Value::list(vals, Span::unknown()), bytes))
        }
        PipelineData::ByteStream(stream, _) => {
            if let Some(mut reader) = stream.reader() {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                loop {
                    engine_state.signals().check(&span)?;
                    let n = reader.read(&mut chunk).map_err(|e| ShellError::GenericError {
                        error: "cache set stream read failed".into(),
                        msg: e.to_string(),
                        span: Some(span),
                        help: None,
                        inner: vec![],
                    })?;
                    if n == 0 {
                        break;
                    }
                    if buf.len() + n + 2 > SESSION_MAX_ENTRY_BYTES {
                        return Err(memory_limit_shell_err(
                            format!(
                                "sandbox: cache entry exceeded maximum size ({} MiB)",
                                SESSION_MAX_ENTRY_BYTES / (1024 * 1024)
                            ),
                            span,
                        ));
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let s = String::from_utf8_lossy(&buf).into_owned();
                let approx = s.len().saturating_add(2);
                Ok((Value::string(s, Span::unknown()), approx))
            } else {
                Ok((Value::nothing(Span::unknown()), 4))
            }
        }
    }
}

fn inspect_value_metadata(val: &Value) -> (&'static str, usize, Vec<String>) {
    match val {
        Value::List { vals, .. } => {
            let is_table = !vals.is_empty()
                && vals
                    .iter()
                    .take(64)
                    .all(|item| matches!(item, Value::Record { .. }));
            let kind = if is_table { "table" } else { "list" };
            let cols = match vals.first() {
                Some(Value::Record { val: rec, .. }) => {
                    rec.columns().take(64).cloned().collect::<Vec<String>>()
                }
                _ => Vec::new(),
            };
            (kind, vals.len(), cols)
        }
        Value::Record { val: rec, .. } => (
            "record",
            1,
            rec.columns().take(64).cloned().collect::<Vec<String>>(),
        ),
        Value::String { .. } => ("string", 1, Vec::new()),
        Value::Int { .. } => ("int", 1, Vec::new()),
        Value::Float { .. } => ("float", 1, Vec::new()),
        Value::Bool { .. } => ("bool", 1, Vec::new()),
        Value::Date { .. } => ("datetime", 1, Vec::new()),
        Value::Nothing { .. } => ("null", 0, Vec::new()),
        _ => ("other", 1, Vec::new()),
    }
}

fn write_preview_snippet(val: &Value, max_chars: usize) -> String {
    struct PreviewBuf {
        out: String,
        chars: usize,
        limit: usize,
        truncated: bool,
    }

    impl PreviewBuf {
        fn push_str(&mut self, s: &str) {
            if self.truncated {
                return;
            }
            for ch in s.chars() {
                if self.chars >= self.limit {
                    self.truncated = true;
                    return;
                }
                self.out.push(ch);
                self.chars += 1;
            }
        }

        fn push_json_str(&mut self, s: &str) {
            self.push_str("\"");
            for ch in s.chars() {
                if self.truncated {
                    return;
                }
                match ch {
                    '"' => self.push_str("\\\""),
                    '\\' => self.push_str("\\\\"),
                    '\n' => self.push_str("\\n"),
                    '\r' => self.push_str("\\r"),
                    '\t' => self.push_str("\\t"),
                    c if (c as u32) < 0x20 => self.push_str(&format!("\\u{:04x}", c as u32)),
                    c => {
                        if self.chars >= self.limit {
                            self.truncated = true;
                            return;
                        }
                        self.out.push(c);
                        self.chars += 1;
                    }
                }
            }
            self.push_str("\"");
        }

        fn write_val(&mut self, val: &Value, depth: usize) {
            if self.truncated {
                return;
            }
            if depth > 16 {
                self.push_str("...");
                self.truncated = true;
                return;
            }
            match val {
                Value::Nothing { .. } => self.push_str("null"),
                Value::Bool { val, .. } => self.push_str(if *val { "true" } else { "false" }),
                Value::Int { val, .. } => self.push_str(&val.to_string()),
                Value::Float { val, .. } => {
                    if let Some(n) = serde_json::Number::from_f64(*val) {
                        self.push_str(&n.to_string());
                    } else {
                        self.push_str("null");
                    }
                }
                Value::Date { val, .. } => self.push_json_str(&val.to_rfc3339()),
                Value::String { val, .. } => self.push_json_str(val),
                Value::List { vals, .. } => {
                    self.push_str("[");
                    for (i, item) in vals.iter().enumerate() {
                        if self.truncated {
                            return;
                        }
                        if i > 0 {
                            self.push_str(",");
                        }
                        self.write_val(item, depth + 1);
                    }
                    self.push_str("]");
                }
                Value::Record { val, .. } => {
                    self.push_str("{");
                    for (i, (k, v)) in val.iter().enumerate() {
                        if self.truncated {
                            return;
                        }
                        if i > 0 {
                            self.push_str(",");
                        }
                        self.push_json_str(k);
                        self.push_str(":");
                        self.write_val(v, depth + 1);
                    }
                    self.push_str("}");
                }
                other => self.push_json_str(&format!("<{}>", other.get_type())),
            }
        }
    }

    let target = match val {
        Value::List { vals, .. } if !vals.is_empty() => &vals[0],
        other => other,
    };
    let mut buf = PreviewBuf {
        out: String::with_capacity(max_chars.min(256)),
        chars: 0,
        limit: max_chars,
        truncated: false,
    };
    buf.write_val(target, 0);
    if buf.truncated && max_chars >= 3 {
        let keep = max_chars - 3;
        let mut truncated_out: String = buf.out.chars().take(keep).collect();
        truncated_out.push_str("...");
        truncated_out
    } else {
        buf.out
    }
}

fn unix_timestamp_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

struct SessionEntry {
    value: Value,
    rows: usize,
    #[allow(dead_code)]
    cols: Vec<String>,
    kind: &'static str,
    approx_bytes: usize,
    #[allow(dead_code)]
    updated_at: u64,
    last_used: AtomicU64,
}

struct SessionSetSummary {
    kind: &'static str,
    rows: usize,
    cols: Vec<String>,
    approx_bytes: usize,
    preview: String,
}

struct SessionListItem {
    key: String,
    kind: &'static str,
    rows: usize,
    approx_bytes: usize,
}

struct SessionStoreInner {
    entries: HashMap<String, SessionEntry>,
    total_bytes: usize,
    /// Pre-built `Value::Record` (`SharedCow<Record>`) of all current cache entries,
    /// rebuilt only on mutation so `execute_with_options` clones `$cache` in O(1).
    snapshot: Value,
}

impl SessionStoreInner {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            total_bytes: 0,
            snapshot: Value::record(Record::new(), Span::unknown()),
        }
    }

    fn rebuild_snapshot(&mut self) {
        let mut keys: Vec<&String> = self.entries.keys().collect();
        keys.sort();
        let mut rec = Record::with_capacity(keys.len());
        for k in keys {
            if let Some(entry) = self.entries.get(k) {
                rec.push(k.clone(), entry.value.clone());
            }
        }
        self.snapshot = Value::record(rec, Span::unknown());
    }
}

struct SessionStore {
    inner: RwLock<SessionStoreInner>,
    key_count: AtomicUsize,
    total_bytes: AtomicUsize,
    clock: AtomicU64,
}

impl SessionStore {
    fn new() -> Self {
        Self {
            inner: RwLock::new(SessionStoreInner::new()),
            key_count: AtomicUsize::new(0),
            total_bytes: AtomicUsize::new(0),
            clock: AtomicU64::new(1),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.key_count.load(Ordering::Acquire)
    }

    #[inline]
    fn total_bytes(&self) -> usize {
        self.total_bytes.load(Ordering::Acquire)
    }

    #[inline]
    fn snapshot_record(&self, empty: &Value) -> Value {
        if self.key_count.load(Ordering::Acquire) == 0 {
            return empty.clone();
        }
        self.inner
            .read()
            .map(|g| g.snapshot.clone())
            .unwrap_or_else(|_| empty.clone())
    }

    fn set(
        &self,
        key: String,
        value: Value,
        approx_bytes: usize,
    ) -> std::result::Result<SessionSetSummary, String> {
        validate_cache_key(&key)?;
        if approx_bytes > SESSION_MAX_ENTRY_BYTES {
            return Err(format!(
                "sandbox: cache entry `{key}` ({approx_bytes} bytes) exceeded maximum entry size (16 MiB)"
            ));
        }

        let (kind, rows, cols) = inspect_value_metadata(&value);
        let preview = write_preview_snippet(&value, SESSION_PREVIEW_MAX_CHARS);
        let updated_at = unix_timestamp_secs();
        let tick = self.clock.fetch_add(1, Ordering::Relaxed);

        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.entries.remove(&key) {
            guard.total_bytes = guard.total_bytes.saturating_sub(existing.approx_bytes);
        }

        // Evict LRU entries until both key count and total byte limits are satisfied.
        while guard.entries.len() >= SESSION_MAX_KEYS
            || guard.total_bytes.saturating_add(approx_bytes) > SESSION_MAX_TOTAL_BYTES
        {
            let Some(evict_key) = guard
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(evicted) = guard.entries.remove(&evict_key) {
                guard.total_bytes = guard.total_bytes.saturating_sub(evicted.approx_bytes);
            }
        }

        let summary_cols = cols.clone();
        guard.entries.insert(
            key,
            SessionEntry {
                value,
                rows,
                cols,
                kind,
                approx_bytes,
                updated_at,
                last_used: AtomicU64::new(tick),
            },
        );
        guard.total_bytes = guard.total_bytes.saturating_add(approx_bytes);
        guard.rebuild_snapshot();
        self.key_count.store(guard.entries.len(), Ordering::Release);
        self.total_bytes.store(guard.total_bytes, Ordering::Release);

        Ok(SessionSetSummary {
            kind,
            rows,
            cols: summary_cols,
            approx_bytes,
            preview,
        })
    }

    fn get(&self, key: &str) -> std::result::Result<Value, Vec<String>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.entries.get(key) {
            let tick = self.clock.fetch_add(1, Ordering::Relaxed);
            entry.last_used.store(tick, Ordering::Relaxed);
            Ok(entry.value.clone())
        } else {
            let mut keys: Vec<String> = guard.entries.keys().cloned().collect();
            keys.sort();
            Err(keys)
        }
    }

    fn list(&self) -> Vec<SessionListItem> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut items: Vec<SessionListItem> = guard
            .entries
            .iter()
            .map(|(k, e)| SessionListItem {
                key: k.clone(),
                kind: e.kind,
                rows: e.rows,
                approx_bytes: e.approx_bytes,
            })
            .collect();
        items.sort_by(|a, b| a.key.cmp(&b.key));
        items
    }

    fn keys(&self) -> Vec<String> {
        if self.key_count.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut keys: Vec<String> = guard.entries.keys().cloned().collect();
        keys.sort();
        keys
    }

    fn drop_key(&self, key: &str) -> bool {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if let Some(removed) = guard.entries.remove(key) {
            guard.total_bytes = guard.total_bytes.saturating_sub(removed.approx_bytes);
            guard.rebuild_snapshot();
            self.key_count.store(guard.entries.len(), Ordering::Release);
            self.total_bytes.store(guard.total_bytes, Ordering::Release);
            true
        } else {
            false
        }
    }

    fn clear(&self) -> usize {
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let count = guard.entries.len();
        if count > 0 {
            guard.entries.clear();
            guard.total_bytes = 0;
            guard.snapshot = Value::record(Record::new(), Span::unknown());
            self.key_count.store(0, Ordering::Release);
            self.total_bytes.store(0, Ordering::Release);
        }
        count
    }

    fn to_json_map(&self) -> Result<Map<String, JsonValue>> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut keys: Vec<&String> = guard.entries.keys().collect();
        keys.sort();
        let mut map = Map::with_capacity(keys.len());
        for k in keys {
            if let Some(entry) = guard.entries.get(k) {
                let json_val = nu_to_json(&entry.value)
                    .map_err(|e| anyhow!("serializing session cache key `{k}`: {e}"))?;
                map.insert(k.clone(), json_val);
            }
        }
        Ok(map)
    }
}

#[derive(Clone)]
struct CacheSet {
    store: Arc<SessionStore>,
    signature: Signature,
}

impl CacheSet {
    fn new(store: Arc<SessionStore>) -> Self {
        let signature = Signature::build("cache set")
            .required(
                "key",
                SyntaxShape::String,
                "Session cache key ([a-zA-Z0-9_-]{1,64})",
            )
            .description(
                "Store pipeline input in the persistent in-sandbox session cache and return a compact schema/preview record.",
            )
            .input_output_type(Type::Any, Type::Record(vec![].into()))
            .category(Category::Experimental);
        Self { store, signature }
    }
}

impl Command for CacheSet {
    fn name(&self) -> &str {
        "cache set"
    }

    fn signature(&self) -> Signature {
        self.signature.clone()
    }

    fn description(&self) -> &str {
        "Store pipeline input in the persistent in-sandbox session cache and return a compact schema/preview record."
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let span = call.head;
        let key: String = call.req(engine_state, stack, 0)?;
        if let Err(msg) = validate_cache_key(&key) {
            return Err(ShellError::GenericError {
                error: "invalid cache key".into(),
                msg,
                span: Some(span),
                help: None,
                inner: vec![],
            });
        }
        let (value, approx_bytes) = materialize_cache_input(engine_state, span, input)?;
        let summary = self
            .store
            .set(key.clone(), value, approx_bytes)
            .map_err(|msg| memory_limit_shell_err(msg, span))?;

        let cols_val = Value::list(
            summary
                .cols
                .into_iter()
                .map(|c| Value::string(c, span))
                .collect(),
            span,
        );
        let mut rec = Record::with_capacity(6);
        rec.push("key", Value::string(key, span));
        rec.push("type", Value::string(summary.kind, span));
        rec.push("rows", Value::int(summary.rows as i64, span));
        rec.push("cols", cols_val);
        rec.push("approx_bytes", Value::int(summary.approx_bytes as i64, span));
        rec.push("preview", Value::string(summary.preview, span));
        Ok(PipelineData::value(Value::record(rec, span), None))
    }
}

#[derive(Clone)]
struct CacheGet {
    store: Arc<SessionStore>,
    signature: Signature,
}

impl CacheGet {
    fn new(store: Arc<SessionStore>) -> Self {
        let signature = Signature::build("cache get")
            .required("key", SyntaxShape::String, "Session cache key to retrieve")
            .description("Retrieve a stored value from the in-sandbox session cache.")
            .input_output_type(Type::Nothing, Type::Any)
            .category(Category::Experimental);
        Self { store, signature }
    }
}

impl Command for CacheGet {
    fn name(&self) -> &str {
        "cache get"
    }

    fn signature(&self) -> Signature {
        self.signature.clone()
    }

    fn description(&self) -> &str {
        "Retrieve a stored value from the in-sandbox session cache."
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        _input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let span = call.head;
        let key: String = call.req(engine_state, stack, 0)?;
        match self.store.get(&key) {
            Ok(val) => Ok(PipelineData::value(val.with_span(span), None)),
            Err(available) => {
                let msg = if available.is_empty() {
                    format!("cache key `{key}` not found (session cache is empty)")
                } else {
                    format!(
                        "cache key `{key}` not found. Available keys: [{}]",
                        available.join(", ")
                    )
                };
                Err(ShellError::GenericError {
                    error: "cache key not found".into(),
                    msg,
                    span: Some(span),
                    help: Some("Run `cache list` to inspect stored session cache keys.".into()),
                    inner: vec![],
                })
            }
        }
    }
}

#[derive(Clone)]
struct CacheList {
    store: Arc<SessionStore>,
    signature: Signature,
}

impl CacheList {
    fn new(store: Arc<SessionStore>) -> Self {
        let signature = Signature::build("cache list")
            .description("List all keys stored in the in-sandbox session cache.")
            .input_output_type(Type::Nothing, Type::Any)
            .category(Category::Experimental);
        Self { store, signature }
    }
}

impl Command for CacheList {
    fn name(&self) -> &str {
        "cache list"
    }

    fn signature(&self) -> Signature {
        self.signature.clone()
    }

    fn description(&self) -> &str {
        "List all keys stored in the in-sandbox session cache."
    }

    fn run(
        &self,
        _engine_state: &EngineState,
        _stack: &mut Stack,
        call: &Call,
        _input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let span = call.head;
        let rows: Vec<Value> = self
            .store
            .list()
            .into_iter()
            .map(|item| {
                let mut rec = Record::with_capacity(4);
                rec.push("key", Value::string(item.key, span));
                rec.push("type", Value::string(item.kind, span));
                rec.push("rows", Value::int(item.rows as i64, span));
                rec.push("approx_bytes", Value::int(item.approx_bytes as i64, span));
                Value::record(rec, span)
            })
            .collect();
        Ok(PipelineData::value(Value::list(rows, span), None))
    }
}

#[derive(Clone)]
struct CacheDrop {
    store: Arc<SessionStore>,
    signature: Signature,
}

impl CacheDrop {
    fn new(store: Arc<SessionStore>) -> Self {
        let signature = Signature::build("cache drop")
            .required("key", SyntaxShape::String, "Session cache key to delete")
            .description("Delete a single key from the in-sandbox session cache.")
            .input_output_type(Type::Nothing, Type::Record(vec![].into()))
            .category(Category::Experimental);
        Self { store, signature }
    }
}

impl Command for CacheDrop {
    fn name(&self) -> &str {
        "cache drop"
    }

    fn signature(&self) -> Signature {
        self.signature.clone()
    }

    fn description(&self) -> &str {
        "Delete a single key from the in-sandbox session cache."
    }

    fn run(
        &self,
        engine_state: &EngineState,
        stack: &mut Stack,
        call: &Call,
        _input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let span = call.head;
        let key: String = call.req(engine_state, stack, 0)?;
        let dropped = self.store.drop_key(&key);
        let mut rec = Record::with_capacity(2);
        rec.push("dropped", Value::bool(dropped, span));
        rec.push("key", Value::string(key, span));
        Ok(PipelineData::value(Value::record(rec, span), None))
    }
}

#[derive(Clone)]
struct CacheClear {
    store: Arc<SessionStore>,
    signature: Signature,
}

impl CacheClear {
    fn new(store: Arc<SessionStore>) -> Self {
        let signature = Signature::build("cache clear")
            .description("Clear all keys from the in-sandbox session cache.")
            .input_output_type(Type::Nothing, Type::Record(vec![].into()))
            .category(Category::Experimental);
        Self { store, signature }
    }
}

impl Command for CacheClear {
    fn name(&self) -> &str {
        "cache clear"
    }

    fn signature(&self) -> Signature {
        self.signature.clone()
    }

    fn description(&self) -> &str {
        "Clear all keys from the in-sandbox session cache."
    }

    fn run(
        &self,
        _engine_state: &EngineState,
        _stack: &mut Stack,
        call: &Call,
        _input: PipelineData,
    ) -> Result<PipelineData, ShellError> {
        let span = call.head;
        let cleared = self.store.clear();
        let mut rec = Record::with_capacity(1);
        rec.push("cleared", Value::int(cleared as i64, span));
        Ok(PipelineData::value(Value::record(rec, span), None))
    }
}

#[derive(Debug, Clone, Default)]
pub struct ExecOptions {
    pub timeout: Option<Duration>,
    pub inputs: Option<JsonValue>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ExecAudit {
    pub upstream_calls: usize,
    pub cache_hits: usize,
    pub hosts: Vec<String>,
    pub response_bytes: usize,
    pub output_bytes: usize,
    pub elapsed_ms: u128,
    pub cpu_time_us: u64,
    pub session_keys: usize,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub os_sandbox: Option<crate::os_sandbox::OsSandboxReport>,
}

#[derive(Debug)]
pub struct ExecOutcome {
    pub value: JsonValue,
    pub json: String,
    pub truncated: bool,
    pub elapsed_ms: u128,
    pub audit: ExecAudit,
}

struct AuditSlot {
    /// Unique pointer key (`Arc::as_ptr(&engine_state.debugger) as usize`), 0 when inactive.
    token: AtomicUsize,
    /// Monotonic generation guard so late worker threads cannot pollute a reused slot.
    generation: AtomicU64,
    upstream_calls: AtomicUsize,
    cache_hits: AtomicUsize,
    response_bytes: AtomicUsize,
    has_hosts: AtomicBool,
    hosts: Mutex<Vec<String>>,
    /// Pre-allocated ZST `NoopDebugger` reused on the fast path (`!needs_debugger`).
    noop_debugger: Arc<Mutex<Box<dyn Debugger>>>,
}

impl AuditSlot {
    fn new() -> Self {
        Self {
            token: AtomicUsize::new(0),
            generation: AtomicU64::new(0),
            upstream_calls: AtomicUsize::new(0),
            cache_hits: AtomicUsize::new(0),
            response_bytes: AtomicUsize::new(0),
            has_hosts: AtomicBool::new(false),
            hosts: Mutex::new(Vec::new()),
            noop_debugger: Arc::new(Mutex::new(Box::new(NoopDebugger))),
        }
    }
}

struct AuditTable {
    slots: [AuditSlot; MAX_CONCURRENT_EXECS],
    next_gen: AtomicU64,
}

impl AuditTable {
    fn new() -> Self {
        Self {
            slots: std::array::from_fn(|_| AuditSlot::new()),
            next_gen: AtomicU64::new(1),
        }
    }

    fn noop_debugger(&self, idx: usize) -> Arc<Mutex<Box<dyn Debugger>>> {
        self.slots[idx].noop_debugger.clone()
    }

    fn activate(self: &Arc<Self>, idx: usize, token: usize) -> AuditSlotGuard {
        let slot = &self.slots[idx];
        let generation = self.next_gen.fetch_add(1, Ordering::Relaxed);
        slot.upstream_calls.store(0, Ordering::Relaxed);
        slot.cache_hits.store(0, Ordering::Relaxed);
        slot.response_bytes.store(0, Ordering::Relaxed);
        if slot.has_hosts.swap(false, Ordering::AcqRel) {
            slot.hosts.lock().unwrap_or_else(|e| e.into_inner()).clear();
        }
        slot.generation.store(generation, Ordering::Release);
        slot.token.store(token, Ordering::Release);
        AuditSlotGuard {
            table: Arc::clone(self),
            idx,
            generation,
        }
    }

    fn lookup_for_engine(self: &Arc<Self>, engine_state: &EngineState) -> Option<AuditHandle> {
        let token = Arc::as_ptr(&engine_state.debugger) as usize;
        if token == 0 {
            return None;
        }
        for (idx, slot) in self.slots.iter().enumerate() {
            if slot.token.load(Ordering::Acquire) == token {
                let generation = slot.generation.load(Ordering::Acquire);
                if slot.token.load(Ordering::Acquire) == token {
                    return Some(AuditHandle {
                        table: Arc::clone(self),
                        idx,
                        generation,
                    });
                }
            }
        }
        None
    }
}

struct AuditSlotGuard {
    table: Arc<AuditTable>,
    idx: usize,
    generation: u64,
}

impl AuditSlotGuard {
    fn handle(&self) -> AuditHandle {
        AuditHandle {
            table: Arc::clone(&self.table),
            idx: self.idx,
            generation: self.generation,
        }
    }

    fn snapshot(
        &self,
        output_bytes: usize,
        elapsed_ms: u128,
        cpu_time_us: u64,
        session_keys: usize,
        truncated: bool,
    ) -> ExecAudit {
        let slot = &self.table.slots[self.idx];
        let upstream_calls = slot.upstream_calls.load(Ordering::Acquire);
        let cache_hits = slot.cache_hits.load(Ordering::Acquire);
        let response_bytes = slot.response_bytes.load(Ordering::Acquire);
        let hosts = if slot.has_hosts.load(Ordering::Acquire) {
            let mut h = slot.hosts.lock().unwrap_or_else(|e| e.into_inner()).clone();
            h.sort();
            h
        } else {
            Vec::new()
        };
        ExecAudit {
            upstream_calls,
            cache_hits,
            hosts,
            response_bytes,
            output_bytes,
            elapsed_ms,
            cpu_time_us,
            session_keys,
            truncated,
            os_sandbox: crate::os_sandbox::current_report(),
        }
    }
}

impl Drop for AuditSlotGuard {
    fn drop(&mut self) {
        let slot = &self.table.slots[self.idx];
        slot.token.store(0, Ordering::Release);
        slot.generation.fetch_add(1, Ordering::AcqRel);
    }
}

/// Thread-safe handle to the currently active execution's `ExecAudit` accumulator.
///
/// Safe to clone and move across async tasks or worker threads; stale handles
/// after execution completion become no-ops.
#[derive(Clone)]
pub struct AuditHandle {
    table: Arc<AuditTable>,
    idx: usize,
    generation: u64,
}

impl AuditHandle {
    pub fn record(&self, host: Option<&str>, response_bytes: usize) {
        let slot = &self.table.slots[self.idx];
        if slot.generation.load(Ordering::Acquire) != self.generation {
            return;
        }
        slot.upstream_calls.fetch_add(1, Ordering::AcqRel);
        slot.response_bytes
            .fetch_add(response_bytes, Ordering::AcqRel);
        if let Some(h) = host.map(str::trim).filter(|h| !h.is_empty()) {
            let normalized = h.to_ascii_lowercase();
            let mut hosts = slot.hosts.lock().unwrap_or_else(|e| e.into_inner());
            if slot.generation.load(Ordering::Acquire) == self.generation
                && !hosts.iter().any(|existing| existing == &normalized)
            {
                hosts.push(normalized);
                slot.has_hosts.store(true, Ordering::Release);
            }
        }
    }

    pub fn record_cache_hit(&self) {
        let slot = &self.table.slots[self.idx];
        if slot.generation.load(Ordering::Acquire) != self.generation {
            return;
        }
        slot.cache_hits.fetch_add(1, Ordering::AcqRel);
    }
}

thread_local! {
    static CURRENT_AUDIT: RefCell<Option<AuditHandle>> = const { RefCell::new(None) };
}

struct AuditThreadGuard {
    prev: Option<AuditHandle>,
}

impl AuditThreadGuard {
    fn enter(handle: Option<AuditHandle>) -> Self {
        let prev = CURRENT_AUDIT.with(|cell| std::mem::replace(&mut *cell.borrow_mut(), handle));
        Self { prev }
    }
}

impl Drop for AuditThreadGuard {
    fn drop(&mut self) {
        CURRENT_AUDIT.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

/// Capture the active execution's `AuditHandle` on the current thread (e.g. before
/// spawning async work onto another runtime thread).
pub fn current_audit_handle() -> Option<AuditHandle> {
    CURRENT_AUDIT.with(|cell| cell.borrow().clone())
}

/// Record an upstream call (host + raw response bytes) into the active execution's
/// `ExecAudit`. Safe to invoke from synchronous callers and `par-each` Rayon workers.
pub fn record_upstream_audit(host: Option<&str>, response_bytes: usize) {
    CURRENT_AUDIT.with(|cell| {
        if let Some(handle) = cell.borrow().as_ref() {
            handle.record(host, response_bytes);
        }
    });
}

/// Record an HTTP response cache hit into the active execution's `ExecAudit`.
/// Safe to invoke from synchronous callers and `par-each` Rayon workers.
pub fn record_cache_hit() {
    CURRENT_AUDIT.with(|cell| {
        if let Some(handle) = cell.borrow().as_ref() {
            handle.record_cache_hit();
        }
    });
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct SandboxStats {
    pub exec_total: u64,
    pub cache_hits: u64,
    pub errors: u64,
    pub timeouts: u64,
    pub truncated: u64,
}

struct CompiledScript {
    engine_state: EngineState,
    block: Arc<Block>,
    span: Span,
    needs_debugger: bool,
}

struct CacheEntry {
    compiled: Arc<CompiledScript>,
    last_used: AtomicU64,
}

struct ScriptCache {
    entries: RwLock<HashMap<String, CacheEntry>>,
    clock: AtomicU64,
}

impl ScriptCache {
    fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::with_capacity(64)),
            clock: AtomicU64::new(1),
        }
    }

    fn get(&self, script: &str) -> Option<Arc<CompiledScript>> {
        let guard = self.entries.read().ok()?;
        let entry = guard.get(script)?;
        let tick = self.clock.fetch_add(1, Ordering::Relaxed);
        entry.last_used.store(tick, Ordering::Relaxed);
        Some(entry.compiled.clone())
    }

    fn insert(&self, script: &str, compiled: Arc<CompiledScript>) {
        if script.len() > SCRIPT_CACHE_MAX_BYTES {
            return;
        }
        let Ok(mut guard) = self.entries.write() else {
            return;
        };
        let tick = self.clock.fetch_add(1, Ordering::Relaxed);
        if let Some(existing) = guard.get(script) {
            existing.last_used.store(tick, Ordering::Relaxed);
            return;
        }
        if guard.len() >= SCRIPT_CACHE_CAPACITY {
            // Evict least-recently-used entry (at most 256 entries -> <1 µs).
            if let Some(evict_key) = guard
                .iter()
                .min_by_key(|(_, v)| v.last_used.load(Ordering::Relaxed))
                .map(|(k, _)| k.clone())
            {
                guard.remove(&evict_key);
            }
        }
        guard.insert(
            script.to_string(),
            CacheEntry {
                compiled,
                last_used: AtomicU64::new(tick),
            },
        );
    }
}

enum EvalError {
    Shell(ShellError),
    Serialize(String),
    MemoryLimit(&'static str),
    Panic(String),
}

const SLOT_FREE: u64 = 0;
const SLOT_LOCKED: u64 = u64::MAX;

struct WatchdogTarget {
    interrupt: Arc<AtomicBool>,
    timed_out: Arc<AtomicBool>,
}

struct WatchdogSlot {
    deadline_ms: AtomicU64,
    target: Mutex<Option<WatchdogTarget>>,
}

impl WatchdogSlot {
    fn new() -> Self {
        Self {
            deadline_ms: AtomicU64::new(SLOT_FREE),
            target: Mutex::new(None),
        }
    }
}

struct WatchdogShared {
    epoch: Instant,
    slots: [WatchdogSlot; MAX_CONCURRENT_EXECS],
    cursor: AtomicUsize,
    active: AtomicUsize,
    parked: AtomicBool,
    shutdown: AtomicBool,
    wake_lock: Mutex<()>,
    wake_cv: Condvar,
}

struct WatchdogGuard {
    shared: Arc<WatchdogShared>,
    idx: usize,
    interrupt: Arc<AtomicBool>,
    timed_out: Arc<AtomicBool>,
}

impl Drop for WatchdogGuard {
    fn drop(&mut self) {
        let slot = &self.shared.slots[self.idx];
        slot.deadline_ms.store(SLOT_LOCKED, Ordering::Release);
        {
            let mut target = slot.target.lock().unwrap_or_else(|e| e.into_inner());
            *target = None;
        }
        slot.deadline_ms.store(SLOT_FREE, Ordering::Release);
        self.shared.active.fetch_sub(1, Ordering::Release);
    }
}

/// Lock-free 64-slot timeout watchdog enforcing per-execution `Signals`
/// deadlines without per-call cross-thread channel hops or context switches.
struct Watchdog {
    shared: Arc<WatchdogShared>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Watchdog {
    fn new() -> Result<Self> {
        let shared = Arc::new(WatchdogShared {
            epoch: Instant::now(),
            slots: std::array::from_fn(|_| WatchdogSlot::new()),
            cursor: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            parked: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            wake_lock: Mutex::new(()),
            wake_cv: Condvar::new(),
        });

        let bg = shared.clone();
        let handle = thread::Builder::new()
            .name("nucage-watchdog".into())
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut idle_ticks = 0u32;
                let poll = Duration::from_millis(WATCHDOG_POLL_MS);
                loop {
                    if bg.shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    if bg.active.load(Ordering::Acquire) == 0 {
                        idle_ticks += 1;
                        if idle_ticks >= WATCHDOG_IDLE_TICKS {
                            let mut guard = bg.wake_lock.lock().unwrap_or_else(|e| e.into_inner());
                            bg.parked.store(true, Ordering::Release);
                            while bg.active.load(Ordering::Acquire) == 0
                                && !bg.shutdown.load(Ordering::Acquire)
                            {
                                guard = bg.wake_cv.wait(guard).unwrap_or_else(|e| e.into_inner());
                            }
                            bg.parked.store(false, Ordering::Release);
                            idle_ticks = 0;
                            continue;
                        }
                    } else {
                        idle_ticks = 0;
                        let now_ms = bg.epoch.elapsed().as_millis() as u64;
                        for slot in &bg.slots {
                            let d = slot.deadline_ms.load(Ordering::Acquire);
                            if d != SLOT_FREE && d != SLOT_LOCKED && now_ms >= d {
                                let guard = slot.target.lock().unwrap_or_else(|e| e.into_inner());
                                if slot.deadline_ms.load(Ordering::Acquire) == d {
                                    if let Some(target) = guard.as_ref() {
                                        target.timed_out.store(true, Ordering::Release);
                                        target.interrupt.store(true, Ordering::Release);
                                    }
                                }
                            }
                        }
                    }

                    let guard = bg.wake_lock.lock().unwrap_or_else(|e| e.into_inner());
                    if !bg.shutdown.load(Ordering::Acquire) {
                        let _ = bg.wake_cv.wait_timeout(guard, poll);
                    }
                }
            })
            .map_err(|e| anyhow!("spawning sandbox watchdog thread: {e}"))?;

        Ok(Self {
            shared,
            handle: Some(handle),
        })
    }

    fn arm(&self, timeout: Duration) -> Option<WatchdogGuard> {
        let start = self.shared.cursor.fetch_add(1, Ordering::Relaxed) % MAX_CONCURRENT_EXECS;
        for offset in 0..MAX_CONCURRENT_EXECS {
            let idx = (start + offset) % MAX_CONCURRENT_EXECS;
            let slot = &self.shared.slots[idx];
            if slot
                .deadline_ms
                .compare_exchange(SLOT_FREE, SLOT_LOCKED, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                let interrupt = Arc::new(AtomicBool::new(false));
                let timed_out = Arc::new(AtomicBool::new(false));
                let now_ms = self.shared.epoch.elapsed().as_millis() as u64;
                let timeout_ms = (timeout.as_millis() as u64).max(1);
                let deadline = now_ms.saturating_add(timeout_ms).clamp(1, SLOT_LOCKED - 1);
                {
                    let mut target = slot.target.lock().unwrap_or_else(|e| e.into_inner());
                    *target = Some(WatchdogTarget {
                        interrupt: interrupt.clone(),
                        timed_out: timed_out.clone(),
                    });
                }
                slot.deadline_ms.store(deadline, Ordering::Release);
                self.shared.active.fetch_add(1, Ordering::Release);
                if self.shared.parked.load(Ordering::Acquire) {
                    let _g = self
                        .shared
                        .wake_lock
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    self.shared.wake_cv.notify_one();
                }
                return Some(WatchdogGuard {
                    shared: self.shared.clone(),
                    idx,
                    interrupt,
                    timed_out,
                });
            }
        }
        None
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        self.shared.shutdown.store(true, Ordering::Release);
        {
            let _g = self
                .shared
                .wake_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            self.shared.wake_cv.notify_one();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

pub struct Sandbox {
    /// Full engine state (including parser `scope`) used by reference for parsing.
    parse_engine: EngineState,
    /// Lean base engine state with an empty `scope` frame so per-call cloning is
    /// O(1) even with hundreds of registered tools.
    eval_base: EngineState,
    /// Pre-declared read-only `$inputs` variable ID bound per call on `Stack`.
    inputs_var_id: VarId,
    /// Pre-declared read-only `$cache` variable ID bound per call on `Stack`.
    cache_var_id: VarId,
    /// Pre-allocated empty record reused when `ExecOptions.inputs` is `None` or `$cache` is empty.
    empty_inputs: Value,
    /// Stateful bounded in-sandbox session cache (`$cache` + `cache set/get/list/drop/clear`).
    session_store: Arc<SessionStore>,
    default_timeout: Duration,
    audit_table: Arc<AuditTable>,
    registry: Arc<ToolRegistry>,
    catalog: Catalog,
    cache: ScriptCache,
    watchdog: Watchdog,
    exec_total: AtomicU64,
    cache_hits: AtomicU64,
    errors: AtomicU64,
    timeouts: AtomicU64,
    truncated_count: AtomicU64,
}

impl Sandbox {
    /// Read default execution timeout from `NUCAGE_TIMEOUT_SECS` (clamped to
    /// `1..=3600` seconds), falling back to `TIMEOUT` (10s).
    pub fn default_timeout() -> Duration {
        const MIN_TIMEOUT_SECS: u64 = 1;
        const MAX_TIMEOUT_SECS: u64 = 3600;
        std::env::var("NUCAGE_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|secs| Duration::from_secs(secs.clamp(MIN_TIMEOUT_SECS, MAX_TIMEOUT_SECS)))
            .unwrap_or(TIMEOUT)
    }

    pub fn new(registry: Arc<ToolRegistry>, catalog: Catalog) -> Result<Self> {
        Self::with_allowed_hosts(
            registry,
            catalog,
            Vec::new(),
            false,
            Self::default_timeout(),
        )
    }

    pub fn with_allowed_hosts(
        registry: Arc<ToolRegistry>,
        catalog: Catalog,
        allowed_hosts: Vec<String>,
        allow_private_net: bool,
        timeout: Duration,
    ) -> Result<Self> {
        let allowed_hosts: Vec<String> = allowed_hosts
            .into_iter()
            .map(|h| h.trim().to_string())
            .filter(|h| !h.is_empty())
            .collect();

        let http_client = if allowed_hosts.is_empty() {
            None
        } else {
            Some(Arc::new(HostHttpClient::new(
                allowed_hosts,
                allow_private_net,
                timeout,
                MAX_UPSTREAM_BYTES,
                8,
            )?))
        };

        Self::with_host_http(registry, catalog, http_client, timeout)
    }

    pub fn with_host_http(
        registry: Arc<ToolRegistry>,
        catalog: Catalog,
        http_client: Option<Arc<HostHttpClient>>,
        timeout: Duration,
    ) -> Result<Self> {
        let audit_table = Arc::new(AuditTable::new());
        let session_store = Arc::new(SessionStore::new());

        // Build from a bare EngineState instead of `nu_cmd_lang::create_default_context()`
        // so file-loading and module/overlay/extern declarations (`use`, `module`,
        // `overlay*`, `export*`, `extern`, `source`, `source-env`, `hide-env`, `scope*`)
        // never exist in the engine at all.
        let mut engine_state = EngineState::new();
        let mut config = nu_protocol::Config::default();
        config.use_ansi_coloring = nu_protocol::UseAnsiColoring::False;
        config.recursion_limit = RECURSION_LIMIT;
        engine_state.config = Arc::new(config);

        let (delta, inputs_var_id, cache_var_id) = {
            let mut working_set = StateWorkingSet::new(&engine_state);

            // Pre-declare read-only `$inputs` and `$cache` so scripts can read
            // host-preloaded data (`$inputs.<name>`) and persisted session values
            // (`$cache.<key>`) while `open`/`save` remain completely blocked.
            let inputs_var_id =
                working_set.add_variable(b"$inputs".to_vec(), Span::unknown(), Type::Any, false);
            let cache_var_id =
                working_set.add_variable(b"$cache".to_vec(), Span::unknown(), Type::Any, false);

            macro_rules! bind {
                ( $( $command:expr ),* $(,)? ) => {
                    $( working_set.add_decl(Box::new($command)); )*
                };
            }

            // Pure core language constructs only (no `use`, `module`, `overlay*`,
            // `export*`, `extern`, `hide-env`, or `scope*`).
            // `BoundedCollect` replaces `nu_cmd_lang::Collect` to enforce element/byte caps.
            bind! {
                nu_cmd_lang::Alias,
                nu_cmd_lang::Break,
                BoundedCollect,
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
                BoundedMaterializingCommand(nu_command::GroupBy),
                nu_command::Insert,
                nu_command::IsEmpty,
                nu_command::IsNotEmpty,
                nu_command::Items,
                nu_command::Join,
                nu_command::Last,
                nu_command::Length,
                nu_command::Merge,
                IoParEach(nu_command::ParEach),
                nu_command::Prepend,
                nu_command::Reduce,
                nu_command::Reject,
                nu_command::Rename,
                BoundedMaterializingCommand(nu_command::Reverse),
                nu_command::Select,
                nu_command::Skip,
                nu_command::Slice,
                BoundedMaterializingCommand(nu_command::Sort),
                BoundedMaterializingCommand(nu_command::SortBy),
                nu_command::Take,
                BoundedMaterializingCommand(nu_command::Transpose),
                BoundedMaterializingCommand(nu_command::Uniq),
                BoundedMaterializingCommand(nu_command::UniqBy),
                nu_command::Update,
                nu_command::Upsert,
                nu_command::Values,
                nu_command::Where,
                nu_command::Zip,
                // Formats (decode only; output is auto-serialized to JSON)
                nu_command::FromJson,
                // Math
                nu_command::MathAbs,
                nu_command::MathAvg,
                nu_command::MathCeil,
                nu_command::MathFloor,
                nu_command::MathMax,
                SafeMathMedian(nu_command::MathMedian),
                nu_command::MathMin,
                nu_command::MathRound,
                nu_command::MathSum,
                // Strings
                nu_command::Parse,
                nu_command::SplitRow,
                nu_command::StrContains,
                nu_command::StrDowncase,
                nu_command::StrEndswith,
                BoundedStrJoin(nu_command::StrJoin),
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
                // Stateful in-sandbox session cache
                CacheSet::new(session_store.clone()),
                CacheGet::new(session_store.clone()),
                CacheList::new(session_store.clone()),
                CacheDrop::new(session_store.clone()),
                CacheClear::new(session_store.clone()),
            };

            for def in &catalog.tools {
                working_set.add_decl(Box::new(ApiCommand::new(
                    def.clone(),
                    registry.clone(),
                    audit_table.clone(),
                )));
            }

            if let Some(client) = http_client {
                working_set.add_decl(Box::new(HttpGet::new(client, audit_table.clone())));
            }

            (working_set.render(), inputs_var_id, cache_var_id)
        };

        engine_state
            .merge_delta(delta)
            .map_err(|e| anyhow!("building engine: {e:?}"))?;

        // `eval_base` shares all compiled `decls` (`Arc<Vec<Box<dyn Command>>>`),
        // `blocks`, `env_vars`, and `config`, but strips `scope` (only needed by
        // `nu_parser::parse`) so cloning `eval_base` is O(1) even for 250+ tools.
        let mut eval_base = engine_state.clone();
        eval_base.scope = EngineState::new().scope;

        Ok(Self {
            parse_engine: engine_state,
            eval_base,
            inputs_var_id,
            cache_var_id,
            empty_inputs: Value::record(Record::new(), Span::unknown()),
            session_store,
            default_timeout: timeout,
            audit_table,
            registry,
            catalog,
            cache: ScriptCache::new(),
            watchdog: Watchdog::new()?,
            exec_total: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            truncated_count: AtomicU64::new(0),
        })
    }

    pub fn session_keys(&self) -> Vec<String> {
        self.session_store.keys()
    }

    pub fn session_bytes(&self) -> usize {
        self.session_store.total_bytes()
    }

    /// Atomically persist all current `$cache` entries to `path` as a JSON map
    /// (with `0600` permissions on Unix).
    /// Serialize the session store into an already-opened writable file descriptor.
    /// Allows persisting `--session` even after Landlock blocks new `open()` syscalls.
    pub fn save_session_to_file(&self, file: &mut fs::File) -> Result<()> {
        use std::io::{Seek as _, SeekFrom};
        let map = self.session_store.to_json_map()?;
        let payload = serde_json::to_vec(&JsonValue::Object(map))?;
        file.seek(SeekFrom::Start(0))?;
        file.set_len(0)?;
        file.write_all(&payload)?;
        file.sync_all()?;
        Ok(())
    }

    pub fn save_session(&self, path: &Path) -> Result<()> {
        let map = self.session_store.to_json_map()?;
        let payload = serde_json::to_vec(&JsonValue::Object(map))?;

        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;

        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("session");
        let seq = SESSION_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(
            ".{file_name}.tmp.{}.{}",
            std::process::id(),
            seq
        ));

        let write_result = (|| -> Result<()> {
            let mut opts = fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            let mut file = opts.open(&tmp_path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
            }
            file.write_all(&payload)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&tmp_path, path)?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        write_result
    }

    /// Load a JSON map (<= 32 MiB) into the sandbox's `$cache` session store,
    /// returning the number of keys loaded.
    pub fn load_session(&self, path: &Path) -> Result<usize> {
        let file = fs::File::open(path)?;
        let cap = (SESSION_MAX_TOTAL_BYTES + 1) as u64;
        let mut buf = Vec::new();
        file.take(cap).read_to_end(&mut buf)?;
        if buf.len() > SESSION_MAX_TOTAL_BYTES {
            return Err(anyhow!(
                "session file `{}` exceeds maximum size ({} MiB)",
                path.display(),
                SESSION_MAX_TOTAL_BYTES / (1024 * 1024)
            ));
        }

        let parsed: JsonValue = serde_json::from_slice(&buf)?;
        let JsonValue::Object(map) = parsed else {
            return Err(anyhow!(
                "session file `{}` must contain a JSON object map",
                path.display()
            ));
        };
        if map.len() > SESSION_MAX_KEYS {
            return Err(anyhow!(
                "session file `{}` contains {} keys (maximum is {SESSION_MAX_KEYS})",
                path.display(),
                map.len()
            ));
        }

        let mut prepared = Vec::with_capacity(map.len());
        let mut total_bytes = 0usize;
        for (key, json_val) in map {
            validate_cache_key(&key).map_err(|e| anyhow!(e))?;
            let nu_val = json_to_nu_owned(json_val, Span::unknown());
            let mut approx_bytes = 0usize;
            let norm = normalize_and_measure_nu_value(
                nu_val,
                SESSION_MAX_ENTRY_BYTES,
                Span::unknown(),
                0,
                &mut approx_bytes,
            )
            .map_err(|e| anyhow!("invalid session entry `{key}`: {e}"))?;
            total_bytes = total_bytes.saturating_add(approx_bytes);
            if total_bytes > SESSION_MAX_TOTAL_BYTES {
                return Err(anyhow!(
                    "session file `{}` exceeds maximum total cache size ({} MiB)",
                    path.display(),
                    SESSION_MAX_TOTAL_BYTES / (1024 * 1024)
                ));
            }
            prepared.push((key, norm, approx_bytes));
        }

        let count = prepared.len();
        for (key, value, approx_bytes) in prepared {
            self.session_store
                .set(key, value, approx_bytes)
                .map_err(|e| anyhow!(e))?;
        }
        Ok(count)
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn registry(&self) -> &Arc<ToolRegistry> {
        &self.registry
    }

    pub fn stats(&self) -> SandboxStats {
        SandboxStats {
            exec_total: self.exec_total.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
            truncated: self.truncated_count.load(Ordering::Relaxed),
        }
    }

    pub fn execute(&self, script: &str) -> Result<ExecOutcome> {
        self.execute_with_options(script, ExecOptions::default())
    }

    pub fn execute_uncached(&self, script: &str) -> Result<ExecOutcome> {
        self.execute_impl(script, false, ExecOptions::default())
    }

    pub fn execute_with_timeout(&self, script: &str, timeout: Duration) -> Result<ExecOutcome> {
        self.execute_with_options(
            script,
            ExecOptions {
                timeout: Some(timeout),
                inputs: None,
            },
        )
    }

    pub fn execute_with_options(&self, script: &str, opts: ExecOptions) -> Result<ExecOutcome> {
        self.execute_impl(script, true, opts)
    }

    fn execute_impl(
        &self,
        script: &str,
        use_cache: bool,
        opts: ExecOptions,
    ) -> Result<ExecOutcome> {
        self.exec_total.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let timeout = opts.timeout.unwrap_or(self.default_timeout);
        tracing::info!(script_bytes = script.len(), "execute_nu start");
        let result = self.execute_inner(script, use_cache, timeout, opts.inputs, started);
        match &result {
            Ok(out) => {
                if out.truncated {
                    self.truncated_count.fetch_add(1, Ordering::Relaxed);
                }
                tracing::info!(
                    elapsed_ms = out.elapsed_ms as u64,
                    output_bytes = out.json.len(),
                    upstream_calls = out.audit.upstream_calls,
                    response_bytes = out.audit.response_bytes,
                    truncated = out.truncated,
                    "execute_nu ok"
                );
            }
            Err(e) => {
                self.errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    error = %e,
                    "execute_nu error"
                );
            }
        }
        result
    }

    fn compile_script(&self, script: &str) -> Result<CompiledScript> {
        if let Some(depth) = exceeds_nesting_limit(script.as_bytes(), MAX_NESTING_DEPTH) {
            return Err(error_payload(
                "sandbox_error",
                format!(
                    "sandbox: expression nesting depth ({depth}) exceeded maximum of {MAX_NESTING_DEPTH}"
                ),
            ));
        }

        if let Some(hit) = blocked_source(script) {
            return Err(error_payload(
                "sandbox_error",
                format!(
                    "sandbox: blocked construct `{hit}` (no file, process or network access)"
                ),
            ));
        }

        let mut working_set = StateWorkingSet::new(&self.parse_engine);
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
                    } else if token == "to" {
                        "sandbox: 'to' commands (such as 'to json') are disabled because execute_nu already returns JSON automatically. Return the value directly without '| to json'.".to_string()
                    } else if token == "math" {
                        "sandbox: unknown math subcommand. Available: math sum, math avg, math min, math max, math median, math round --precision N, math floor, math ceil, math abs.".to_string()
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

        let needs_debugger = script_needs_closure_debugger(&working_set);
        let delta = working_set.render();
        let mut engine_state = self.eval_base.clone();
        engine_state
            .merge_delta(delta)
            .map_err(|e| error_payload("internal_error", format!("compiling script: {e:?}")))?;
        // Strip script-local parser scope too so cached `EngineState::clone()` stays O(1).
        engine_state.scope = self.eval_base.scope.clone();

        let span = block.span.unwrap_or(Span::unknown());
        Ok(CompiledScript {
            engine_state,
            block,
            span,
            needs_debugger,
        })
    }

    fn execute_inner(
        &self,
        script: &str,
        use_cache: bool,
        timeout: Duration,
        inputs: Option<JsonValue>,
        started: Instant,
    ) -> Result<ExecOutcome> {
        if script.len() > MAX_SCRIPT_BYTES {
            return Err(error_payload(
                "sandbox_error",
                format!(
                    "sandbox: script size ({} bytes) exceeded maximum of {} bytes",
                    script.len(),
                    MAX_SCRIPT_BYTES
                ),
            ));
        }

        let compiled = if use_cache {
            if let Some(hit) = self.cache.get(script) {
                self.cache_hits.fetch_add(1, Ordering::Relaxed);
                hit
            } else {
                let fresh = Arc::new(self.compile_script(script)?);
                self.cache.insert(script, fresh.clone());
                fresh
            }
        } else {
            Arc::new(self.compile_script(script)?)
        };

        let Some(watchdog_guard) = self.watchdog.arm(timeout) else {
            return Err(error_payload(
                "runtime_error",
                format!("sandbox: too many concurrent executions (max {MAX_CONCURRENT_EXECS})"),
            ));
        };

        let mut engine_state = compiled.engine_state.clone();
        let interrupt = watchdog_guard.interrupt.clone();
        engine_state.set_signals(Signals::new(interrupt.clone()));

        let debug_tripped = if compiled.needs_debugger {
            let tripped = Arc::new(AtomicU8::new(ALLOC_OK));
            // Give this execution its own isolated `Arc<Mutex<Box<dyn Debugger>>>` so
            // activating the debugger never mutates shared or cached `EngineState`s.
            engine_state.debugger = Arc::new(Mutex::new(Box::new(NoopDebugger)));
            let _ = engine_state.activate_debugger(Box::new(AllocDebugger {
                interrupt: interrupt.clone(),
                tripped: tripped.clone(),
            }));
            Some(tripped)
        } else {
            engine_state.debugger = self.audit_table.noop_debugger(watchdog_guard.idx);
            None
        };

        let audit_token = Arc::as_ptr(&engine_state.debugger) as usize;
        let audit_slot_guard = self.audit_table.activate(watchdog_guard.idx, audit_token);
        let cpu_start_us = thread_cpu_time_us();

        let alloc_scope = if debug_tripped.is_none() {
            Some(AllocGuardScope::enter(interrupt))
        } else {
            None
        };

        let nu_inputs = match inputs {
            Some(val) => json_to_nu_owned(val, Span::unknown()),
            None => self.empty_inputs.clone(),
        };
        let nu_cache = self.session_store.snapshot_record(&self.empty_inputs);
        let inputs_var_id = self.inputs_var_id;
        let cache_var_id = self.cache_var_id;
        let _main_audit_guard = AuditThreadGuard::enter(Some(audit_slot_guard.handle()));

        let eval_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut stack = Stack::new();
            stack.add_var(inputs_var_id, nu_inputs);
            stack.add_var(cache_var_id, nu_cache);
            let pipeline = if debug_tripped.is_some() {
                eval_block::<WithDebug>(
                    &engine_state,
                    &mut stack,
                    &compiled.block,
                    PipelineData::empty(),
                )
            } else {
                eval_block::<AllocGuard>(
                    &engine_state,
                    &mut stack,
                    &compiled.block,
                    PipelineData::empty(),
                )
            };

            if let Some(tripped) = &debug_tripped {
                if let Some(reason) = alloc_reason_message(tripped.load(Ordering::Acquire)) {
                    return Err(EvalError::MemoryLimit(reason));
                }
            } else if let Some(scope) = &alloc_scope {
                if let Some(reason) = scope.take_tripped() {
                    return Err(EvalError::MemoryLimit(reason));
                }
            }

            match pipeline {
                Ok(data) => {
                    write_pipeline_json_bounded(data.body, compiled.span, MAX_OUTPUT_BYTES)
                        .map_err(|err| match err {
                            PipelineJsonError::Shell(e) => EvalError::Shell(e),
                            PipelineJsonError::Serialize(s) => EvalError::Serialize(s),
                        })
                }
                Err(err) => Err(EvalError::Shell(err)),
            }
        }));
        let was_timed_out = watchdog_guard.timed_out.load(Ordering::Acquire);
        drop(alloc_scope);
        drop(_main_audit_guard);

        let result = match eval_res {
            Ok(out) => out,
            Err(payload) => {
                let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                    (*s).to_string()
                } else if let Some(s) = payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "internal panic during script evaluation".to_string()
                };
                Err(EvalError::Panic(msg))
            }
        };

        let elapsed = started.elapsed();
        let elapsed_ms = elapsed.as_millis();
        let cpu_time_us = thread_cpu_time_us().saturating_sub(cpu_start_us);
        let limit_ms = timeout.as_millis() as u64;

        if was_timed_out && !matches!(result, Err(EvalError::MemoryLimit(_))) {
            drop(audit_slot_guard);
            drop(watchdog_guard);
            self.timeouts.fetch_add(1, Ordering::Relaxed);
            return Err(timeout_error_payload(limit_ms, elapsed_ms as u64));
        }

        let outcome = match result {
            Ok((json, value, truncated)) => {
                let audit = audit_slot_guard.snapshot(
                    json.len(),
                    elapsed_ms,
                    cpu_time_us,
                    self.session_store.len(),
                    truncated,
                );
                Ok(ExecOutcome {
                    value,
                    json,
                    truncated,
                    elapsed_ms,
                    audit,
                })
            }
            Err(EvalError::MemoryLimit(msg)) => Err(error_payload("runtime_error", msg.to_string())),
            Err(EvalError::Panic(msg)) => Err(error_payload(
                "runtime_error",
                format!("sandbox: recovered from internal panic: {msg}"),
            )),
            Err(EvalError::Shell(ref err))
                if matches!(err, ShellError::Interrupted { .. })
                    || (elapsed >= timeout && is_interrupted_shell_error(err)) =>
            {
                self.timeouts.fetch_add(1, Ordering::Relaxed);
                Err(timeout_error_payload(limit_ms, elapsed_ms as u64))
            }
            Err(EvalError::Shell(err)) => Err(shell_error_payload(&err, script)),
            Err(EvalError::Serialize(msg)) => {
                Err(error_payload("runtime_error", format!("serialize: {msg}")))
            }
        };

        drop(audit_slot_guard);
        drop(watchdog_guard);
        outcome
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

fn timeout_error_payload(limit_ms: u64, elapsed_ms: u64) -> anyhow::Error {
    anyhow!(
        "{}",
        serde_json::json!({
            "kind": "timeout",
            "limit_ms": limit_ms,
            "elapsed_ms": elapsed_ms,
            "message": format!("timeout: script exceeded {limit_ms}ms"),
            "hint": "Use par-each for independent API calls, filter/limit payloads earlier, or raise --timeout-secs / NUCAGE_TIMEOUT_SECS.",
        })
    )
}

fn is_interrupted_shell_error(err: &ShellError) -> bool {
    if matches!(err, ShellError::Interrupted { .. }) {
        return true;
    }
    diagnostic_contains_interrupted(err)
}

fn diagnostic_contains_interrupted(diag: &dyn miette::Diagnostic) -> bool {
    if diag
        .code()
        .map(|c| c.to_string())
        .as_deref()
        == Some("nu::shell::interrupted")
    {
        return true;
    }
    if diag.to_string().contains("Operation interrupted") {
        return true;
    }
    if let Some(related) = diag.related() {
        for child in related {
            if diagnostic_contains_interrupted(child) {
                return true;
            }
        }
    }
    if let Some(src) = diag.diagnostic_source() {
        if diagnostic_contains_interrupted(src) {
            return true;
        }
    }
    let mut cur = diag.source();
    while let Some(src) = cur {
        if src.to_string().contains("Operation interrupted") {
            return true;
        }
        cur = src.source();
    }
    false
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

const DOLLAR_IN_WHERE_HELP: &str =
    "Do not use $in inside where. Use bare column names (where status == \"open\") or a closure (where {|r| $r.status == \"open\"}).";
const EMPTY_MATH_HELP: &str =
    "Empty list passed to math command. Guard with: if ($rows | is-empty) { 0 } else { $rows | math sum } (or $rows | append 0 | math sum).";
const MISSING_COLUMN_HELP: &str =
    "Field may be missing or null on some rows. Use optional access ($row.field? | default 0) or inspect keys with '| first | columns'.";

fn try_parse_structured_error_json(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if !trimmed.starts_with('{') {
        return None;
    }
    let parsed: JsonValue = serde_json::from_str(trimmed).ok()?;
    let kind = parsed.get("kind").and_then(JsonValue::as_str)?;
    if matches!(kind, "rate_limited" | "sandbox_error") {
        Some(trimmed.to_string())
    } else {
        None
    }
}

fn extract_structured_error_from_shell(error: &ShellError) -> Option<String> {
    match error {
        ShellError::GenericError { msg, inner, .. } => {
            if let Some(json) = try_parse_structured_error_json(msg) {
                return Some(json);
            }
            for child in inner {
                if let Some(json) = extract_structured_error_from_shell(child) {
                    return Some(json);
                }
            }
            None
        }
        ShellError::LabeledError(labeled) => {
            if let Some(json) = try_parse_structured_error_json(&labeled.msg) {
                return Some(json);
            }
            for label in labeled.labels.iter() {
                if let Some(json) = try_parse_structured_error_json(&label.text) {
                    return Some(json);
                }
            }
            for child in labeled.inner.iter() {
                if let Some(json) = extract_structured_error_from_shell(child) {
                    return Some(json);
                }
            }
            None
        }
        _ => None,
    }
}

fn extract_structured_error_from_diag(diag: &JsonValue) -> Option<String> {
    if let Some(msg) = diag.get("message").and_then(JsonValue::as_str) {
        if let Some(json) = try_parse_structured_error_json(msg) {
            return Some(json);
        }
    }
    if let Some(labels) = diag.get("labels").and_then(JsonValue::as_array) {
        for label in labels {
            if let Some(text) = label.get("label").and_then(JsonValue::as_str) {
                if let Some(json) = try_parse_structured_error_json(text) {
                    return Some(json);
                }
            }
        }
    }
    if let Some(related) = diag.get("related").and_then(JsonValue::as_array) {
        for child in related {
            if let Some(json) = extract_structured_error_from_diag(child) {
                return Some(json);
            }
        }
    }
    None
}

fn has_missing_dollar_in(diag: &JsonValue) -> bool {
    let is_var_not_found =
        diag.get("code").and_then(JsonValue::as_str) == Some("nu::shell::variable_not_found");
    let has_in_snippet = diag
        .get("labels")
        .and_then(JsonValue::as_array)
        .is_some_and(|labels| {
            labels.iter().any(|label| {
                label
                    .get("snippet")
                    .and_then(JsonValue::as_str)
                    .map(str::trim)
                    == Some("$in")
            })
        });
    if is_var_not_found && has_in_snippet {
        return true;
    }
    diag.get("related")
        .and_then(JsonValue::as_array)
        .is_some_and(|rel| rel.iter().any(has_missing_dollar_in))
}

fn contains_math_agg_name(text: &str) -> bool {
    text.contains("math sum")
        || text.contains("math avg")
        || text.contains("math min")
        || text.contains("math max")
        || text.contains("math median")
}

fn label_near_math_agg(label: &JsonValue, script: &str) -> bool {
    if let Some(snippet) = label.get("snippet").and_then(JsonValue::as_str) {
        if contains_math_agg_name(snippet) || snippet.trim() == "math" {
            return true;
        }
    }
    if let Some(offset) = label.get("offset").and_then(JsonValue::as_u64) {
        let off = (offset as usize).min(script.len());
        let mut start = off;
        while start > 0 && !script.is_char_boundary(start) {
            start -= 1;
        }
        // Look at the enclosing line/statement window around the label.
        let line_start = script[..start]
            .rfind(['\n', ';'])
            .map(|i| i + 1)
            .unwrap_or(0);
        let line_end = script[start..]
            .find(['\n', ';'])
            .map(|i| start + i)
            .unwrap_or(script.len());
        if contains_math_agg_name(&script[line_start..line_end]) {
            return true;
        }
    }
    false
}

fn has_empty_math_error(diag: &JsonValue, script: &str) -> bool {
    let code = diag.get("code").and_then(JsonValue::as_str).unwrap_or("");
    let message_lower = diag
        .get("message")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let labels = diag.get("labels").and_then(JsonValue::as_array);

    let is_empty_like_code = matches!(
        code,
        "nu::shell::empty_input"
            | "nu::shell::incompatible_parameters_single"
            | "nu::shell::only_supports_this_input_type"
            | "nu::shell::cant_convert"
            | "nu::shell::type_mismatch"
            | "nu::shell::pipeline_mismatch"
            | "nu::shell::unsupported_input"
    );

    let mentions_empty_or_nothing = message_lower.contains("empty")
        || message_lower.contains("nothing")
        || message_lower.contains("list<any>")
        || labels.is_some_and(|ls| {
            ls.iter().any(|l| {
                l.get("label")
                    .and_then(JsonValue::as_str)
                    .map(|s| s.to_ascii_lowercase())
                    .is_some_and(|s| {
                        s.contains("empty") || s.contains("nothing") || s.contains("list<any>")
                    })
            })
        });

    let mentions_math = contains_math_agg_name(&message_lower)
        || labels.is_some_and(|ls| ls.iter().any(|l| label_near_math_agg(l, script)));

    if mentions_math && (is_empty_like_code || mentions_empty_or_nothing) {
        return true;
    }

    diag.get("related")
        .and_then(JsonValue::as_array)
        .is_some_and(|rel| rel.iter().any(|child| has_empty_math_error(child, script)))
}

fn has_missing_column_error(diag: &JsonValue) -> bool {
    if matches!(
        diag.get("code").and_then(JsonValue::as_str),
        Some(
            "nu::shell::column_not_found"
                | "nu::shell::cant_find_column"
                | "nu::shell::incompatible_path_access"
        )
    ) {
        return true;
    }
    diag.get("related")
        .and_then(JsonValue::as_array)
        .is_some_and(|rel| rel.iter().any(has_missing_column_error))
}

fn shell_error_payload(error: &ShellError, script: &str) -> anyhow::Error {
    if let Some(structured) = extract_structured_error_from_shell(error) {
        return anyhow!("{structured}");
    }
    let diag = diagnostic_to_json(error, script);
    if let Some(structured) = extract_structured_error_from_diag(&diag) {
        return anyhow!("{structured}");
    }

    let add_dollar_in_help = has_missing_dollar_in(&diag);
    let is_empty_math = has_empty_math_error(&diag, script);
    let is_missing_col = has_missing_column_error(&diag);

    let mut payload = match diag {
        JsonValue::Object(map) => map,
        _ => Map::new(),
    };
    if is_empty_math {
        payload.insert("help".into(), JsonValue::String(EMPTY_MATH_HELP.to_string()));
    } else if is_missing_col {
        let help_is_empty = payload
            .get("help")
            .and_then(JsonValue::as_str)
            .is_none_or(str::is_empty);
        if help_is_empty {
            payload.insert(
                "help".into(),
                JsonValue::String(MISSING_COLUMN_HELP.to_string()),
            );
        }
    }
    if add_dollar_in_help {
        let help = match payload.get("help").and_then(JsonValue::as_str) {
            Some(existing) if !existing.is_empty() => format!("{existing} {DOLLAR_IN_WHERE_HELP}"),
            _ => DOLLAR_IN_WHERE_HELP.to_string(),
        };
        payload.insert("help".into(), JsonValue::String(help));
    }
    payload.insert("kind".into(), JsonValue::String("runtime_error".into()));
    anyhow!("{}", JsonValue::Object(payload))
}

/// Zero-alloc scan rejecting pathologically deep delimiter nesting (e.g. 200+
/// nested `((...))`) before invoking `nu_parser::parse` so deep syntax bombs
/// return a clean JSON error instead of overflowing the parser's native stack.
///
/// Properly skips Nushell raw strings (`r#*'...'#*`), only starts quoted strings
/// at token boundaries (so barewords like `it's` cannot blind the scanner),
/// continues tracking delimiters inside interpolated strings (`$"..."`/`$'...'`),
/// and enforces an unbreakable raw-byte nesting backstop (`max_depth * 2`).
fn exceeds_nesting_limit(bytes: &[u8], max_depth: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut raw_depth = 0usize;
    let raw_limit = max_depth.saturating_mul(2);
    let mut in_quote: Option<(u8, bool)> = None; // (quote_byte, is_interpolated)
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];

        // Unbreakable raw delimiter backstop: prevents any lexer/quote confusion
        // from smuggling thousands of nested parens/brackets into `nu_parser::parse`.
        match b {
            b'(' | b'{' | b'[' => {
                raw_depth += 1;
                if raw_depth > raw_limit {
                    return Some(raw_depth);
                }
            }
            b')' | b'}' | b']' => {
                raw_depth = raw_depth.saturating_sub(1);
            }
            _ => {}
        }

        if let Some((q, interpolated)) = in_quote {
            if b == b'\\' && q == b'"' {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            } else if interpolated {
                match b {
                    b'(' | b'{' | b'[' => {
                        depth += 1;
                        if depth > max_depth {
                            return Some(depth);
                        }
                    }
                    b')' | b'}' | b']' => {
                        depth = depth.saturating_sub(1);
                    }
                    _ => {}
                }
            }
            i += 1;
            continue;
        }

        // Skip Nushell raw strings: `r'...'`, `r#'...'#`, `r##'...'##`, ...
        if b == b'r' && (i == 0 || !is_nu_ident_byte(bytes[i - 1])) {
            let mut hashes = 0usize;
            while bytes.get(i + 1 + hashes) == Some(&b'#') {
                hashes += 1;
            }
            if bytes.get(i + 1 + hashes) == Some(&b'\'') {
                i += 2 + hashes;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        let mut matched = 0usize;
                        while matched < hashes && bytes.get(i + 1 + matched) == Some(&b'#') {
                            matched += 1;
                        }
                        if matched == hashes {
                            i += 1 + hashes;
                            break;
                        }
                    }
                    i += 1;
                }
                continue;
            }
        }

        // Interpolated string start: `$"..."` or `$'...'`
        if b == b'$' && matches!(bytes.get(i + 1), Some(b'"' | b'\'')) {
            in_quote = Some((bytes[i + 1], true));
            i += 2;
            continue;
        }

        match b {
            b'"' | b'\'' | b'`' if i == 0 || !is_nu_ident_byte(bytes[i - 1]) => {
                in_quote = Some((b, false));
            }
            b'#' => {
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
                continue;
            }
            b'(' | b'{' | b'[' => {
                depth += 1;
                if depth > max_depth {
                    return Some(depth);
                }
            }
            b')' | b'}' | b']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
        i += 1;
    }
    None
}

#[inline]
fn is_nu_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

#[inline]
fn match_word_at(bytes: &[u8], idx: usize, word: &[u8], allow_trailing_hyphen: bool) -> bool {
    if !bytes[idx..].starts_with(word) {
        return false;
    }
    if idx > 0 && is_nu_ident_byte(bytes[idx - 1]) {
        return false;
    }
    if let Some(&after) = bytes.get(idx + word.len()) {
        if after.is_ascii_alphanumeric()
            || after == b'_'
            || (!allow_trailing_hyphen && after == b'-')
        {
            return false;
        }
    }
    true
}

/// Fast zero-alloc ASCII pre-filter: returns `false` ONLY when it is
/// mathematically impossible for `check_blocked_bytes` to find any redirection
/// or blocked command head (`use`, `source`, `source-env`, `module`, `extern`,
/// `export`, `export-env`, `overlay`, `plugin use`, `open`, `save`, `cd`).
fn might_contain_blocked_construct(bytes: &[u8]) -> bool {
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'>' => return true,
            b'c' if match_word_at(bytes, i, b"cd", false) => return true,
            b'u' if match_word_at(bytes, i, b"use", false) => return true,
            b'o' if match_word_at(bytes, i, b"open", false)
                || match_word_at(bytes, i, b"overlay", false) =>
            {
                return true;
            }
            b's' if match_word_at(bytes, i, b"save", false)
                || match_word_at(bytes, i, b"source", true) =>
            {
                return true;
            }
            b'm' if match_word_at(bytes, i, b"module", false) => return true,
            b'e' if match_word_at(bytes, i, b"extern", false)
                || match_word_at(bytes, i, b"export", true) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

/// Reject file-loading, module/overlay, and file-redirection constructs using
/// a zero-alloc fast filter backed by Nushell's own lexer recursively across
/// `;`, `|`, `\n`, `\r`, `=`, `(...)`, `{...}`, `[...]`, and interpolated strings.
fn blocked_source(script: &str) -> Option<&'static str> {
    let bytes = script.as_bytes();
    if !might_contain_blocked_construct(bytes) {
        return None;
    }
    check_blocked_bytes(bytes, true)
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
        let inner = trim_whitespace_bytes(&raw[1..raw.len() - 1]);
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

fn trim_whitespace_bytes(bytes: &[u8]) -> &[u8] {
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.trim().as_bytes();
    }
    let mut b = bytes;
    while let Some(&first) = b.first() {
        if first.is_ascii_whitespace() {
            b = &b[1..];
        } else {
            break;
        }
    }
    while let Some(&last) = b.last() {
        if last.is_ascii_whitespace() {
            b = &b[..b.len() - 1];
        } else {
            break;
        }
    }
    b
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

    // Verify every non-empty line starts with a record key (`k:` or `k :`) or spread (`...`).
    // This prevents hiding a blocked statement on line 2 of `{ a: 1\nopen /etc/passwd }`.
    let mut saw_any = false;
    let mut line_items: Vec<&[u8]> = Vec::new();
    let check_line = |items: &[&[u8]]| -> bool {
        if items.is_empty() {
            return true;
        }
        let first = items[0];
        first.ends_with(b":")
            || first.starts_with(b"...")
            || items.get(1).copied() == Some(b":")
    };

    for tok in &tokens {
        match tok.contents {
            TokenContents::Eol => {
                if !check_line(&line_items) {
                    return false;
                }
                line_items.clear();
            }
            TokenContents::Item => {
                if let Some(raw) = body.get(tok.span.start..tok.span.end) {
                    saw_any = true;
                    line_items.push(raw);
                }
            }
            TokenContents::Comment => {}
            _ => return false,
        }
    }
    saw_any && check_line(&line_items)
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
        PipelineRedirection::Single { target, .. } => {
            matches!(target, RedirectionTarget::File { .. })
        }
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
        let msg = payload["message"].as_str().unwrap();
        assert_eq!(payload["kind"], "sandbox_error");
        assert!(msg.contains("blocked external call 'acme/api'"), "{err}");
        assert!(msg.contains("quote it: \"acme/api\""), "{err}");

        let err2 = sandbox().execute("if true { ^ls }").unwrap_err().to_string();
        let payload2: JsonValue = serde_json::from_str(&err2).unwrap();
        assert_eq!(payload2["kind"], "sandbox_error");
        assert!(err2.contains("blocked external call 'ls'"), "{err2}");
    }

    #[test]
    fn unquoted_string_names_the_offending_token() {
        let err = sandbox().execute("acme/api").unwrap_err().to_string();
        let payload: JsonValue = serde_json::from_str(&err).unwrap();
        let msg = payload["message"].as_str().unwrap();
        assert!(msg.contains("blocked external call 'acme/api'"), "{err}");
        assert!(msg.contains("quote it: \"acme/api\""), "{err}");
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
        for (name, id) in sandbox.parse_engine.get_decls_sorted(false) {
            let category = sandbox.parse_engine.get_decl(id).signature().category;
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

    #[test]
    fn nested_timeout_returns_structured_timeout_payload() {
        let sb = sandbox();
        for script in [
            "mut x = 0; loop { $x = $x + 1 }",
            "0..5000000 | each {|x| $x * 2 } | length",
        ] {
            let err = sb
                .execute_with_timeout(script, Duration::from_millis(60))
                .unwrap_err()
                .to_string();
            let payload: JsonValue = serde_json::from_str(&err).unwrap();
            assert_eq!(payload["kind"], "timeout", "{script} => {err}");
            assert_eq!(payload["limit_ms"], 60, "{script} => {err}");
            assert!(payload["elapsed_ms"].as_u64().is_some(), "{err}");
            assert!(
                payload["message"]
                    .as_str()
                    .unwrap()
                    .contains("timeout: script exceeded 60ms"),
                "{err}"
            );
            assert!(
                payload["hint"].as_str().unwrap().contains("par-each"),
                "{err}"
            );
        }
    }

    #[test]
    fn inputs_binding_is_isolated_cached_and_readonly() {
        let sb = sandbox();
        let empty = sb.execute("$inputs").unwrap();
        assert_eq!(empty.json, "{}");

        let script = "$inputs.items | par-each --keep-order {|x| $x * $inputs.scale }";
        let out1 = sb
            .execute_with_options(
                script,
                ExecOptions {
                    timeout: None,
                    inputs: Some(serde_json::json!({ "items": [1, 2, 3], "scale": 10 })),
                },
            )
            .unwrap();
        assert_eq!(out1.json, "[10,20,30]");

        // Same cached script with a different inputs payload must stay isolated.
        let out2 = sb
            .execute_with_options(
                script,
                ExecOptions {
                    timeout: None,
                    inputs: Some(serde_json::json!({ "items": [4, 5], "scale": 2 })),
                },
            )
            .unwrap();
        assert_eq!(out2.json, "[8,10]");
        assert!(sb.stats().cache_hits >= 1);

        // `$inputs` is immutable (read-only).
        let err = sb.execute("$inputs = {a: 1}").unwrap_err().to_string();
        let payload: JsonValue = serde_json::from_str(&err).unwrap();
        assert_eq!(payload["kind"], "parse_error", "{err}");
    }

    #[test]
    fn empty_math_and_missing_column_errors_have_helpful_hints() {
        let sb = sandbox();
        for script in [
            "[] | math sum",
            "[] | math avg",
            "[] | math min",
            "[] | math max",
            "[] | math median",
            "[{a: 1}] | where a > 99 | get a | math sum",
        ] {
            let err = sb.execute(script).unwrap_err().to_string();
            let payload: JsonValue = serde_json::from_str(&err).unwrap();
            assert_eq!(payload["kind"], "runtime_error", "{script} => {err}");
            assert_eq!(
                payload["help"].as_str(),
                Some(EMPTY_MATH_HELP),
                "{script} => {err}"
            );
        }

        for script in [
            "[{a: 1}, {a: 2}] | sort-by foo",
            "[{a: 1}] | get missing_col",
            "[{a: 1}] | each {|r| $r.missing_col}",
        ] {
            let err = sb.execute(script).unwrap_err().to_string();
            let payload: JsonValue = serde_json::from_str(&err).unwrap();
            assert_eq!(payload["kind"], "runtime_error", "{script} => {err}");
            let help = payload["help"].as_str().unwrap_or("");
            assert!(
                help.contains("optional access") || help.contains("$row.field?"),
                "{script} => {err}"
            );
        }
    }

    #[test]
    fn structured_rate_limited_and_sandbox_errors_pass_through() {
        let rl = serde_json::json!({
            "kind": "rate_limited",
            "upstream": "github",
            "status": 403,
            "reset_in_secs": 1200,
            "remaining": 0,
            "hint": "Set an auth token header"
        })
        .to_string();
        let err = ShellError::GenericError {
            error: "github get-repo failed".into(),
            msg: rl.clone(),
            span: Some(Span::new(0, 6)),
            help: None,
            inner: vec![],
        };
        let rendered = shell_error_payload(&err, "github get-repo").to_string();
        let parsed: JsonValue = serde_json::from_str(&rendered).unwrap();
        assert_eq!(parsed["kind"], "rate_limited");
        assert_eq!(parsed["upstream"], "github");
        assert_eq!(parsed["status"], 403);

        let sb_err = serde_json::json!({
            "kind": "sandbox_error",
            "message": "sandbox: host not allowlisted"
        })
        .to_string();
        let nested = ShellError::GenericError {
            error: "outer".into(),
            msg: "wrapper".into(),
            span: Some(Span::new(0, 4)),
            help: None,
            inner: vec![ShellError::GenericError {
                error: "http get failed".into(),
                msg: sb_err,
                span: Some(Span::new(0, 4)),
                help: None,
                inner: vec![],
            }],
        };
        let rendered2 = shell_error_payload(&nested, "http get").to_string();
        let parsed2: JsonValue = serde_json::from_str(&rendered2).unwrap();
        assert_eq!(parsed2["kind"], "sandbox_error");
        assert_eq!(parsed2["message"], "sandbox: host not allowlisted");
    }

    #[test]
    fn http_get_is_blocked_by_default() {
        let err = sandbox()
            .execute("http get \"http://127.0.0.1:1/test\"")
            .unwrap_err()
            .to_string();
        let payload: JsonValue = serde_json::from_str(&err).unwrap();
        assert_eq!(payload["kind"], "sandbox_error", "{err}");
    }

    #[test]
    fn exec_outcome_includes_audit_fields() {
        let out = sandbox().execute("[1 2 3] | math sum").unwrap();
        assert_eq!(out.json, "6");
        assert_eq!(out.audit.upstream_calls, 0);
        assert!(out.audit.hosts.is_empty());
        assert_eq!(out.audit.response_bytes, 0);
        assert_eq!(out.audit.output_bytes, out.json.len());
        assert!(!out.audit.truncated);
    }

    #[test]
    fn io_par_each_defaults_and_caps_threads_safely() {
        let out = sandbox()
            .execute("[1 2 3 4 5 6] | par-each --keep-order {|x| $x * 3 }")
            .unwrap();
        assert_eq!(out.json, "[3,6,9,12,15,18]");

        let out_high = sandbox()
            .execute("[1 2 3 4] | par-each --threads 9999 --keep-order {|x| $x + 1 }")
            .unwrap();
        assert_eq!(out_high.json, "[2,3,4,5]");

        let out_low = sandbox()
            .execute("[1 2 3] | par-each -t 0 -k {|x| $x * 10 }")
            .unwrap();
        assert_eq!(out_low.json, "[10,20,30]");

        let out_neg = sandbox()
            .execute("[1 2 3] | par-each -t (-5) -k {|x| $x + 5 }")
            .unwrap();
        assert_eq!(out_neg.json, "[6,7,8]");

        // AllocDebugger still stops allocation bombs inside par-each.
        let bomb = sandbox().execute(
            r#"[1 2] | par-each {|_| mut s = "aaaaaaaaaa"; for _ in 1..25 { $s = $s + $s }; $s | str length }"#,
        );
        assert!(bomb.is_err(), "par-each alloc bomb should be blocked");
    }

    #[test]
    fn session_cache_set_get_dollar_cache_list_drop_clear() {
        let sb = sandbox();

        // Empty `$cache` is `{}` and read-only.
        let empty = sb.execute("$cache").unwrap();
        assert_eq!(empty.json, "{}");
        assert_eq!(empty.audit.session_keys, 0);
        assert!(sb.session_keys().is_empty());
        assert_eq!(sb.session_bytes(), 0);

        let mutate_err = sb.execute("$cache = {a: 1}").unwrap_err().to_string();
        let mutate_payload: JsonValue = serde_json::from_str(&mutate_err).unwrap();
        assert_eq!(mutate_payload["kind"], "parse_error", "{mutate_err}");

        // Invalid keys are rejected.
        for bad_key in ["", "has space", "bad.dot", "a/b", &"x".repeat(65)] {
            let script = format!("[1 2 3] | cache set \"{bad_key}\"");
            assert!(sb.execute(&script).is_err(), "should reject key `{bad_key}`");
        }

        // Turn 1: stash upstream table into `$cache` and inspect compact schema summary.
        let set_out = sb
            .execute("github list-prs --repo \"acme/api\" --state open | cache set open_prs")
            .unwrap();
        assert_eq!(set_out.value["key"], "open_prs");
        assert_eq!(set_out.value["type"], "table");
        let rows = set_out.value["rows"].as_u64().unwrap();
        assert!(rows > 0);
        let cols = set_out.value["cols"].as_array().unwrap();
        assert!(!cols.is_empty());
        assert!(set_out.value["approx_bytes"].as_u64().unwrap() > 0);
        let preview = set_out.value["preview"].as_str().unwrap();
        assert!(!preview.is_empty());
        assert!(preview.chars().count() <= SESSION_PREVIEW_MAX_CHARS);
        assert_eq!(set_out.audit.session_keys, 1);
        assert_eq!(sb.session_keys(), vec!["open_prs".to_string()]);
        assert!(sb.session_bytes() > 0);

        // Turn 2: query `$cache.open_prs` and `cache get open_prs` with zero upstream re-fetch.
        let calls_before = sb.registry().call_count();
        let q1 = sb.execute("$cache.open_prs | length").unwrap();
        assert_eq!(q1.value.as_u64(), Some(rows));
        assert_eq!(sb.registry().call_count(), calls_before);

        let q2 = sb.execute("cache get open_prs | length").unwrap();
        assert_eq!(q2.value.as_u64(), Some(rows));
        assert_eq!(sb.registry().call_count(), calls_before);

        // Add a second key (and verify long preview gets cleanly truncated <= 256 chars).
        let long_str = "z".repeat(1000);
        let set2 = sb
            .execute(&format!("{{note: \"{long_str}\", n: 42}} | cache set alpha_rec"))
            .unwrap();
        assert_eq!(set2.value["key"], "alpha_rec");
        assert_eq!(set2.value["type"], "record");
        assert_eq!(set2.value["rows"], 1);
        assert_eq!(set2.audit.session_keys, 2);
        let p2 = set2.value["preview"].as_str().unwrap();
        assert!(p2.chars().count() <= SESSION_PREVIEW_MAX_CHARS);
        assert!(p2.ends_with("..."), "{p2}");

        // Same compiled script reading `$cache.alpha_rec.n` updates after key overwrite (script cache hit + fresh `$cache`).
        let read_script = "$cache.alpha_rec.n";
        assert_eq!(sb.execute(read_script).unwrap().json, "42");
        sb.execute("{note: \"ok\", n: 99} | cache set alpha_rec")
            .unwrap();
        assert_eq!(sb.execute(read_script).unwrap().json, "99");
        assert!(sb.stats().cache_hits >= 1);

        // `cache list` returns sorted table of `{key, type, rows, approx_bytes}`.
        let listed = sb.execute("cache list").unwrap();
        let arr = listed.value.as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["key"], "alpha_rec");
        assert_eq!(arr[0]["type"], "record");
        assert_eq!(arr[1]["key"], "open_prs");
        assert_eq!(arr[1]["type"], "table");

        // Missing key error lists available keys.
        let missing_err = sb.execute("cache get nope").unwrap_err().to_string();
        assert!(missing_err.contains("alpha_rec"), "{missing_err}");
        assert!(missing_err.contains("open_prs"), "{missing_err}");

        // `cache drop` removes one key.
        let drop1 = sb.execute("cache drop alpha_rec").unwrap();
        assert_eq!(drop1.value, serde_json::json!({"dropped": true, "key": "alpha_rec"}));
        assert_eq!(drop1.audit.session_keys, 1);
        let drop_again = sb.execute("cache drop alpha_rec").unwrap();
        assert_eq!(
            drop_again.value,
            serde_json::json!({"dropped": false, "key": "alpha_rec"})
        );

        // `cache clear` empties everything.
        let cleared = sb.execute("cache clear").unwrap();
        assert_eq!(cleared.value, serde_json::json!({"cleared": 1}));
        assert_eq!(cleared.audit.session_keys, 0);
        assert!(sb.session_keys().is_empty());
        assert_eq!(sb.session_bytes(), 0);
        assert_eq!(sb.execute("$cache").unwrap().json, "{}");
    }

    #[test]
    fn session_cache_save_and_load_roundtrip_and_perms() {
        let sb1 = sandbox();
        sb1.execute("[{id: 1, name: \"alice\"}, {id: 2, name: \"bob\"}] | cache set users")
            .unwrap();
        sb1.execute("{count: 2, active: true} | cache set meta")
            .unwrap();

        let dir = std::env::temp_dir().join(format!(
            "nucage-session-test-{}-{}",
            std::process::id(),
            SESSION_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let path = dir.join("session.json");
        sb1.save_session(&path).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "session file must be 0600, got {mode:o}");
        }

        let sb2 = sandbox();
        let loaded = sb2.load_session(&path).unwrap();
        assert_eq!(loaded, 2);
        assert_eq!(
            sb2.session_keys(),
            vec!["meta".to_string(), "users".to_string()]
        );
        assert_eq!(sb2.execute("$cache.users | length").unwrap().json, "2");
        assert_eq!(
            sb2.execute("cache get users | where id == 2 | first | get name")
                .unwrap()
                .json,
            "\"bob\""
        );
        assert_eq!(sb2.execute("$cache.meta.active").unwrap().json, "true");

        // Reject invalid non-object JSON.
        let bad_path = dir.join("bad.json");
        fs::write(&bad_path, "[1, 2, 3]").unwrap();
        assert!(sb2.load_session(&bad_path).is_err());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn session_cache_memory_cap_and_lru_eviction() {
        let sb = sandbox();

        // Single entry > 16 MiB must be rejected cleanly without polluting the cache.
        // 4500 strings of 4096 bytes each ~= 18.4 MiB (> 16 MiB entry cap).
        let huge_script =
            "let chunk = (0..256 | each {|_| \"0123456789abcdef\"} | str join); 0..4500 | each {|_| $chunk} | cache set too_big";
        let err = sb.execute(huge_script).unwrap_err().to_string();
        assert!(
            err.contains("16 MiB") || err.contains("memory limit"),
            "{err}"
        );
        assert!(sb.session_keys().is_empty());

        // LRU total byte cap (32 MiB): insert three ~12 MiB entries; touching `k1`
        // before inserting `k3` must evict `k2` (least recently used) and keep total <= 32 MiB.
        let big_entry = |key: &str| {
            format!(
                "let chunk = (0..256 | each {{|_| \"0123456789abcdef\"}} | str join); 0..3000 | each {{|_| $chunk}} | cache set {key}"
            )
        };
        sb.execute(&big_entry("k1")).unwrap();
        sb.execute(&big_entry("k2")).unwrap();
        assert_eq!(sb.session_keys(), vec!["k1".to_string(), "k2".to_string()]);
        // Touch `k1` so `k2` becomes the LRU entry.
        let _ = sb.execute("cache get k1 | length").unwrap();
        sb.execute(&big_entry("k3")).unwrap();
        assert!(
            sb.session_bytes() <= SESSION_MAX_TOTAL_BYTES,
            "total bytes {} exceeded 32 MiB",
            sb.session_bytes()
        );
        let keys = sb.session_keys();
        assert!(keys.contains(&"k1".to_string()), "touched k1 kept: {keys:?}");
        assert!(keys.contains(&"k3".to_string()), "new k3 present: {keys:?}");
        assert!(!keys.contains(&"k2".to_string()), "LRU k2 evicted: {keys:?}");

        sb.execute("cache clear").unwrap();

        // Key count cap (64 keys): inserting 70 keys evicts oldest 6.
        for i in 0..70 {
            sb.execute(&format!("{i} | cache set k_{i:02}")).unwrap();
        }
        assert_eq!(sb.session_keys().len(), SESSION_MAX_KEYS);
        assert!(sb.execute("cache get k_00").is_err());
        assert_eq!(sb.execute("$cache.k_69").unwrap().json, "69");
    }

    #[test]
    fn exec_audit_tracks_cpu_time_cache_hits_and_session_keys() {
        let sb = sandbox();

        // CPU-bound loop must report positive thread CPU time on Linux.
        let busy = sb
            .execute("0..20000 | each {|x| $x * 2} | math sum")
            .unwrap();
        #[cfg(target_os = "linux")]
        assert!(
            busy.audit.cpu_time_us > 0,
            "expected cpu_time_us > 0 on Linux, got {}",
            busy.audit.cpu_time_us
        );
        assert_eq!(busy.audit.cache_hits, 0);
        assert_eq!(busy.audit.session_keys, 0);
        let audit_json = serde_json::to_value(&busy.audit).unwrap();
        assert!(audit_json.get("os_sandbox").is_none());

        // Direct `record_cache_hit()` inside an active AuditSlot increments `cache_hits`.
        let guard = sb.audit_table.activate(0, 12345);
        {
            let _thread = AuditThreadGuard::enter(Some(guard.handle()));
            record_cache_hit();
            record_cache_hit();
        }
        let snap = guard.snapshot(10, 1, 50, 3, false);
        assert_eq!(snap.cache_hits, 2);
        assert_eq!(snap.cpu_time_us, 50);
        assert_eq!(snap.session_keys, 3);
        drop(guard);

        // Stale handles after drop become no-ops and next execution resets cache_hits to 0.
        sb.execute("[1 2] | cache set s1").unwrap();
        let after = sb.execute("$cache.s1 | length").unwrap();
        assert_eq!(after.audit.cache_hits, 0);
        assert_eq!(after.audit.session_keys, 1);
    }

    #[test]
    fn http_get_paginate_and_cache_hits_via_with_host_http() {
        use std::io::{BufRead as _, BufReader, Write as _};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let server_base = base_url.clone();

        let server = thread::spawn(move || {
            for _ in 0..4 {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut req_line = String::new();
                let _ = reader.read_line(&mut req_line);
                loop {
                    let mut h = String::new();
                    if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" || h == "\n" {
                        break;
                    }
                }
                let path = req_line.split_whitespace().nth(1).unwrap_or("/");
                let (body, link_header) = if path == "/items?page=1" {
                    (
                        r#"[{"id":1},{"id":2}]"#,
                        Some(format!("<{server_base}/items?page=2>; rel=\"next\"")),
                    )
                } else if path == "/items?page=2" {
                    (
                        r#"[{"id":3},{"id":4}]"#,
                        Some(format!("<{server_base}/items?page=3>; rel=\"next\"")),
                    )
                } else {
                    (r#"[{"id":5}]"#, None)
                };
                let mut resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                    body.len()
                );
                if let Some(link) = link_header {
                    resp.push_str(&format!("Link: {link}\r\n"));
                }
                resp.push_str("\r\n");
                resp.push_str(body);
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });

        let registry = Arc::new(ToolRegistry::load(ToolRegistry::default_path()).unwrap());
        let catalog = Catalog::load(Catalog::default_path()).unwrap();
        let client = Arc::new(
            HostHttpClient::new(
                vec![format!("127.0.0.1:{}", addr.port())],
                true,
                Duration::from_secs(5),
                MAX_UPSTREAM_BYTES,
                4,
            )
            .unwrap()
            .with_cache_ttl(Some(Duration::from_secs(60))),
        );
        let sb = Sandbox::with_host_http(registry, catalog, Some(client), Duration::from_secs(5))
            .unwrap();

        // First call with --paginate --max-pages 2 fetches pages 1 & 2 (4 items).
        let script = format!("http get --paginate --max-pages 2 \"{base_url}/items?page=1\"");
        let out1 = sb.execute(&script).unwrap();
        assert_eq!(out1.json, "[{\"id\":1},{\"id\":2},{\"id\":3},{\"id\":4}]");
        assert_eq!(out1.audit.upstream_calls, 2);
        assert_eq!(out1.audit.cache_hits, 0);

        // Second identical call serves both pages from HTTP cache -> 0 upstream_calls, 2 cache_hits.
        let out2 = sb.execute(&script).unwrap();
        assert_eq!(out2.json, out1.json);
        assert_eq!(out2.audit.upstream_calls, 0);
        assert_eq!(out2.audit.cache_hits, 2);

        drop(sb);
        // Wake server thread if it's still waiting on remaining accepts.
        let _ = std::net::TcpStream::connect(addr);
        let _ = std::net::TcpStream::connect(addr);
        let _ = server.join();
    }
}
