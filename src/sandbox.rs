use crate::data::{Catalog, ToolDef, ToolRegistry};
use crate::value::{nu_to_json, write_pipeline_json_bounded, PipelineJsonError};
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
    BlockId, Category, IntoPipelineData, ParseError, PipelineData, PipelineExecutionData, RegId,
    ShellError, Signals, Signature, Span, SyntaxShape, Type, Value,
};
use serde::Serialize;
use serde_json::{Map, Value as JsonValue};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::io::Read as _;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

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
}

/// A tool from the upstream catalog, registered as a typed Nushell command.
///
/// Backed by a single `Arc<ApiCommandInner>` with pre-built `Signature` and
/// pre-classified `ParamSpec`s so `EngineState::clone()` / `ApiCommand::clone()`
/// performs a single atomic refcount increment regardless of catalog size.
#[derive(Clone)]
struct ApiCommand(Arc<ApiCommandInner>);

impl ApiCommand {
    fn new(def: ToolDef, registry: Arc<ToolRegistry>) -> Self {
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

#[derive(Debug)]
pub struct ExecOutcome {
    pub value: JsonValue,
    pub json: String,
    pub truncated: bool,
    pub elapsed_ms: u128,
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

struct WatchdogSlot {
    deadline_ms: AtomicU64,
    interrupt: Mutex<Option<Arc<AtomicBool>>>,
}

impl WatchdogSlot {
    fn new() -> Self {
        Self {
            deadline_ms: AtomicU64::new(SLOT_FREE),
            interrupt: Mutex::new(None),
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
}

impl Drop for WatchdogGuard {
    fn drop(&mut self) {
        let slot = &self.shared.slots[self.idx];
        slot.deadline_ms.store(SLOT_LOCKED, Ordering::Release);
        {
            let mut flag = slot.interrupt.lock().unwrap_or_else(|e| e.into_inner());
            *flag = None;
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
                                let guard = slot.interrupt.lock().unwrap_or_else(|e| e.into_inner());
                                if slot.deadline_ms.load(Ordering::Acquire) == d {
                                    if let Some(flag) = guard.as_ref() {
                                        flag.store(true, Ordering::Release);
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
                let now_ms = self.shared.epoch.elapsed().as_millis() as u64;
                let timeout_ms = (timeout.as_millis() as u64).max(1);
                let deadline = now_ms.saturating_add(timeout_ms).clamp(1, SLOT_LOCKED - 1);
                {
                    let mut flag = slot.interrupt.lock().unwrap_or_else(|e| e.into_inner());
                    *flag = Some(interrupt.clone());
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
    pub fn new(registry: Arc<ToolRegistry>, catalog: Catalog) -> Result<Self> {
        // Build from a bare EngineState instead of `nu_cmd_lang::create_default_context()`
        // so file-loading and module/overlay/extern declarations (`use`, `module`,
        // `overlay*`, `export*`, `extern`, `source`, `source-env`, `hide-env`, `scope*`)
        // never exist in the engine at all.
        let mut engine_state = EngineState::new();
        let mut config = nu_protocol::Config::default();
        config.use_ansi_coloring = nu_protocol::UseAnsiColoring::False;
        config.recursion_limit = RECURSION_LIMIT;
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
                nu_command::ParEach,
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
            };

            for def in &catalog.tools {
                working_set.add_decl(Box::new(ApiCommand::new(def.clone(), registry.clone())));
            }

            working_set.render()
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
        self.execute_impl(script, true, TIMEOUT)
    }

    pub fn execute_uncached(&self, script: &str) -> Result<ExecOutcome> {
        self.execute_impl(script, false, TIMEOUT)
    }

    pub fn execute_with_timeout(&self, script: &str, timeout: Duration) -> Result<ExecOutcome> {
        self.execute_impl(script, true, timeout)
    }

    fn execute_impl(
        &self,
        script: &str,
        use_cache: bool,
        timeout: Duration,
    ) -> Result<ExecOutcome> {
        self.exec_total.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        tracing::info!(script_bytes = script.len(), "execute_nu start");
        let result = self.execute_inner(script, use_cache, timeout, started);
        match &result {
            Ok(out) => {
                if out.truncated {
                    self.truncated_count.fetch_add(1, Ordering::Relaxed);
                }
                tracing::info!(
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    output_bytes = out.json.len(),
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
            None
        };

        let alloc_scope = if debug_tripped.is_none() {
            Some(AllocGuardScope::enter(interrupt))
        } else {
            None
        };

        let eval_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut stack = Stack::new();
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
        drop(alloc_scope);
        drop(watchdog_guard);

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

        match result {
            Ok((json, value, truncated)) => Ok(ExecOutcome {
                value,
                json,
                truncated,
                elapsed_ms: started.elapsed().as_millis(),
            }),
            Err(EvalError::MemoryLimit(msg)) => Err(error_payload("runtime_error", msg.to_string())),
            Err(EvalError::Panic(msg)) => Err(error_payload(
                "runtime_error",
                format!("sandbox: recovered from internal panic: {msg}"),
            )),
            Err(EvalError::Shell(ShellError::Interrupted { .. })) => {
                self.timeouts.fetch_add(1, Ordering::Relaxed);
                Err(error_payload(
                    "timeout",
                    format!("timeout: script exceeded {}ms", timeout.as_millis()),
                ))
            }
            Err(EvalError::Shell(err)) => Err(shell_error_payload(&err, script)),
            Err(EvalError::Serialize(msg)) => {
                Err(error_payload("runtime_error", format!("serialize: {msg}")))
            }
        }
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

const DOLLAR_IN_WHERE_HELP: &str =
    "Do not use $in inside where. Use bare column names (where status == \"open\") or a closure (where {|r| $r.status == \"open\"}).";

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

fn shell_error_payload(error: &ShellError, script: &str) -> anyhow::Error {
    let diag = diagnostic_to_json(error, script);
    let add_dollar_in_help = has_missing_dollar_in(&diag);
    let mut payload = match diag {
        JsonValue::Object(map) => map,
        _ => Map::new(),
    };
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
}
