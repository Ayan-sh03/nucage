use crate::data::{Catalog, ToolDef, ToolRegistry};
use crate::value::{json_to_nu, nu_to_json};
use anyhow::{anyhow, Result};
use nu_engine::{eval_block, CallExt};
use nu_parser::parse;
use nu_protocol::ast::{Expr, Expression, RecordItem};
use nu_protocol::debugger::WithoutDebug;
use nu_protocol::engine::{Call, Command, EngineState, Stack, StateWorkingSet};
use nu_protocol::{
    Category, IntoPipelineData, PipelineData, ShellError, Signature, Span, SyntaxShape, Type, Value,
};
use serde_json::{Map, Value as JsonValue};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

pub const TIMEOUT: Duration = Duration::from_secs(10);
pub const MAX_OUTPUT_BYTES: usize = 32 * 1024;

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

pub struct Sandbox {
    engine_state: EngineState,
    registry: Arc<ToolRegistry>,
    catalog: Catalog,
    exec_count: AtomicU64,
}

impl Sandbox {
    pub fn new(registry: Arc<ToolRegistry>, catalog: Catalog) -> Result<Self> {
        let mut engine_state = nu_cmd_lang::create_default_context();

        let delta = {
            let mut working_set = StateWorkingSet::new(&engine_state);

            // Explicit, audited allowlist of pure data commands. No filesystem,
            // process, network, or plugin commands ever enter the engine.
            working_set.add_decl(Box::new(nu_command::Where));
            working_set.add_decl(Box::new(nu_command::Select));
            working_set.add_decl(Box::new(nu_command::SortBy));
            working_set.add_decl(Box::new(nu_command::Sort));
            working_set.add_decl(Box::new(nu_command::First));
            working_set.add_decl(Box::new(nu_command::Last));
            working_set.add_decl(Box::new(nu_command::Get));
            working_set.add_decl(Box::new(nu_command::Length));
            working_set.add_decl(Box::new(nu_command::Each));
            working_set.add_decl(Box::new(nu_command::Append));
            working_set.add_decl(Box::new(nu_command::Flatten));
            working_set.add_decl(Box::new(nu_command::GroupBy));
            working_set.add_decl(Box::new(nu_command::Transpose));
            working_set.add_decl(Box::new(nu_command::Uniq));
            working_set.add_decl(Box::new(nu_command::UniqBy));
            working_set.add_decl(Box::new(nu_command::Rename));
            working_set.add_decl(Box::new(nu_command::Values));
            working_set.add_decl(Box::new(nu_command::ToJson));
            working_set.add_decl(Box::new(nu_command::FromJson));
            working_set.add_decl(Box::new(nu_command::Insert));
            working_set.add_decl(Box::new(nu_command::Update));
            working_set.add_decl(Box::new(nu_command::Reject));
            working_set.add_decl(Box::new(nu_command::Columns));
            working_set.add_decl(Box::new(nu_command::Enumerate));
            working_set.add_decl(Box::new(nu_command::Default));
            working_set.add_decl(Box::new(nu_command::Merge));
            working_set.add_decl(Box::new(nu_command::Compact));
            working_set.add_decl(Box::new(nu_command::Reverse));
            working_set.add_decl(Box::new(nu_command::MathSum));
            working_set.add_decl(Box::new(nu_command::MathAvg));
            working_set.add_decl(Box::new(nu_command::MathMin));
            working_set.add_decl(Box::new(nu_command::MathMax));
            working_set.add_decl(Box::new(nu_command::StrTrim));
            working_set.add_decl(Box::new(nu_command::StrContains));
            working_set.add_decl(Box::new(nu_command::StrDowncase));
            working_set.add_decl(Box::new(nu_command::StrReplace));
            working_set.add_decl(Box::new(nu_command::SplitRow));
            working_set.add_decl(Box::new(nu_command::IntoInt));
            working_set.add_decl(Box::new(nu_command::IntoFloat));
            working_set.add_decl(Box::new(nu_command::IntoString));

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

        if let Some(hit) = blocked_source(script) {
            return Err(anyhow!(
                "sandbox: blocked construct `{hit}` (no file, process or network access)"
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
            let errors: Vec<String> = working_set
                .parse_errors
                .iter()
                .map(|e| e.to_string())
                .collect();
            return Err(anyhow!("parse error:\n{}", errors.join("\n")));
        }

        if let Some((_span, token)) = find_external(&block, &working_set) {
            let token = token.trim();
            let message = if token.starts_with('^') {
                format!("sandbox: blocked external call '{token}'. OS commands are not available.")
            } else {
                format!(
                    "sandbox: blocked external call '{token}'. If this is a string literal (such as a repo name), quote it: \"{token}\"."
                )
            };
            return Err(anyhow!(message));
        }

        let delta = working_set.render();
        let mut engine_state = self.engine_state.clone();
        engine_state
            .merge_delta(delta)
            .map_err(|e| anyhow!("compiling script: {e:?}"))?;

        let span = block.span.unwrap_or(Span::unknown());
        let (tx, rx) = std::sync::mpsc::channel();
        let script_owned = script.to_string();
        thread::spawn(move || {
            let mut stack = Stack::new();
            let result = eval_block::<WithoutDebug>(
                &engine_state,
                &mut stack,
                &block,
                PipelineData::empty(),
            )
            .and_then(|data| data.body.into_value(span))
            .map_err(|e| format!("{e}"))
            .and_then(|v| nu_to_json(&v).map_err(|e| format!("serialize: {e}")));
            let _ = tx.send((result, script_owned));
        });

        let (result, _) = match rx.recv_timeout(TIMEOUT) {
            Ok(v) => v,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                return Err(anyhow!("timeout: script exceeded {}s", TIMEOUT.as_secs()))
            }
            Err(e) => return Err(anyhow!("execution channel error: {e}")),
        };

        let value = result.map_err(|e| anyhow!(e))?;
        let mut json = serde_json::to_string(&value)?;
        let mut truncated = false;
        if json.len() > MAX_OUTPUT_BYTES {
            json.truncate(MAX_OUTPUT_BYTES);
            json.push_str("...[truncated]");
            truncated = true;
        }

        Ok(ExecOutcome {
            value,
            json,
            truncated,
            elapsed_ms: started.elapsed().as_millis(),
        })
    }
}

/// Reject file-loading constructs at the source level as a second line of defense.
/// Only checks the first token of each pipeline segment so flag values such as
/// `--state open` and string literals are not false positives.
fn blocked_source(script: &str) -> Option<&'static str> {
    for line in script.lines() {
        for segment in line.split('|') {
            let Some(first) = segment.split_whitespace().next() else {
                continue;
            };
            match first {
                "source" => return Some("source"),
                "use" => return Some("use"),
                "overlay" if segment.trim_start().starts_with("overlay use") => {
                    return Some("overlay use")
                }
                "save" => return Some("save"),
                "open" => return Some("open"),
                "cd" => return Some("cd"),
                _ => {}
            }
        }
    }
    None
}

fn find_external(block: &nu_protocol::ast::Block, ws: &StateWorkingSet) -> Option<(Span, String)> {
    block
        .pipelines
        .iter()
        .flat_map(|p| p.elements.iter())
        .find_map(|el| find_external_expr(&el.expr, ws))
}

fn find_external_expr(expr: &Expression, ws: &StateWorkingSet) -> Option<(Span, String)> {
    match &expr.expr {
        Expr::ExternalCall(head, _) => {
            let span = head.span;
            let text = String::from_utf8_lossy(ws.get_span_contents(span)).into_owned();
            Some((span, text))
        }
        Expr::Subexpression(id) | Expr::Block(id) | Expr::Closure(id) | Expr::RowCondition(id) => {
            find_external(ws.get_block(*id), ws)
        }
        Expr::FullCellPath(f) => find_external_expr(&f.head, ws),
        Expr::BinaryOp(a, _, b) => find_external_expr(a, ws).or_else(|| find_external_expr(b, ws)),
        Expr::UnaryNot(e) | Expr::Collect(_, e) => find_external_expr(e, ws),
        Expr::List(items) => items.iter().find_map(|i| find_external_expr(i.expr(), ws)),
        Expr::Record(items) => items.iter().find_map(|item| match item {
            RecordItem::Pair(k, v) => {
                find_external_expr(k, ws).or_else(|| find_external_expr(v, ws))
            }
            RecordItem::Spread(_, e) => find_external_expr(e, ws),
        }),
        Expr::StringInterpolation(es) => es.iter().find_map(|e| find_external_expr(e, ws)),
        Expr::MatchBlock(arms) => arms.iter().find_map(|(_, e)| find_external_expr(e, ws)),
        Expr::AttributeBlock(ab) => find_external_expr(&ab.item, ws),
        _ => None,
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
    fn unquoted_string_names_the_offending_token() {
        let err = sandbox().execute("acme/api").unwrap_err().to_string();
        assert!(err.contains("blocked external call 'acme/api'"), "{err}");
        assert!(err.contains("quote it: \"acme/api\""), "{err}");
    }

    #[test]
    fn added_pure_commands_run() {
        let cases = [
            ("[1 2 3] | math sum", "6"),
            ("\"ABC\" | str downcase", "\"abc\""),
            ("\"a,b\" | split row \",\" | length", "2"),
            ("\"42\" | into int", "42"),
        ];
        for (script, expected) in cases {
            let out = sandbox().execute(script).unwrap();
            assert_eq!(out.json, expected, "{script}");
        }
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
