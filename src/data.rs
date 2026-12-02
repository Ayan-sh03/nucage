use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

pub const MANIFEST_DIR: &str = env!("CARGO_MANIFEST_DIR");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolParam {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub desc: String,
    /// Original upstream argument name when the Nushell flag had to be sanitized.
    #[serde(default)]
    pub arg_name: String,
}

impl ToolParam {
    pub fn argument_name(&self) -> &str {
        if self.arg_name.is_empty() {
            &self.name
        } else {
            &self.arg_name
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDef {
    pub op: String,
    pub command: String,
    pub description: String,
    pub params: Vec<ToolParam>,
    #[serde(default)]
    pub example: String,
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Catalog {
    pub tools: Vec<ToolDef>,
}

impl Catalog {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let text = fs::read_to_string(path.as_ref())
            .with_context(|| format!("reading {}", path.as_ref().display()))?;
        Ok(serde_json::from_str(&text)?)
    }

    pub fn default_path() -> String {
        format!("{MANIFEST_DIR}/bench/data/tools.json")
    }

    pub fn direct_schema_json(&self) -> Value {
        json!({ "tools": self.tools })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectCall {
    pub tool: String,
    pub args: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub prompt: String,
    pub direct_calls: Vec<DirectCall>,
    pub nu_script: String,
    pub js_script: String,
    pub expected: Value,
}

pub struct ToolRegistry {
    data: Value,
    upstreams: Option<crate::upstream::Upstreams>,
    calls: AtomicUsize,
}

impl ToolRegistry {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let text = fs::read_to_string(path.as_ref())
            .with_context(|| format!("reading {}", path.as_ref().display()))?;
        let data: Value = serde_json::from_str(&text)?;
        Ok(Self {
            data,
            upstreams: None,
            calls: AtomicUsize::new(0),
        })
    }

    /// Load the mock backend, or connect to real upstream MCP servers.
    pub fn load_with_upstreams(upstreams: Option<&Path>) -> Result<(Self, Catalog)> {
        if let Some(path) = upstreams {
            let upstreams = crate::upstream::Upstreams::connect(path)?;
            let catalog = upstreams.catalog().clone();
            let registry = Self {
                data: Value::Null,
                upstreams: Some(upstreams),
                calls: AtomicUsize::new(0),
            };
            return Ok((registry, catalog));
        }
        let registry = Self::load(Self::default_path())?;
        let catalog = Catalog::load(Catalog::default_path())?;
        Ok((registry, catalog))
    }

    pub fn default_path() -> String {
        format!("{MANIFEST_DIR}/bench/data/github.json")
    }

    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }

    pub fn reset_calls(&self) {
        self.calls.store(0, Ordering::Relaxed);
    }

    pub fn call(&self, op: &str, args: &Map<String, Value>) -> Result<Value, String> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(upstreams) = &self.upstreams {
            return upstreams.call(op, args);
        }
        let repo = args.get("repo").and_then(Value::as_str);
        let state = args.get("state").and_then(Value::as_str);
        let label = args.get("label").and_then(Value::as_str);
        let limit = args
            .get("limit")
            .and_then(Value::as_i64)
            .map(|n| n.max(0) as usize);

        let mut rows: Vec<Value> = match op {
            "list_issues" => self
                .issues()
                .iter()
                .filter(|i| {
                    repo.map_or(true, |r| i["repo"] == r)
                        && state.map_or(true, |s| i["state"] == s)
                        && label.map_or(true, |l| {
                            i["labels"]
                                .as_array()
                                .is_some_and(|ls| ls.iter().any(|v| v == l))
                        })
                })
                .cloned()
                .collect(),
            "get_issue" => {
                let number = args.get("number").and_then(Value::as_i64);
                self.issues()
                    .iter()
                    .filter(|i| {
                        repo.map_or(true, |r| i["repo"] == r)
                            && number.map_or(true, |n| i["number"] == n)
                    })
                    .cloned()
                    .collect()
            }
            "list_prs" => self
                .prs()
                .iter()
                .filter(|p| {
                    repo.map_or(true, |r| p["repo"] == r) && state.map_or(true, |s| p["state"] == s)
                })
                .cloned()
                .collect(),
            "get_pr" => {
                let number = args.get("number").and_then(Value::as_i64);
                self.prs()
                    .iter()
                    .filter(|p| {
                        repo.map_or(true, |r| p["repo"] == r)
                            && number.map_or(true, |n| p["number"] == n)
                    })
                    .cloned()
                    .collect()
            }
            "list_commits" => self
                .commits()
                .iter()
                .filter(|c| repo.map_or(true, |r| c["repo"] == r))
                .cloned()
                .collect(),
            "list_releases" => self
                .releases()
                .iter()
                .filter(|r| repo.map_or(true, |x| r["repo"] == x))
                .cloned()
                .collect(),
            "search_code" => {
                let query = args
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                self.code()
                    .iter()
                    .filter(|h| {
                        h["text"]
                            .as_str()
                            .is_some_and(|t| t.to_ascii_lowercase().contains(&query))
                            || h["path"]
                                .as_str()
                                .is_some_and(|p| p.to_ascii_lowercase().contains(&query))
                    })
                    .cloned()
                    .collect()
            }
            "get_user" => {
                let login = args.get("login").and_then(Value::as_str);
                self.users()
                    .iter()
                    .filter(|u| login.map_or(true, |l| u["login"] == l))
                    .cloned()
                    .collect()
            }
            "list_users" => self.users().to_vec(),
            "repo_stats" => {
                let Some(repo) = repo else {
                    return Err("repo_stats requires --repo".into());
                };
                return Ok(self.repo_stats(repo));
            }
            other => return Err(format!("unknown tool op: {other}")),
        };

        match op {
            "list_issues" => rows.sort_by_key(|v| v["number"].as_i64().unwrap_or(0)),
            "list_commits" => rows.sort_by(|a, b| {
                b["date"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(a["date"].as_str().unwrap_or(""))
            }),
            "list_releases" => rows.sort_by(|a, b| {
                b["published_at"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(a["published_at"].as_str().unwrap_or(""))
            }),
            "list_users" => {
                rows.sort_by_key(|v| v["login"].as_str().unwrap_or("").to_ascii_lowercase())
            }
            "search_code" => rows.sort_by(|a, b| {
                let ka = (
                    a["repo"].as_str().unwrap_or(""),
                    a["path"].as_str().unwrap_or(""),
                    a["line"].as_i64().unwrap_or(0),
                );
                let kb = (
                    b["repo"].as_str().unwrap_or(""),
                    b["path"].as_str().unwrap_or(""),
                    b["line"].as_i64().unwrap_or(0),
                );
                ka.cmp(&kb)
            }),
            _ => {}
        }

        if let Some(limit) = limit {
            rows.truncate(limit);
        }

        // Historical convention: list/get ops return a table (array), single-fetch ops
        // still return an array for predictability. repo_stats returns one object.
        Ok(Value::Array(rows))
    }

    pub fn repo_stats(&self, repo: &str) -> Value {
        let issues: Vec<&Value> = self.issues().iter().filter(|i| i["repo"] == repo).collect();
        let prs: Vec<&Value> = self.prs().iter().filter(|p| p["repo"] == repo).collect();
        json!({
            "repo": repo,
            "open_issues": issues.iter().filter(|i| i["state"] == "open").count(),
            "closed_issues": issues.iter().filter(|i| i["state"] == "closed").count(),
            "open_prs": prs.iter().filter(|p| p["state"] == "open").count(),
            "commits": self.commits().iter().filter(|c| c["repo"] == repo).count(),
        })
    }

    fn issues(&self) -> &Vec<Value> {
        self.data["issues"].as_array().expect("issues array")
    }
    fn prs(&self) -> &Vec<Value> {
        self.data["prs"].as_array().expect("prs array")
    }
    fn commits(&self) -> &Vec<Value> {
        self.data["commits"].as_array().expect("commits array")
    }
    fn releases(&self) -> &Vec<Value> {
        self.data["releases"].as_array().expect("releases array")
    }
    fn code(&self) -> &Vec<Value> {
        self.data["code"].as_array().expect("code array")
    }
    fn users(&self) -> &Vec<Value> {
        self.data["users"].as_array().expect("users array")
    }
}

pub fn load_tasks() -> Result<Vec<Task>> {
    let path = format!("{MANIFEST_DIR}/bench/tasks.json");
    let text = fs::read_to_string(&path).with_context(|| format!("reading {path}"))?;
    Ok(serde_json::from_str(&text)?)
}

/// Ten lines that cover the Nushell subset the sandbox exposes.
pub const NU_CHEAT_SHEET: &str = "\
1. Quote text values: \"acme/api\". Unquoted paths look like external commands.
2. Lists: [1 2 3] or [\"a\" \"b\"]; records: {a: 1}.
3. Pipe values with |. $in is the current pipeline value.
4. Filter: where draft == false, or where {|r| $r.draft == false}.
5. Pick: select number title, get repo, reject body.
6. Sort and slice: sort-by updated_at --reverse, first 5, last, reverse.
7. Transform: each {|r| ...}, flatten, compact, length.
8. Aggregate: group-by author, uniq, uniq-by field, math sum/avg/min/max.
9. Text: str trim/contains/downcase/replace, split row, into int/float/string.
10. Bind with let x = (...), then use $x. Return the final value; do NOT pipe into to json.";

/// Build the `execute_nu` description. Small catalogs inline every signature so
/// the agent can skip the discovery turn. Large catalogs inline only namespaces.
pub fn execute_nu_description(catalog: &Catalog) -> String {
    format!(
        "Run one Nushell program that calls tools and returns only the final value as JSON. Do not use OS commands.\n\nCheat sheet:\n{}\n\nAvailable commands ({}):\n{}",
        NU_CHEAT_SHEET,
        catalog.tools.len(),
        catalog_index(catalog)
    )
}

/// Two meta-tools, exactly like the Cloudflare/Code-Mode shape. Token overhead is tiny
/// compared to shipping every upstream tool schema.
pub fn meta_tools_json(language: &str, catalog: Option<&Catalog>) -> Value {
    let execute_name = if language == "nu" {
        "execute_nu"
    } else {
        "execute_js"
    };
    let description = if language == "nu" {
        catalog.map(execute_nu_description).unwrap_or_else(|| {
            "Run one Nushell program that returns only the final value as JSON.".to_string()
        })
    } else {
        "Run one JavaScript async function. Use `await tools.github.list_prs({repo, state})`; return the final value.".to_string()
    };
    json!({
        "tools": [
            {
                "name": "search_tools",
                "description": "Search the upstream tool catalog by keyword. Returns compact one-line matches, or full schemas when one tool matches or detail is true.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string" },
                        "detail": { "type": "boolean", "description": "Return full parameter schemas and examples" }
                    },
                    "required": ["query"]
                }
            },
            {
                "name": execute_name,
                "description": description,
                "inputSchema": {
                    "type": "object",
                    "properties": { "code": { "type": "string" } },
                    "required": ["code"]
                }
            }
        ]
    })
}

pub fn search_catalog(catalog: &Catalog, query: &str, detail: bool) -> Value {
    let query_tokens = tokenize(query);
    let mut scored: Vec<(usize, &ToolDef)> = catalog
        .tools
        .iter()
        .filter_map(|tool| {
            let score = score_tool(tool, &query_tokens);
            (score > 0 || query_tokens.is_empty()).then_some((score, tool))
        })
        .collect();

    // Never dead-end: unknown queries get the compact catalog so the model can
    // pick a command instead of searching again.
    let fallback = scored.is_empty();
    if fallback {
        scored = catalog.tools.iter().map(|tool| (0, tool)).collect();
    }

    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.command.cmp(&b.1.command)));

    let matches: Vec<String> = scored
        .iter()
        .map(|(_, tool)| compact_tool_line(tool))
        .collect();
    let mut out = json!({
        "query": query,
        "count": matches.len(),
        "fallback": fallback,
        "matches": matches,
    });

    // Full schemas only when the query is unambiguous or detail is requested.
    if detail || scored.len() == 1 {
        let tools: Vec<&ToolDef> = scored.iter().map(|(_, tool)| *tool).collect();
        out["tools"] = serde_json::to_value(tools).unwrap_or(Value::Null);
    }
    out
}

pub fn compact_tool_line(tool: &ToolDef) -> String {
    let mut line = tool.command.clone();
    for param in &tool.params {
        line.push_str(&format!(" --{} <{}>", param.name, param.kind));
    }
    line.push_str(" — ");
    line.push_str(&short_description(&tool.description));
    line
}

fn short_description(text: &str) -> String {
    let one_line = text.split(['\n', '.']).next().unwrap_or(text).trim();
    if one_line.chars().count() <= 100 {
        one_line.to_string()
    } else {
        let mut cut: String = one_line.chars().take(100).collect();
        cut.push('…');
        cut
    }
}

/// Inline index for `execute_nu`. Small catalogs get every signature so the
/// agent does not need a discovery turn. Large catalogs get namespaces only.
pub fn catalog_index(catalog: &Catalog) -> String {
    const INLINE_LIMIT: usize = 30;
    if catalog.tools.len() <= INLINE_LIMIT {
        return catalog
            .tools
            .iter()
            .map(compact_tool_line)
            .collect::<Vec<_>>()
            .join("\n");
    }

    let mut groups: BTreeMap<String, Vec<&ToolDef>> = BTreeMap::new();
    for tool in &catalog.tools {
        let mut parts = tool.command.split_whitespace();
        let namespace = parts.next().unwrap_or("tools").to_string();
        groups.entry(namespace).or_default().push(tool);
    }

    groups
        .into_iter()
        .map(|(namespace, tools)| {
            let names: Vec<String> = tools
                .iter()
                .take(12)
                .map(|tool| {
                    tool.command
                        .split_whitespace()
                        .skip(1)
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .map(|name| {
                    if name.is_empty() {
                        tools[0].op.clone()
                    } else {
                        name
                    }
                })
                .collect();
            let suffix = if tools.len() > 12 { ", …" } else { "" };
            format!(
                "{} ({}): {}{}",
                namespace,
                tools.len(),
                names.join(", "),
                suffix
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn score_tool(tool: &ToolDef, query_tokens: &[String]) -> usize {
    if query_tokens.is_empty() {
        return 0;
    }
    let query: HashSet<String> = query_tokens.iter().cloned().collect();
    let names = token_set([tool.op.as_str(), tool.command.as_str()]);
    let aliases = token_set(tool.aliases.iter().map(String::as_str));
    let mut description_parts = vec![tool.description.as_str(), tool.example.as_str()];
    for param in &tool.params {
        description_parts.push(param.name.as_str());
        description_parts.push(param.desc.as_str());
    }
    let description = token_set(description_parts);

    3 * query.intersection(&names).count()
        + 2 * query.intersection(&aliases).count()
        + query.intersection(&description).count()
}

fn token_set<'a>(parts: impl IntoIterator<Item = &'a str>) -> HashSet<String> {
    parts.into_iter().flat_map(tokenize).collect()
}

fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| c.is_whitespace() || matches!(c, '_' | '-' | '/'))
        .filter(|token| !token.is_empty())
        .map(|token| {
            let token = token.to_ascii_lowercase();
            let trim = token.len() > 3
                && token.ends_with('s')
                && !token.ends_with("ss")
                && !token.ends_with("us");
            if trim {
                token[..token.len() - 1].to_string()
            } else {
                token
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> Catalog {
        Catalog::load(Catalog::default_path()).unwrap()
    }

    #[test]
    fn search_never_dead_ends() {
        let out = search_catalog(&catalog(), "zzzz nonsense unknown", false);
        assert_eq!(out["fallback"], true);
        assert!(out["count"].as_u64().unwrap() > 0);
        assert_eq!(
            out["matches"].as_array().unwrap().len(),
            catalog().tools.len()
        );
    }

    #[test]
    fn multi_word_queries_score_across_tokens() {
        for query in [
            "github issues list repo",
            "code search index",
            "github release",
            "count issues by label",
        ] {
            let out = search_catalog(&catalog(), query, false);
            assert_eq!(out["fallback"], false, "{query}");
            assert!(out["count"].as_u64().unwrap() > 0, "{query}");
        }
    }

    #[test]
    fn compact_by_default_detail_on_request() {
        let out = search_catalog(&catalog(), "issue", false);
        assert!(out["matches"].as_array().unwrap().len() > 1);
        assert!(out.get("tools").is_none());

        let detailed = search_catalog(&catalog(), "issue", true);
        assert!(detailed["tools"].as_array().unwrap().len() > 1);
    }

    #[test]
    fn single_match_returns_full_schema() {
        let out = search_catalog(&catalog(), "release", false);
        assert_eq!(out["count"], 1);
        assert_eq!(out["tools"].as_array().unwrap().len(), 1);
    }
}

#[cfg(test)]
mod catalog_index_tests {
    use super::*;

    fn cat() -> Catalog {
        Catalog::load(Catalog::default_path()).unwrap()
    }

    #[test]
    fn small_catalog_inlines_signatures() {
        let index = catalog_index(&cat());
        assert!(index.contains("--repo <string>"));
    }

    #[test]
    fn large_catalog_inlines_namespaces_only() {
        let mut catalog = cat();
        for i in 0..25 {
            let mut tool = catalog.tools[i % 10].clone();
            tool.op = format!("{}_{i}", tool.op);
            tool.command = format!("bulk bulk-{i}");
            catalog.tools.push(tool);
        }
        assert!(catalog.tools.len() > 30);
        let index = catalog_index(&catalog);
        assert!(index.contains("github (10):"), "{index}");
        assert!(index.contains("bulk (25):"), "{index}");
        assert!(!index.contains("--repo <string>"), "{index}");
    }
}
