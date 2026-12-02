use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDef {
    pub op: String,
    pub command: String,
    pub description: String,
    pub params: Vec<ToolParam>,
    #[serde(default)]
    pub example: String,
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
    calls: AtomicUsize,
}

impl ToolRegistry {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let text = fs::read_to_string(path.as_ref())
            .with_context(|| format!("reading {}", path.as_ref().display()))?;
        let data: Value = serde_json::from_str(&text)?;
        Ok(Self {
            data,
            calls: AtomicUsize::new(0),
        })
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

/// Two meta-tools, exactly like the Cloudflare/Code-Mode shape. Token overhead is tiny
/// compared to shipping every upstream tool schema.
pub fn meta_tools_json(language: &str) -> Value {
    let execute_name = if language == "nu" {
        "execute_nu"
    } else {
        "execute_js"
    };
    let syntax = if language == "nu" {
        "Nushell pipelines. Examples:\n  github list-prs --repo acme/api --state open | where draft == false | first 5\n  `[...]` lists, `| where cond`, `| select a b`, `| sort-by x --reverse`, `| get col`, `| length`."
    } else {
        "JavaScript in an async function. `await tools.github.list_prs({repo, state})`; build the final value and return it."
    };
    json!({
        "tools": [
            {
                "name": "search_tools",
                "description": "Search the upstream tool catalog by keyword. Returns matching tool names, flags and examples so you can call them from code mode.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "query": { "type": "string" } },
                    "required": ["query"]
                }
            },
            {
                "name": execute_name,
                "description": format!("Run one program that calls multiple tools locally and returns only the final compact JSON. {syntax}"),
                "inputSchema": {
                    "type": "object",
                    "properties": { "code": { "type": "string" } },
                    "required": ["code"]
                }
            }
        ]
    })
}

pub fn search_catalog(catalog: &Catalog, query: &str) -> Value {
    let q = query.to_ascii_lowercase();
    let hits: Vec<&ToolDef> = catalog
        .tools
        .iter()
        .filter(|t| {
            q.is_empty()
                || t.op.to_ascii_lowercase().contains(&q)
                || t.command.to_ascii_lowercase().contains(&q)
                || t.description.to_ascii_lowercase().contains(&q)
        })
        .collect();
    json!({
        "query": query,
        "count": hits.len(),
        "tools": hits,
    })
}
