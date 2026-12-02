#!/usr/bin/env node
// OpenCode-style JS Code Mode baseline: the same mock GitHub API exposed as
// `tools.github.*`, one script per task, only the final value returned.
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, "..", "..");
const data = JSON.parse(readFileSync(join(root, "bench", "data", "github.json"), "utf8"));
const tasks = JSON.parse(readFileSync(join(root, "bench", "tasks.json"), "utf8"));

const taskId = process.argv[2];
const task = tasks.find((t) => t.id === taskId);
if (!task) {
  console.error(`unknown task: ${taskId}`);
  process.exit(2);
}

const calls = [];
const limit = (rows, n) => (typeof n === "number" ? rows.slice(0, Math.max(0, n)) : rows);
const byDateDesc = (field) => (a, b) => String(b[field]).localeCompare(String(a[field]));

const api = {
  list_issues({ repo, state, label, limit: n } = {}) {
    const rows = data.issues
      .filter((i) => (!repo || i.repo === repo) && (!state || i.state === state) && (!label || i.labels.includes(label)))
      .sort((a, b) => a.number - b.number);
    return limit(rows, n);
  },
  get_issue({ repo, number } = {}) {
    return data.issues.filter((i) => (!repo || i.repo === repo) && (number === undefined || i.number === number));
  },
  list_prs({ repo, state, limit: n } = {}) {
    const rows = data.prs.filter((p) => (!repo || p.repo === repo) && (!state || p.state === state));
    return limit(rows, n);
  },
  get_pr({ repo, number } = {}) {
    return data.prs.filter((p) => (!repo || p.repo === repo) && (number === undefined || p.number === number));
  },
  list_commits({ repo, limit: n } = {}) {
    const rows = data.commits.filter((c) => !repo || c.repo === repo).sort(byDateDesc("date"));
    return limit(rows, n);
  },
  list_releases({ repo, limit: n } = {}) {
    const rows = data.releases.filter((r) => !repo || r.repo === repo).sort(byDateDesc("published_at"));
    return limit(rows, n);
  },
  search_code({ query = "" } = {}) {
    const q = String(query).toLowerCase();
    return data.code
      .filter((h) => h.text.toLowerCase().includes(q) || h.path.toLowerCase().includes(q))
      .sort((a, b) =>
        a.repo.localeCompare(b.repo) || a.path.localeCompare(b.path) || a.line - b.line,
      );
  },
  get_user({ login } = {}) {
    return data.users.filter((u) => !login || u.login === login);
  },
  list_users({ limit: n } = {}) {
    return limit([...data.users].sort((a, b) => a.login.localeCompare(b.login)), n);
  },
  repo_stats({ repo } = {}) {
    const issues = data.issues.filter((i) => i.repo === repo);
    const prs = data.prs.filter((p) => p.repo === repo);
    return {
      repo,
      open_issues: issues.filter((i) => i.state === "open").length,
      closed_issues: issues.filter((i) => i.state === "closed").length,
      open_prs: prs.filter((p) => p.state === "open").length,
      commits: data.commits.filter((c) => c.repo === repo).length,
    };
  },
};

const tool = (name) => (args) => {
  calls.push({ tool: name, args });
  return api[name](args);
};

const tools = {
  github: Object.fromEntries(Object.keys(api).map((name) => [name, tool(name)])),
};

const started = performance.now();
try {
  const fn = new Function("tools", `return (async () => {\n${task.js_script}\n})();`);
  const result = await fn(tools);
  process.stdout.write(
    JSON.stringify({ result, calls, latency_ms: Math.round(performance.now() - started) }),
  );
} catch (err) {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
}
