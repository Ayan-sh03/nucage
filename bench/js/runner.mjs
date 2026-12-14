#!/usr/bin/env node
// OpenCode-style JS Code Mode baseline: the same mock GitHub API exposed as
// `tools.github.*`, one script per task, only the final value returned.
//
// Modes:
//   node bench/js/runner.mjs <taskId>    One-shot task execution (cold start)
//   node bench/js/runner.mjs --worker    Persistent JSONL stdin/stdout worker (warm)
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import vm from "node:vm";

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, "..", "..");
const defaultDataPath = join(root, "bench", "data", "github.json");
let data = JSON.parse(readFileSync(defaultDataPath, "utf8"));
const tasks = JSON.parse(readFileSync(join(root, "bench", "tasks.json"), "utf8"));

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

async function runScript(script) {
  calls.length = 0;
  const t0 = process.hrtime.bigint();
  // Run inside a fresh Node.js VM context with a 10s timeout for sandbox parity
  // with nucage's per-call isolated Nushell Stack + 10s timeout.
  const result = await vm.runInNewContext(
    `(async () => {\n${script}\n})()`,
    { tools },
    { timeout: 10_000 },
  );
  const execUs = Number(process.hrtime.bigint() - t0) / 1000;
  return { result, callCount: calls.length, callsSnapshot: calls.slice(), execUs };
}

if (process.argv[2] === "--worker") {
  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const rawLine of rl) {
    const line = rawLine.trim();
    if (!line) continue;
    try {
      const req = JSON.parse(line);
      if (req.op === "ping") {
        process.stdout.write(
          `${JSON.stringify({ ok: true, node_version: process.version, rss_bytes: process.memoryUsage().rss })}\n`,
        );
      } else if (req.op === "load_data") {
        const target = req.path || defaultDataPath;
        data = JSON.parse(readFileSync(target, "utf8"));
        process.stdout.write(
          `${JSON.stringify({ ok: true, rss_bytes: process.memoryUsage().rss })}\n`,
        );
      } else if (req.op === "task") {
        let script = req.script;
        if (!script) {
          const task = tasks.find((t) => t.id === req.id);
          if (!task) {
            process.stdout.write(`${JSON.stringify({ ok: false, error: `unknown task: ${req.id}` })}\n`);
            continue;
          }
          script = task.js_script;
        }
        const { result, callCount, execUs } = await runScript(script);
        process.stdout.write(
          `${JSON.stringify({
            ok: true,
            result,
            calls: callCount,
            exec_us: Math.round(execUs),
            rss_bytes: process.memoryUsage().rss,
          })}\n`,
        );
      } else if (req.op === "exec") {
        const { result, callCount, execUs } = await runScript(req.script);
        process.stdout.write(
          `${JSON.stringify({
            ok: true,
            result,
            calls: callCount,
            exec_us: Math.round(execUs),
            rss_bytes: process.memoryUsage().rss,
          })}\n`,
        );
      } else {
        process.stdout.write(`${JSON.stringify({ ok: false, error: `unknown op: ${req.op}` })}\n`);
      }
    } catch (err) {
      const msg = err && err.message ? err.message : String(err);
      process.stdout.write(`${JSON.stringify({ ok: false, error: msg })}\n`);
    }
  }
  process.exit(0);
}

const taskId = process.argv[2];
const task = tasks.find((t) => t.id === taskId);
if (!task) {
  console.error(`unknown task: ${taskId}`);
  process.exit(2);
}

try {
  const { result, callsSnapshot, execUs } = await runScript(task.js_script);
  process.stdout.write(
    JSON.stringify({
      result,
      calls: callsSnapshot,
      latency_ms: Math.round(execUs / 1000),
      latency_us: Math.round(execUs),
    }),
  );
} catch (err) {
  console.error(err && err.stack ? err.stack : String(err));
  process.exit(1);
}
