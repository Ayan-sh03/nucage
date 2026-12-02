#!/usr/bin/env python3
"""Generate deterministic mock GitHub data + benchmark tasks.

No network, no external deps. Run from repo root:
    python3 bench/gen_data.py
"""
import json
import random
from pathlib import Path

random.seed(42)
ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"

repos = ["acme/api", "acme/web", "beta/worker"]
users = [
    ("alice", "Alice Zhang", "Platform"),
    ("bob", "Bob Miller", "API"),
    ("carol", "Carol Singh", "Frontend"),
    ("dave", "Dave Okafor", "Infra"),
    ("erin", "Erin Park", "API"),
    ("frank", "Frank Liu", "Frontend"),
    ("grace", "Grace Kim", "Data"),
    ("heidi", "Heidi Novak", "Infra"),
    ("ivan", "Ivan Petrov", "Security"),
    ("judy", "Judy Alvarez", "Docs"),
]
user_records = [
    {
        "login": login,
        "name": name,
        "team": team,
        "followers": random.randint(5, 900),
        "location": random.choice(["Berlin", "Lisbon", "Toronto", "Seoul", "Austin", "Remote"]),
    }
    for login, name, team in users
]
logins = [u[0] for u in users]

issue_titles = [
    "Panic when parsing empty filter",
    "Rate limit headers are missing on 429",
    "Docs: pagination example is wrong",
    "Slow response for large workspaces",
    "Improve error message for expired tokens",
    "Race condition in cache eviction",
    "Add OpenTelemetry spans",
    "Type error in webhook handler",
    "Support Unicode repo names",
    "Flaky integration test in CI",
    "Memory grows on long streaming responses",
    "Expose retry-after header",
    "Incorrect timezone in audit log",
    "Deprecate legacy v1 endpoint",
    "Handle malformed JSON body",
    "Add request id to logs",
    "CLI crashes on missing config",
    "Webhook retries duplicate events",
    "Search returns stale results",
    "Improve table rendering on narrow screens",
]
labels_pool = ["bug", "enhancement", "docs", "performance", "security", "good first issue"]
bodies = [
    "Steps to reproduce are in the linked thread. This blocks the release.",
    "We should handle this before the next minor version. See related RFC.",
    "Reported by a customer on the enterprise plan. Impact is moderate.",
    "This has been reproduced locally with the latest build.",
    "Adding a regression test here would prevent this from coming back.",
]

issues = []
num = 100
for repo in repos:
    for _ in range(22):
        num += random.randint(1, 3)
        n_labels = random.choice([0, 1, 1, 2])
        lab = random.sample(labels_pool, n_labels)
        created = f"2026-{random.randint(1, 9):02d}-{random.randint(1, 28):02d}"
        updated = f"2026-{random.randint(9, 11):02d}-{random.randint(1, 28):02d}"
        issues.append(
            {
                "repo": repo,
                "number": num,
                "title": random.choice(issue_titles),
                "state": random.choices(["open", "closed"], weights=[7, 3])[0],
                "labels": lab,
                "author": random.choice(logins),
                "assignee": random.choice(logins + [None, None]),
                "created_at": created,
                "updated_at": updated,
                "comments": random.randint(0, 24),
                "body": random.choice(bodies),
            }
        )

pr_titles = [
    "Add cursor pagination to list endpoints",
    "Rewrite cache layer with LRU",
    "Bump dependencies and fix lints",
    "Add structured logging middleware",
    "Fix webhook signature validation",
    "Introduce request timeout config",
    "Refactor auth token refresh",
    "Add benchmark harness",
    "Improve error taxonomy",
    "Support gzip request bodies",
    "Add integration tests for retries",
    "Remove deprecated v1 fields",
    "Optimize table serialization",
    "Add trace propagation",
    "Fix flaky snapshot test",
    "Document deployment topology",
    "Add rate limit metrics",
    "Handle partial failures in batch API",
    "Reduce binary size",
    "Add health check endpoint",
]
prs = []
pnum = 500
for repo in repos:
    for _ in range(16):
        pnum += random.randint(1, 4)
        updated = f"2026-{random.randint(9, 11):02d}-{random.randint(1, 28):02d}T{random.randint(0, 23):02d}:{random.randint(0, 59):02d}:00Z"
        prs.append(
            {
                "repo": repo,
                "number": pnum,
                "title": random.choice(pr_titles),
                "state": random.choices(["open", "closed", "merged"], weights=[4, 3, 3])[0],
                "draft": random.random() < 0.2,
                "author": random.choice(logins),
                "updated_at": updated,
                "created_at": f"2026-{random.randint(6, 9):02d}-{random.randint(1, 28):02d}",
                "additions": random.randint(1, 900),
                "deletions": random.randint(0, 400),
                "changed_files": random.randint(1, 30),
                "reviewers": random.sample(logins, random.randint(0, 3)),
                "body": random.choice(bodies),
            }
        )

commit_msgs = [
    "fix: handle empty filter input",
    "feat: add cursor pagination",
    "chore: bump dependencies",
    "perf: cache parsed schemas",
    "test: cover retry paths",
    "docs: update API examples",
    "refactor: split auth module",
    "fix: validate webhook signature",
    "feat: add request ids",
    "perf: avoid cloning tool output",
]
commits = []
for repo in repos:
    for i in range(30):
        commits.append(
            {
                "repo": repo,
                "sha": f"{random.getrandbits(40):010x}",
                "message": random.choice(commit_msgs),
                "author": random.choice(logins),
                "date": f"2026-{random.randint(8, 11):02d}-{random.randint(1, 28):02d}T{random.randint(0, 23):02d}:00:00Z",
                "additions": random.randint(1, 300),
                "deletions": random.randint(0, 150),
            }
        )

releases = []
tags = ["v2.0.0", "v2.1.0", "v2.2.0", "v2.3.0", "v2.3.1", "v2.3.2", "v2.4.0-rc.1", "v2.4.0"]
for repo in repos:
    for i, tag in enumerate(tags):
        releases.append(
            {
                "repo": repo,
                "tag": tag,
                "name": f"{repo} {tag}",
                "author": random.choice(logins),
                "published_at": f"2026-{1 + (i * 2) // 12:02d}-{1 + (i * 2) % 28:02d}T12:00:00Z",
                "prerelease": "rc" in tag,
                "draft": False,
                "body": "Release notes with bug fixes, performance work and documentation updates. "
                "Includes changes from the previous minor line and a migration note.",
            }
        )

code_hits = []
search_terms = ["rate limit", "retry", "token", "cache", "timeout"]
paths = [
    "src/http/client.rs",
    "src/auth/token.rs",
    "src/cache/lru.rs",
    "src/api/limits.rs",
    "src/webhooks/verify.rs",
    "docs/configuration.md",
    "tests/http_retries.rs",
    "src/serde/table.rs",
    "src/mcp/server.rs",
    "src/mcp/tools.rs",
]
for repo in repos:
    for path in paths:
        for line in range(1, random.randint(2, 5)):
            term = random.choice(search_terms)
            code_hits.append(
                {
                    "repo": repo,
                    "path": path,
                    "line": random.randint(1, 400),
                    "text": f"// TODO: handle {term} when the upstream call fails (attempt {line})",
                }
            )
# guarantee some rate limit hits in exactly two repos
code_hits.append({"repo": "acme/api", "path": "src/api/limits.rs", "line": 42, "text": "// enforce the rate limit per token bucket"})
code_hits.append({"repo": "beta/worker", "path": "src/http/client.rs", "line": 88, "text": "// respect rate limit headers from upstream"})

data = {
    "repos": repos,
    "users": user_records,
    "issues": issues,
    "prs": prs,
    "commits": commits,
    "releases": releases,
    "code": code_hits,
}


def matches(repo=None, state=None, label=None):
    out = []
    for i in issues:
        if repo and i["repo"] != repo:
            continue
        if state and i["state"] != state:
            continue
        if label and label not in i["labels"]:
            continue
        out.append(i)
    return out


def list_prs(repo=None, state=None):
    return [p for p in prs if (not repo or p["repo"] == repo) and (not state or p["state"] == state)]


def list_releases(repo=None):
    return [r for r in releases if not repo or r["repo"] == repo]


def list_commits(repo=None):
    return [c for c in commits if not repo or c["repo"] == repo]


def repo_stats(repo):
    rs = [i for i in issues if i["repo"] == repo]
    ps = [p for p in prs if p["repo"] == repo]
    return {
        "repo": repo,
        "open_issues": sum(1 for i in rs if i["state"] == "open"),
        "closed_issues": sum(1 for i in rs if i["state"] == "closed"),
        "open_prs": sum(1 for p in ps if p["state"] == "open"),
        "commits": sum(1 for c in commits if c["repo"] == repo),
    }


# Expected answers (computed from the same data the runtimes see).
t1 = sorted([p for p in list_prs("acme/api", "open") if not p["draft"]], key=lambda p: p["updated_at"], reverse=True)[:5]
t1_expected = [{"number": p["number"], "title": p["title"], "author": p["author"]} for p in t1]
t2_expected = sum(len(matches(r, "open", "bug")) for r in repos)
authors = {}
for c in commits:
    authors[c["author"]] = authors.get(c["author"], 0) + 1
top = max(authors.items(), key=lambda kv: (kv[1], kv[0]))
t3_expected = {"user": top[0], "commits": top[1]}
t4 = sorted([r for r in list_releases("acme/api") if not r["prerelease"]], key=lambda r: r["published_at"], reverse=True)[0]
t4_expected = {"tag": t4["tag"], "name": t4["name"], "author": t4["author"]}
t5_expected = sorted({h["repo"] for h in code_hits if "rate limit" in h["text"].lower()})
stats = [repo_stats(r) for r in repos]
t6 = max(stats, key=lambda s: s["open_issues"])
t6_expected = {"repo": t6["repo"], "open_issues": t6["open_issues"]}

TASKS = [
    {
        "id": "pr_triage",
        "prompt": "In acme/api, list the 5 most recently updated open, non-draft pull requests. Return only number, title and author.",
        "direct_calls": [{"tool": "list_prs", "args": {"repo": "acme/api", "state": "open"}}],
        "nu_script": 'github list-prs --repo acme/api --state open | where draft == false | sort-by updated_at --reverse | first 5 | select number title author',
        "js_script": 'const prs = await tools.github.list_prs({ repo: "acme/api", state: "open" });\n'
        'return prs.filter(p => !p.draft)\n'
        '  .sort((a, b) => b.updated_at.localeCompare(a.updated_at))\n'
        '  .slice(0, 5)\n'
        '  .map(({ number, title, author }) => ({ number, title, author }));',
        "expected": t1_expected,
    },
    {
        "id": "count_bugs",
        "prompt": "Count the open issues labeled 'bug' across acme/api, acme/web and beta/worker.",
        "direct_calls": [
            {"tool": "list_issues", "args": {"repo": r, "state": "open", "label": "bug"}} for r in repos
        ],
        "nu_script": 'let a = (github list-issues --repo acme/api --state open --label bug)\n'
        'let b = (github list-issues --repo acme/web --state open --label bug)\n'
        'let c = (github list-issues --repo beta/worker --state open --label bug)\n'
        '$a | append $b | append $c | length',
        "js_script": 'const repos = ["acme/api", "acme/web", "beta/worker"];\n'
        'const all = [];\n'
        'for (const repo of repos) all.push(...await tools.github.list_issues({ repo, state: "open", label: "bug" }));\n'
        'return all.length;',
        "expected": t2_expected,
    },
    {
        "id": "top_committer",
        "prompt": "Across acme/api, acme/web and beta/worker, return the login of the user with the most commits and their commit count.",
        "direct_calls": [{"tool": "list_commits", "args": {"repo": r}} for r in repos],
        "nu_script": '[ (github list-commits --repo acme/api) (github list-commits --repo acme/web) (github list-commits --repo beta/worker) ]\n'
        '| flatten | group-by author | transpose user commits\n'
        '| each { |r| { user: $r.user, commits: ($r.commits | length) } }\n'
        '| sort-by commits --reverse | first',
        "js_script": 'const repos = ["acme/api", "acme/web", "beta/worker"];\n'
        'const counts = {};\n'
        'for (const repo of repos) for (const c of await tools.github.list_commits({ repo })) counts[c.author] = (counts[c.author] || 0) + 1;\n'
        'const [user, commits] = Object.entries(counts).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))[0];\n'
        'return { user, commits };',
        "expected": t3_expected,
    },
    {
        "id": "latest_release",
        "prompt": "Return the most recently published stable (non-prerelease) release of acme/api: tag, name and author.",
        "direct_calls": [{"tool": "list_releases", "args": {"repo": "acme/api"}}],
        "nu_script": 'github list-releases --repo acme/api | where prerelease == false | sort-by published_at --reverse | first | select tag name author',
        "js_script": 'const rels = await tools.github.list_releases({ repo: "acme/api" });\n'
        'const r = rels.filter(x => !x.prerelease).sort((a, b) => b.published_at.localeCompare(a.published_at))[0];\n'
        'return { tag: r.tag, name: r.name, author: r.author };',
        "expected": t4_expected,
    },
    {
        "id": "code_search",
        "prompt": "Search the code index for 'rate limit' and return the distinct repo names that contain a match, sorted.",
        "direct_calls": [{"tool": "search_code", "args": {"query": "rate limit"}}],
        "nu_script": 'github search-code --query "rate limit" | get repo | uniq | sort',
        "js_script": 'const hits = await tools.github.search_code({ query: "rate limit" });\n'
        'return [...new Set(hits.map(h => h.repo))].sort();',
        "expected": t5_expected,
    },
    {
        "id": "busiest_repo",
        "prompt": "Which of acme/api, acme/web and beta/worker has the most open issues? Return repo and open_issues.",
        "direct_calls": [{"tool": "repo_stats", "args": {"repo": r}} for r in repos],
        "nu_script": '[ (github repo-stats --repo acme/api) (github repo-stats --repo acme/web) (github repo-stats --repo beta/worker) ]\n'
        '| sort-by open_issues --reverse | first | select repo open_issues',
        "js_script": 'const repos = ["acme/api", "acme/web", "beta/worker"];\n'
        'const stats = [];\n'
        'for (const repo of repos) stats.push(await tools.github.repo_stats({ repo }));\n'
        'stats.sort((a, b) => b.open_issues - a.open_issues);\n'
        'return { repo: stats[0].repo, open_issues: stats[0].open_issues };',
        "expected": t6_expected,
    },
]

DATA.mkdir(parents=True, exist_ok=True)
(ROOT / "data" / "github.json").write_text(json.dumps(data, indent=1))
(ROOT / "tasks.json").write_text(json.dumps(TASKS, indent=1))
print(f"wrote {len(issues)} issues, {len(prs)} prs, {len(commits)} commits, {len(code_hits)} code hits, {len(TASKS)} tasks")
print("expected:", json.dumps({"t1": t1_expected[:1], "t2": t2_expected, "t3": t3_expected, "t4": t4_expected, "t5": t5_expected, "t6": t6_expected}, indent=1))
