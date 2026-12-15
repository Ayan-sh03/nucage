#!/usr/bin/env python3
"""Generate deterministic 60-tool enterprise mock dataset + 8 real-world benchmark tasks.

No network, no external deps. Run from repo root:
    python3 bench/gen_real_data.py
"""
import json
import math
import random
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

RNG = random.Random(20260401)
ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"

# ---------------------------------------------------------------------------
# 1. Core entities: teams, users, repos, services
# ---------------------------------------------------------------------------
TEAMS = [
    {"key": "platform", "name": "Platform Infrastructure", "lead": "alice", "slack_channel": "#eng-platform"},
    {"key": "payments", "name": "Payments & Billing", "lead": "erin", "slack_channel": "#eng-payments"},
    {"key": "core-api", "name": "Core API", "lead": "ivan", "slack_channel": "#eng-core-api"},
    {"key": "data", "name": "Data & Analytics", "lead": "maya", "slack_channel": "#eng-data"},
    {"key": "frontend", "name": "Web & Frontend", "lead": "quinn", "slack_channel": "#eng-frontend"},
]

USERS_RAW = [
    ("alice", "Alice Zhang", "platform", "staff-engineer", "UTC-8"),
    ("bob", "Bob Miller", "platform", "senior-sre", "UTC-5"),
    ("carol", "Carol Singh", "platform", "sre", "UTC+0"),
    ("dave", "Dave Okafor", "platform", "engineer", "UTC+1"),
    ("erin", "Erin Park", "payments", "staff-engineer", "UTC-8"),
    ("frank", "Frank Liu", "payments", "senior-engineer", "UTC-5"),
    ("grace", "Grace Kim", "payments", "engineer", "UTC+9"),
    ("heidi", "Heidi Novak", "payments", "engineer", "UTC+1"),
    ("ivan", "Ivan Petrov", "core-api", "staff-engineer", "UTC+2"),
    ("judy", "Judy Alvarez", "core-api", "senior-engineer", "UTC-6"),
    ("kevin", "Kevin Patel", "core-api", "engineer", "UTC+5:30"),
    ("laura", "Laura Chen", "core-api", "engineer", "UTC-8"),
    ("maya", "Maya Brooks", "data", "staff-engineer", "UTC-5"),
    ("noah", "Noah Weber", "data", "senior-engineer", "UTC+1"),
    ("olivia", "Olivia Costa", "data", "engineer", "UTC-3"),
    ("paul", "Paul Sato", "data", "engineer", "UTC+9"),
    ("quinn", "Quinn Foster", "frontend", "staff-engineer", "UTC-8"),
    ("rachel", "Rachel Diaz", "frontend", "senior-engineer", "UTC-5"),
    ("sam", "Sam Lindqvist", "frontend", "engineer", "UTC+1"),
    ("tina", "Tina Osei", "frontend", "engineer", "UTC+0"),
]

USERS = [
    {
        "login": login,
        "name": name,
        "team": team,
        "role": role,
        "email": f"{login}@acme.internal",
        "timezone": tz,
    }
    for login, name, team, role, tz in USERS_RAW
]
LOGINS = [u["login"] for u in USERS]
TEAM_USERS = defaultdict(list)
for u in USERS:
    TEAM_USERS[u["team"]].append(u["login"])

REPOS = [
    {
        "repo": "acme/api",
        "default_branch": "main",
        "team": "core-api",
        "language": "Rust",
        "stars": 412,
        "visibility": "private",
    },
    {
        "repo": "acme/web",
        "default_branch": "main",
        "team": "frontend",
        "language": "TypeScript",
        "stars": 287,
        "visibility": "private",
    },
    {
        "repo": "beta/worker",
        "default_branch": "main",
        "team": "platform",
        "language": "Go",
        "stars": 195,
        "visibility": "private",
    },
]
REPO_NAMES = [r["repo"] for r in REPOS]

SERVICES_SPEC = [
    # platform (5)
    ("auth-gateway", "platform", "acme/api", "healthy", "tier-1"),
    ("edge-proxy", "platform", "acme/api", "degraded", "tier-1"),
    ("job-scheduler", "platform", "beta/worker", "healthy", "tier-1"),
    ("secret-vault", "platform", "beta/worker", "down", "tier-1"),
    ("config-hub", "platform", "beta/worker", "healthy", "tier-2"),
    # payments (5)
    ("checkout-svc", "payments", "acme/api", "degraded", "tier-1"),
    ("ledger-core", "payments", "acme/api", "healthy", "tier-1"),
    ("invoice-gen", "payments", "beta/worker", "healthy", "tier-2"),
    ("payout-worker", "payments", "beta/worker", "down", "tier-1"),
    ("tax-engine", "payments", "acme/api", "healthy", "tier-2"),
    # core-api (5)
    ("user-profile", "core-api", "acme/api", "healthy", "tier-1"),
    ("search-index", "core-api", "acme/api", "degraded", "tier-1"),
    ("webhook-relay", "core-api", "beta/worker", "healthy", "tier-2"),
    ("rate-limiter", "core-api", "acme/api", "healthy", "tier-1"),
    ("audit-stream", "core-api", "beta/worker", "healthy", "tier-2"),
    # data (5)
    ("event-ingest", "data", "beta/worker", "degraded", "tier-1"),
    ("etl-runner", "data", "beta/worker", "healthy", "tier-2"),
    ("metrics-agg", "data", "beta/worker", "healthy", "tier-2"),
    ("feature-store", "data", "acme/api", "healthy", "tier-2"),
    ("warehouse-sync", "data", "beta/worker", "healthy", "tier-3"),
    # frontend (5)
    ("web-app", "frontend", "acme/web", "healthy", "tier-1"),
    ("admin-portal", "frontend", "acme/web", "healthy", "tier-2"),
    ("docs-site", "frontend", "acme/web", "healthy", "tier-3"),
    ("design-cdn", "frontend", "acme/web", "degraded", "tier-2"),
    ("ssr-renderer", "frontend", "acme/web", "healthy", "tier-1"),
]

REGIONS = ["us-east-1", "us-west-2", "eu-central-1"]
SERVICES = []
for idx, (name, team, repo, health, tier) in enumerate(SERVICES_SPEC):
    oncall = TEAM_USERS[team][idx % len(TEAM_USERS[team])]
    SERVICES.append(
        {
            "name": name,
            "team": team,
            "repo": repo,
            "health": health,
            "tier": tier,
            "oncall": oncall,
            "region": REGIONS[idx % len(REGIONS)],
            "cpu_pct": RNG.randint(18, 94) if health != "healthy" else RNG.randint(12, 62),
            "mem_pct": RNG.randint(45, 96) if health != "healthy" else RNG.randint(25, 72),
            "description": (
                f"Production microservice {name} owned by team {team} (repo {repo}, {tier}). "
                f"Handles multi-region traffic with automated canary rollouts, OpenTelemetry tracing, "
                f"and Prometheus alerting routed to {oncall}."
            ),
        }
    )

SERVICE_BY_NAME = {s["name"]: s for s in SERVICES}
SERVICE_NAMES = [s["name"] for s in SERVICES]

# Update team member counts
for t in TEAMS:
    t["member_count"] = len(TEAM_USERS[t["key"]])


def fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


BASE_DT = datetime(2026, 1, 10, 8, 0, 0, tzinfo=timezone.utc)


def rand_sha() -> str:
    return f"{RNG.getrandbits(48):012x}"


# ---------------------------------------------------------------------------
# 2. Noisy enterprise text helpers
# ---------------------------------------------------------------------------
def make_pr_body(title: str, repo: str, branch: str, author: str) -> str:
    return (
        f"## Summary\n{title} in `{repo}` (`{branch}`) by @{author}.\n\n"
        f"Addresses latency spikes and edge-case bugs in us-east-1/eu-central-1. "
        f"Includes telemetry counters, structured error context, and rollback runbook RB-{RNG.randint(100, 999)}.\n"
        f"- [x] Unit & CI shard matrix pass\n"
        f"- [x] Load test p99 < 45ms at 2.5x RPS"
    )


def make_issue_body(title: str, repo: str, labels: list[str]) -> str:
    lbl = ", ".join(labels) if labels else "untriaged"
    return (
        f"### Problem\n{title} in `{repo}` (labels: {lbl}).\n"
        f"Repro: POST `/v2/workspaces/{RNG.randint(1000, 9999)}/query` at concurrency 64 -> 502/429 under retry storm "
        f"(trace `tr_{RNG.getrandbits(40):010x}`, cluster prod-us-east-1-{RNG.randint(1,4)}, image sha-{rand_sha()[:8]})."
    )


def make_ci_log(workflow: str, repo: str, status: str, failed_job: str | None) -> str:
    prefix = (
        f"[00:00.12] runner=gh-linux-xl-{RNG.randint(1,8)} workflow={workflow} repo={repo}\n"
        f"[00:19.45] compiling workspace (profile=ci-release) & running 4 integration shards\n"
    )
    if status == "failure":
        return (
            prefix
            + f"[01:14.03] ERROR job={failed_job}: assertion failed in test_concurrent_rebalance\n"
            + f"  left: StatusCode(503) body={{\"error\":\"upstream pool exhausted\"}} right: StatusCode(200)\n"
            + f"  at src/engine/pool.rs:{RNG.randint(80, 420)}:13 | exit code 101"
        )
    elif status == "cancelled":
        return prefix + f"[01:02.40] WARN: superseded by newer push; SIGTERM pid {RNG.randint(10000, 50000)}."
    else:
        return (
            prefix
            + f"[01:18.30] test result: ok. {RNG.randint(180, 640)} passed; 0 failed; coverage 88.{RNG.randint(1,9)}%."
        )


def make_stack_trace(service: str, severity: str, inc_id: str) -> str:
    err_kinds = [
        "TimeoutError: deadline exceeded waiting for primary DB connection pool",
        "PanicException: index out of bounds in ring buffer consumer",
        "CircuitBreakerOpen: downstream auth-gateway returned 503 for 15s",
        "OOMKilled: container exceeded 4096Mi memory limit during batch flush",
        "TLSHandshakeFailure: expired intermediate cert on internal mTLS mesh",
        "DeadlockDetected: transaction aborted after 10000ms lock wait",
    ]
    err = RNG.choice(err_kinds)
    return (
        f"[{inc_id}] service={service} sev={severity} host={service}-pod-{RNG.randint(10,99)}\n"
        f"{err}\n"
        f"  at acme::{service.replace('-', '_')}::handler::dispatch (src/handler.rs:{RNG.randint(40, 380)})\n"
        f"  at acme::runtime::pool::acquire_conn (src/pool.rs:{RNG.randint(90, 260)})\n"
        f"  at tokio::runtime::task::raw::poll (tokio-1.40.0/src/runtime/task/raw.rs:201)\n"
        f"metrics: conns={RNG.randint(80, 512)} q={RNG.randint(20, 400)} p99_ms={RNG.randint(450, 9800)}"
    )


def make_ticket_desc(title: str, service: str, team: str, priority: str) -> str:
    return (
        f"Objective: {title} affecting `{service}` (team `{team}`, priority `{priority}`).\n"
        f"SLO burn-rate alerts show elevated tail latency during 14:00-18:00 UTC peak traffic. "
        f"AC: add bounded concurrency + chaos failover test + update Grafana runbook."
    )


# ---------------------------------------------------------------------------
# 3. Generate PRs (120) & CI Runs (~280)
# ---------------------------------------------------------------------------
PR_TITLES = [
    "Add adaptive concurrency limiter for ingress gateway",
    "Migrate session store to Redis Cluster v7",
    "Fix race condition in webhook retry dispatcher",
    "Optimize protobuf decoding on hot path",
    "Add idempotency key validation to checkout API",
    "Refactor OAuth token rotation background task",
    "Support streaming NDJSON exports for analytics",
    "Fix memory leak in connection pool health probe",
    "Upgrade OpenTelemetry SDK to 0.25 with baggage",
    "Enforce strict CSP headers on admin dashboard",
    "Add dead-letter queue replay CLI subcommand",
    "Reduce cold-start allocations in worker runtime",
    "Fix timezone rollover bug in daily billing rollup",
    "Add circuit breaker around downstream tax service",
    "Split monolith CI workflow into parallel shards",
    "Harden JWT signature verification against alg=none",
    "Cache compiled GraphQL queries per tenant",
    "Add graceful drain hook for SIGTERM in k8s",
    "Fix stale read after primary-replica failover",
    "Compress audit log payloads with zstd",
]
PR_LABELS = ["backend", "frontend", "infra", "security", "performance", "bugfix", "breaking", "needs-review"]
FAILED_JOBS = [
    "unit-tests",
    "integration-db",
    "e2e-checkout",
    "clippy-lint",
    "docker-build",
    "security-audit",
    "migrations-check",
]

PRS = []
CI_RUNS = []
pr_num = 1000
ci_id_num = 5000

for repo in REPO_NAMES:
    for i in range(40):
        pr_num += RNG.randint(1, 3)
        state = RNG.choices(["open", "merged", "closed"], weights=[45, 40, 15])[0]
        draft = RNG.random() < 0.22 if state == "open" else False
        author = RNG.choice(LOGINS)
        head_sha = rand_sha()
        branch = f"feat/{author}/pr-{pr_num}"
        created_dt = BASE_DT + timedelta(days=RNG.randint(1, 200), hours=RNG.randint(0, 23), minutes=RNG.randint(0, 59))
        # Ensure unique updated_at per PR by offsetting seconds with pr_num
        updated_dt = created_dt + timedelta(days=RNG.randint(1, 45), hours=RNG.randint(0, 23), seconds=(pr_num % 59))
        labels = RNG.sample(PR_LABELS, RNG.randint(1, 3))
        title = PR_TITLES[(pr_num + i) % len(PR_TITLES)]
        reviewers = RNG.sample([u for u in LOGINS if u != author], RNG.randint(1, 3))
        comments = [
            {
                "author": reviewers[c_i % len(reviewers)],
                "created_at": fmt_ts(created_dt + timedelta(hours=4 * (c_i + 1))),
                "body": (
                    f"Review note #{c_i + 1}: Please double-check error handling and timeout bounds "
                    f"for `{branch}` under partial network partition scenarios."
                ),
            }
            for c_i in range(RNG.randint(2, 4))
        ]
        PRS.append(
            {
                "repo": repo,
                "number": pr_num,
                "title": title,
                "state": state,
                "draft": draft,
                "author": author,
                "head_sha": head_sha,
                "branch": branch,
                "labels": labels,
                "created_at": fmt_ts(created_dt),
                "updated_at": fmt_ts(updated_dt),
                "additions": RNG.randint(15, 1400),
                "deletions": RNG.randint(5, 600),
                "reviewers": reviewers,
                "comments": comments,
                "body": make_pr_body(title, repo, branch, author),
            }
        )

# Make sure acme/api open non-draft PRs have deterministic, rich CI run histories:
# - >= 8 open non-draft PRs whose LATEST CI run failed (some with earlier success/failure)
# - >= 3 open non-draft PRs that FAILED earlier then PASSED later (tests "latest" logic!)
acme_open_nondraft = [p for p in PRS if p["repo"] == "acme/api" and p["state"] == "open" and not p["draft"]]
# Ensure updated_at is strictly unique across acme/api open non-draft PRs
for idx, pr in enumerate(acme_open_nondraft):
    dt = datetime(2026, 9, 1, 10, 0, 0, tzinfo=timezone.utc) + timedelta(days=idx * 3, hours=(idx * 7) % 24, minutes=idx * 5 % 60)
    pr["updated_at"] = fmt_ts(dt)

WORKFLOWS = [
    ("build-and-test", 145, 220),
    ("integration-suite", 320, 480),
    ("e2e-cypress", 520, 740),
    ("docker-publish", 210, 310),
    ("security-scan", 95, 165),
    ("lint-and-typecheck", 55, 110),
    ("perf-regression", 610, 860),
    ("db-migrations", 170, 260),
]

for idx, pr in enumerate(PRS):
    # Generate 1-2 CI runs for ~80% of PRs, and guaranteed multi-run histories for acme/api open non-draft PRs
    if pr["repo"] == "acme/api" and pr["state"] == "open" and not pr["draft"]:
        pos = acme_open_nondraft.index(pr)
        base_ci_dt = datetime.fromisoformat(pr["updated_at"].replace("Z", "+00:00"))
        if pos < 8:
            # Earlier run (success or failure), then LATEST run = failure
            if pos % 2 == 0:
                ci_id_num += 1
                wf = "build-and-test"
                CI_RUNS.append(
                    {
                        "id": f"RUN-{ci_id_num}",
                        "repo": pr["repo"],
                        "workflow": wf,
                        "branch": pr["branch"],
                        "commit_sha": pr["head_sha"],
                        "status": "success",
                        "duration_sec": RNG.randint(120, 240),
                        "failed_job": None,
                        "log_excerpt": make_ci_log(wf, pr["repo"], "success", None),
                        "created_at": fmt_ts(base_ci_dt - timedelta(hours=3)),
                    }
                )
            ci_id_num += 1
            wf = "integration-suite" if pos % 3 == 0 else "build-and-test"
            fjob = FAILED_JOBS[pos % len(FAILED_JOBS)]
            CI_RUNS.append(
                {
                    "id": f"RUN-{ci_id_num}",
                    "repo": pr["repo"],
                    "workflow": wf,
                    "branch": pr["branch"],
                    "commit_sha": pr["head_sha"],
                    "status": "failure",
                    "duration_sec": RNG.randint(110, 340),
                    "failed_job": fjob,
                    "log_excerpt": make_ci_log(wf, pr["repo"], "failure", fjob),
                    "created_at": fmt_ts(base_ci_dt + timedelta(minutes=15)),
                }
            )
        elif pos < 11:
            # Earlier run FAILED, later run SUCCEEDED (classic trap if agent doesn't pick latest!)
            ci_id_num += 1
            wf = "build-and-test"
            fjob = FAILED_JOBS[pos % len(FAILED_JOBS)]
            CI_RUNS.append(
                {
                    "id": f"RUN-{ci_id_num}",
                    "repo": pr["repo"],
                    "workflow": wf,
                    "branch": pr["branch"],
                    "commit_sha": pr["head_sha"],
                    "status": "failure",
                    "duration_sec": RNG.randint(110, 290),
                    "failed_job": fjob,
                    "log_excerpt": make_ci_log(wf, pr["repo"], "failure", fjob),
                    "created_at": fmt_ts(base_ci_dt - timedelta(hours=2)),
                }
            )
            ci_id_num += 1
            CI_RUNS.append(
                {
                    "id": f"RUN-{ci_id_num}",
                    "repo": pr["repo"],
                    "workflow": wf,
                    "branch": pr["branch"],
                    "commit_sha": pr["head_sha"],
                    "status": "success",
                    "duration_sec": RNG.randint(130, 260),
                    "failed_job": None,
                    "log_excerpt": make_ci_log(wf, pr["repo"], "success", None),
                    "created_at": fmt_ts(base_ci_dt + timedelta(minutes=20)),
                }
            )
        else:
            ci_id_num += 1
            wf = "build-and-test"
            CI_RUNS.append(
                {
                    "id": f"RUN-{ci_id_num}",
                    "repo": pr["repo"],
                    "workflow": wf,
                    "branch": pr["branch"],
                    "commit_sha": pr["head_sha"],
                    "status": "success",
                    "duration_sec": RNG.randint(130, 250),
                    "failed_job": None,
                    "log_excerpt": make_ci_log(wf, pr["repo"], "success", None),
                    "created_at": fmt_ts(base_ci_dt + timedelta(minutes=10)),
                }
            )
    elif idx % 2 == 0:
        ci_id_num += 1
        wf = WORKFLOWS[idx % len(WORKFLOWS)][0]
        st = RNG.choices(["success", "failure", "cancelled"], weights=[65, 25, 10])[0]
        fjob = RNG.choice(FAILED_JOBS) if st == "failure" else None
        base_ci_dt = datetime.fromisoformat(pr["updated_at"].replace("Z", "+00:00"))
        CI_RUNS.append(
            {
                "id": f"RUN-{ci_id_num}",
                "repo": pr["repo"],
                "workflow": wf,
                "branch": pr["branch"],
                "commit_sha": pr["head_sha"],
                "status": st,
                "duration_sec": RNG.randint(70, 500),
                "failed_job": fjob,
                "log_excerpt": make_ci_log(wf, pr["repo"], st, fjob),
                "created_at": fmt_ts(base_ci_dt + timedelta(minutes=12)),
            }
        )

# Add 200 branch CI runs (mostly main, some release/hotfix branches) so total CI runs ~275
for i in range(200):
    ci_id_num += 1
    repo = REPO_NAMES[i % len(REPO_NAMES)]
    wf, lo, hi = WORKFLOWS[i % len(WORKFLOWS)]
    branch = RNG.choices(["main", "release/v3", "staging"], weights=[78, 12, 10])[0]
    st = RNG.choices(["success", "failure", "cancelled"], weights=[75, 18, 7])[0]
    fjob = RNG.choice(FAILED_JOBS) if st == "failure" else None
    dur = RNG.randint(lo, hi)
    dt = BASE_DT + timedelta(days=RNG.randint(5, 290), hours=RNG.randint(0, 23), minutes=RNG.randint(0, 59))
    CI_RUNS.append(
        {
            "id": f"RUN-{ci_id_num}",
            "repo": repo,
            "workflow": wf,
            "branch": branch,
            "commit_sha": rand_sha(),
            "status": st,
            "duration_sec": dur,
            "failed_job": fjob,
            "log_excerpt": make_ci_log(wf, repo, st, fjob),
            "created_at": fmt_ts(dt),
        }
    )

# Ensure no workflow average on (branch=="main" and status=="success") is close to a .5 midpoint
# so Python round(), JS Math.round(), and Nushell math round agree 100%.
wf_main_ok = defaultdict(list)
for r in CI_RUNS:
    if r["branch"] == "main" and r["status"] == "success":
        wf_main_ok[r["workflow"]].append(r)
for wf, runs in wf_main_ok.items():
    avg = sum(r["duration_sec"] for r in runs) / len(runs)
    frac = avg - math.floor(avg)
    if 0.44 <= frac <= 0.56:
        runs[0]["duration_sec"] += 3


# ---------------------------------------------------------------------------
# 4. Generate GitHub Issues (150) & Commits (210) & Releases (24) & Code (60)
# ---------------------------------------------------------------------------
ISSUE_TITLES = [
    "CSRF token validation fails on cross-origin preflight",
    "TLS 1.2 weak cipher suite still accepted on edge ingress",
    "Memory growth during sustained WebSocket fan-out",
    "SQL injection risk in legacy dynamic report filter",
    "OAuth refresh token not revoked on password reset",
    "SSRF protection bypassed via IPv6 mapped localhost",
    "Rate limiter leaks buckets under bursty tenant keys",
    "Slow cold start in EU worker autoscaling group",
    "Pagination cursor skips rows on concurrent inserts",
    "PII leaked in debug error trace when header malformed",
    "Webhook delivery retries exceed exponential cap",
    "Session cookie missing SameSite=Strict on subdomain",
    "GraphQL introspection enabled in staging gateway",
    "Broken keyboard focus trap in billing modal",
    "Timeout reading large S3 parquet partitions",
    "API key prefix exposed in Prometheus metric label",
    "Race condition invalidating CDN cache purge",
    "Missing RBAC check on bulk export endpoint",
    "Incorrect currency rounding for JPY invoices",
    "Graceful shutdown drops in-flight gRPC streams",
]
ISSUE_LABELS = ["bug", "security", "performance", "enhancement", "docs", "infra", "compliance"]

ISSUES = []
iss_num = 200
sec_counter = 0
for repo in REPO_NAMES:
    for i in range(50):
        iss_num += RNG.randint(1, 3)
        state = RNG.choices(["open", "closed"], weights=[68, 32])[0]
        labels = RNG.sample(ISSUE_LABELS, RNG.randint(1, 3))
        title = ISSUE_TITLES[(iss_num + i) % len(ISSUE_TITLES)]
        # Guarantee unique created_at timestamps across all issues
        sec_counter += 1
        created_dt = BASE_DT + timedelta(days=RNG.randint(1, 270), hours=RNG.randint(0, 23), minutes=RNG.randint(0, 59), seconds=sec_counter % 60)
        # Offset by unique minute if needed to guarantee strict uniqueness
        updated_dt = created_dt + timedelta(days=RNG.randint(1, 30), hours=RNG.randint(1, 12))
        ISSUES.append(
            {
                "repo": repo,
                "number": iss_num,
                "title": title,
                "state": state,
                "labels": labels,
                "author": RNG.choice(LOGINS),
                "assignee": RNG.choice(LOGINS + [None]),
                "created_at": fmt_ts(created_dt),
                "updated_at": fmt_ts(updated_dt),
                "comments_count": RNG.randint(0, 18),
                "body": make_issue_body(title, repo, labels),
            }
        )

# Ensure all open security issues have strictly unique created_at timestamps
seen_sec_ts = set()
for idx, iss in enumerate(ISSUES):
    if iss["state"] == "open" and "security" in iss["labels"]:
        dt = datetime.fromisoformat(iss["created_at"].replace("Z", "+00:00"))
        while fmt_ts(dt) in seen_sec_ts:
            dt += timedelta(seconds=17)
        iss["created_at"] = fmt_ts(dt)
        seen_sec_ts.add(iss["created_at"])

COMMIT_MSGS = [
    "feat: add distributed rate limit middleware",
    "fix: guard nil pointer on empty tenant config",
    "perf: avoid extra buffer copy in JSON encoder",
    "refactor: split billing ledger into domain modules",
    "security: enforce constant-time HMAC comparison",
    "chore: upgrade Rust toolchain and lockfile",
    "test: add property tests for pagination cursors",
    "fix: close idle postgres connections on drain",
    "feat: support regional failover routing rules",
    "docs: update production incident runbook links",
]
COMMITS = []
# Slight author weights so top 3 heavy contributors are clearly separated
AUTHOR_WEIGHTS = [16 if i < 3 else (10 if i < 8 else 5) for i in range(len(LOGINS))]
for repo in REPO_NAMES:
    for i in range(70):
        author = RNG.choices(LOGINS, weights=AUTHOR_WEIGHTS)[0]
        add = RNG.randint(15, 620) if author in LOGINS[:4] else RNG.randint(5, 280)
        dele = RNG.randint(5, 310) if author in LOGINS[:4] else RNG.randint(0, 140)
        dt = BASE_DT + timedelta(days=RNG.randint(1, 280), hours=RNG.randint(0, 23), minutes=RNG.randint(0, 59))
        COMMITS.append(
            {
                "repo": repo,
                "sha": rand_sha(),
                "branch": "main",
                "message": COMMIT_MSGS[(i + len(repo)) % len(COMMIT_MSGS)],
                "author": author,
                "date": fmt_ts(dt),
                "additions": add,
                "deletions": dele,
                "files_changed": RNG.randint(1, 24),
            }
        )

RELEASES = []
REL_TAGS = ["v3.0.0", "v3.1.0", "v3.2.0", "v3.3.0", "v3.3.1", "v3.4.0-rc.1", "v3.4.0", "v3.5.0"]
for repo in REPO_NAMES:
    for i, tag in enumerate(REL_TAGS):
        RELEASES.append(
            {
                "repo": repo,
                "tag": tag,
                "name": f"{repo} {tag}",
                "author": RNG.choice(LOGINS),
                "published_at": fmt_ts(BASE_DT + timedelta(days=25 * (i + 1))),
                "prerelease": "rc" in tag,
                "notes": f"Release {tag} for {repo}: stability improvements, security patches, and telemetry updates.",
            }
        )

CODE_PATHS = [
    "src/auth/jwt.rs",
    "src/http/rate_limit.rs",
    "src/db/pool.rs",
    "src/billing/ledger.rs",
    "src/webhooks/retry.rs",
    "src/metrics/otel.rs",
]
CODE_HITS = []
for repo in REPO_NAMES:
    for path in CODE_PATHS:
        for k in range(3):
            CODE_HITS.append(
                {
                    "repo": repo,
                    "path": path,
                    "line": RNG.randint(15, 380),
                    "text": f"// check rate limit and retry policy for {repo} ({path} #{k + 1})",
                }
            )


# ---------------------------------------------------------------------------
# 5. Generate Deploys (90) & Incidents (160) with clean deploy-regression pairs
# ---------------------------------------------------------------------------
DEPLOYS = []
INCIDENTS = []

# Reserve 8 deterministic (service, date) pairs for prod deploy -> P1 incident regressions
REGRESSION_SPECS = [
    ("auth-gateway", "2026-03-14", "v4.12.0", "alice"),
    ("checkout-svc", "2026-04-02", "v2.19.3", "erin"),
    ("edge-proxy", "2026-05-19", "v3.8.1", "bob"),
    ("payout-worker", "2026-06-11", "v1.42.0", "frank"),
    ("search-index", "2026-07-07", "v5.4.2", "ivan"),
    ("event-ingest", "2026-08-23", "v2.31.0", "maya"),
    ("secret-vault", "2026-09-15", "v1.18.4", "carol"),
    ("ssr-renderer", "2026-10-04", "v6.2.0", "quinn"),
]
REGRESSION_DATES = {(svc, d) for svc, d, _, _ in REGRESSION_SPECS}

used_prod_deploy_keys = set()
used_p1_incident_keys = set()

dep_num = 1000
inc_num = 1000

for svc, date_str, ver, deployer in REGRESSION_SPECS:
    dep_num += 1
    used_prod_deploy_keys.add((svc, date_str))
    DEPLOYS.append(
        {
            "id": f"DEP-{dep_num}",
            "service": svc,
            "version": ver,
            "env": "prod",
            "deployer": deployer,
            "deployed_at": f"{date_str}T13:15:00Z",
            "commit_sha": rand_sha(),
            "status": "completed",
            "notes": (
                f"Production rollout of {svc} {ver} by @{deployer}. "
                f"Includes schema migration and connection pool tuning across us-east-1 and eu-central-1."
            ),
        }
    )
    inc_num += 1
    used_p1_incident_keys.add((svc, date_str))
    dur = RNG.randint(35, 165)
    st = "open" if inc_num % 3 == 0 else "resolved"
    INCIDENTS.append(
        {
            "id": f"INC-{inc_num}",
            "service": svc,
            "severity": "P1",
            "status": st,
            "duration_min": dur,
            "started_at": f"{date_str}T14:42:00Z",
            "resolved_at": None if st != "resolved" else f"{date_str}T17:10:00Z",
            "commander": SERVICE_BY_NAME[svc]["oncall"],
            "summary": f"Elevated 5xx error spike on {svc} immediately following production rollout {ver}",
            "stack_trace": make_stack_trace(svc, "P1", f"INC-{inc_num}"),
        }
    )

# Add 82 more deploys (total 90), ensuring no accidental extra prod-deploy + P1 same-day collisions
# and no duplicate prod deploy on same (service, date)
for i in range(82):
    dep_num += 1
    svc = SERVICE_NAMES[i % len(SERVICE_NAMES)]
    env = RNG.choices(["prod", "staging", "dev"], weights=[45, 35, 20])[0]
    while True:
        dt = BASE_DT + timedelta(days=RNG.randint(1, 290), hours=RNG.randint(0, 23), minutes=RNG.randint(0, 59))
        dstr = dt.strftime("%Y-%m-%d")
        if env == "prod" and (svc, dstr) in used_prod_deploy_keys:
            continue
        break
    if env == "prod":
        used_prod_deploy_keys.add((svc, dstr))
    deployer = RNG.choice(TEAM_USERS[SERVICE_BY_NAME[svc]["team"]])
    ver = f"v{RNG.randint(1,6)}.{RNG.randint(0,40)}.{RNG.randint(0,9)}"
    DEPLOYS.append(
        {
            "id": f"DEP-{dep_num}",
            "service": svc,
            "version": ver,
            "env": env,
            "deployer": deployer,
            "deployed_at": fmt_ts(dt),
            "commit_sha": rand_sha(),
            "status": RNG.choices(["completed", "rolled_back"], weights=[92, 8])[0],
            "notes": (
                f"Standard {env} deployment of {svc} {ver} triggered by @{deployer}. "
                f"Canary checks passed after 10m bake window; automated rollback alarms armed."
            ),
        }
    )

# Add 152 more incidents (total 160), weighting top hotspot services so top 3 P1/P2 services are distinct
HOTSPOT_WEIGHTS = []
for s in SERVICES:
    if s["name"] == "checkout-svc":
        HOTSPOT_WEIGHTS.append(22)
    elif s["name"] == "edge-proxy":
        HOTSPOT_WEIGHTS.append(17)
    elif s["name"] == "event-ingest":
        HOTSPOT_WEIGHTS.append(13)
    elif s["name"] == "auth-gateway":
        HOTSPOT_WEIGHTS.append(8)
    else:
        HOTSPOT_WEIGHTS.append(3)

INC_SUMMARIES = [
    "Elevated p99 latency on upstream gRPC calls",
    "Database replica lag exceeded 30s threshold",
    "Worker pod OOMKill loop during nightly batch",
    "TLS certificate renewal webhook timed out",
    "Redis cluster slot migration caused brief 503 burst",
    "Kafka consumer group stalled on partition rebalance",
    "DNS resolution timeouts in eu-central-1 zone B",
    "Circuit breaker tripped due to downstream saturation",
]

for i in range(152):
    inc_num += 1
    svc = RNG.choices(SERVICE_NAMES, weights=HOTSPOT_WEIGHTS)[0]
    sev = RNG.choices(["P1", "P2", "P3", "P4"], weights=[16, 28, 36, 20])[0]
    status = RNG.choices(["open", "investigating", "mitigated", "resolved"], weights=[14, 12, 14, 60])[0]
    # Keep P1 incidents off existing prod deploy dates so regression set is exact & unambiguous
    while True:
        dt = BASE_DT + timedelta(days=RNG.randint(1, 290), hours=RNG.randint(0, 23), minutes=RNG.randint(0, 59))
        dstr = dt.strftime("%Y-%m-%d")
        if sev == "P1" and ((svc, dstr) in used_prod_deploy_keys or (svc, dstr) in used_p1_incident_keys):
            continue
        break
    if sev == "P1":
        used_p1_incident_keys.add((svc, dstr))
    dur = RNG.randint(18, 210)
    res_dt = fmt_ts(dt + timedelta(minutes=dur)) if status in ("resolved", "mitigated") else None
    INCIDENTS.append(
        {
            "id": f"INC-{inc_num}",
            "service": svc,
            "severity": sev,
            "status": status,
            "duration_min": dur,
            "started_at": fmt_ts(dt),
            "resolved_at": res_dt,
            "commander": RNG.choice(TEAM_USERS[SERVICE_BY_NAME[svc]["team"]]),
            "summary": f"{RNG.choice(INC_SUMMARIES)} in {svc}",
            "stack_trace": make_stack_trace(svc, sev, f"INC-{inc_num}"),
        }
    )

# Ensure P1/P2 averages for every service avoid .x5 midpoints and .0 exact integers
p12_by_svc = defaultdict(list)
for inc in INCIDENTS:
    if inc["severity"] in ("P1", "P2"):
        p12_by_svc[inc["service"]].append(inc)
for svc, lst in p12_by_svc.items():
    avg = sum(x["duration_min"] for x in lst) / len(lst)
    r1 = round(avg, 1)
    # Check if avg * 10 is close to half-integer OR r1 is an exact integer (.0)
    scaled = avg * 10
    frac = scaled - math.floor(scaled)
    if (0.42 <= frac <= 0.58) or abs(r1 - round(r1)) < 1e-9:
        lst[0]["duration_min"] += 1
        avg = sum(x["duration_min"] for x in lst) / len(lst)
        r1 = round(avg, 1)
        scaled = avg * 10
        frac = scaled - math.floor(scaled)
        if (0.42 <= frac <= 0.58) or abs(r1 - round(r1)) < 1e-9:
            lst[0]["duration_min"] += 2


# ---------------------------------------------------------------------------
# 6. Generate Linear Tickets (150), Projects (12), Cycles (10)
# ---------------------------------------------------------------------------
TICKET_TITLES = [
    "Enforce circuit breaker timeout on edge ingress",
    "Add automated secret rotation for vault tokens",
    "Eliminate N+1 query in invoice PDF generator",
    "Backfill missing OpenTelemetry spans on retries",
    "Harden webhook HMAC verification for legacy clients",
    "Reduce p99 tail latency in search index shards",
    "Fix memory pressure in streaming event consumer",
    "Migrate checkout idempotency keys to composite index",
    "Add canary rollback trigger on elevated 5xx ratio",
    "Resolve hydration mismatch on admin billing table",
    "Implement per-tenant token bucket rate limiting",
    "Audit IAM roles for least-privilege pod access",
    "Add dead-letter replay dashboard for payout worker",
    "Optimize cold start bundle size for SSR renderer",
    "Fix intermittent deadlock in ledger settlement job",
]
TICKET_LABELS = ["reliability", "security", "tech-debt", "perf", "customer", "slo", "compliance"]

TICKETS = []
for i in range(150):
    tid = f"ENG-{101 + i}"
    svc = SERVICE_NAMES[i % len(SERVICE_NAMES)]
    owner_team = SERVICE_BY_NAME[svc]["team"]
    # ~22% cross-team tickets (filed under a different ticket.team than the owning service's team)
    if i % 5 == 0:
        other_teams = [t["key"] for t in TEAMS if t["key"] != owner_team]
        ticket_team = other_teams[i % len(other_teams)]
    else:
        ticket_team = owner_team
    priority = RNG.choices(["urgent", "high", "medium", "low"], weights=[22, 28, 32, 18])[0]
    status = RNG.choices(["open", "in_progress", "blocked", "done"], weights=[32, 26, 12, 30])[0]
    assignee = RNG.choice(TEAM_USERS[owner_team] if i % 4 != 0 else LOGINS)
    title = TICKET_TITLES[i % len(TICKET_TITLES)]
    dt = BASE_DT + timedelta(days=RNG.randint(1, 275), hours=RNG.randint(0, 23))
    upd = dt + timedelta(days=RNG.randint(1, 20))
    TICKETS.append(
        {
            "id": tid,
            "title": title,
            "team": ticket_team,
            "service": svc,
            "priority": priority,
            "status": status,
            "assignee": assignee,
            "labels": RNG.sample(TICKET_LABELS, RNG.randint(1, 2)),
            "points": RNG.choice([1, 2, 3, 5, 8]),
            "created_at": fmt_ts(dt),
            "updated_at": fmt_ts(upd),
            "description": make_ticket_desc(title, svc, ticket_team, priority),
            "comments": [
                {
                    "author": RNG.choice(LOGINS),
                    "created_at": fmt_ts(dt + timedelta(hours=12)),
                    "body": f"Triaged for {svc}; linked to Q3 reliability OKR and awaiting staging verification.",
                }
            ],
        }
    )

PROJECTS = [
    {
        "id": f"PRJ-{i + 1}",
        "name": name,
        "team": team,
        "status": st,
        "lead": TEAM_USERS[team][0],
        "target_date": f"2026-{6 + (i % 6):02d}-28",
        "summary": f"Initiative {name} led by team {team} covering reliability and cost optimization.",
    }
    for i, (name, team, st) in enumerate(
        [
            ("Zero-Trust Service Mesh", "platform", "in_progress"),
            ("Multi-Region Active-Active", "platform", "in_progress"),
            ("Instant Payouts v2", "payments", "in_progress"),
            ("Automated Tax Reconciliation", "payments", "planned"),
            ("GraphQL Federation Gateway", "core-api", "in_progress"),
            ("API v3 Deprecation Cleanup", "core-api", "completed"),
            ("Real-Time Lakehouse Ingest", "data", "in_progress"),
            ("Feature Store Low-Latency Cache", "data", "planned"),
            ("Design System v4 Migration", "frontend", "in_progress"),
            ("Edge SSR Streaming Rollout", "frontend", "completed"),
            ("Secrets Automation Phase 2", "platform", "in_progress"),
            ("Billing Self-Serve Portal", "payments", "in_progress"),
        ]
    )
]

CYCLES = []
for i, t in enumerate(TEAMS):
    for active, offset, label in [(False, 0, "Cycle 24"), (True, 14, "Cycle 25")]:
        CYCLES.append(
            {
                "id": f"CYC-{t['key']}-{25 if active else 24}",
                "team": t["key"],
                "name": f"{t['key']} {label}",
                "start_date": fmt_ts(datetime(2026, 10, 1, tzinfo=timezone.utc) + timedelta(days=offset))[:10],
                "end_date": fmt_ts(datetime(2026, 10, 14, tzinfo=timezone.utc) + timedelta(days=offset))[:10],
                "active": active,
                "completed_points": RNG.randint(24, 52),
                "total_points": RNG.randint(55, 72),
            }
        )

# ---------------------------------------------------------------------------
# 7. Secondary operational data (alerts, SLOs, clusters, runners, flaky tests)
# ---------------------------------------------------------------------------
ALERTS = [
    {
        "id": f"ALT-{200 + i}",
        "service": SERVICE_NAMES[i % len(SERVICE_NAMES)],
        "severity": RNG.choice(["critical", "warning", "info"]),
        "status": RNG.choice(["firing", "acknowledged", "resolved"]),
        "rule": RNG.choice(["HighErrorRate5xx", "LatencyP99Breach", "PodRestartLoop", "QueueDepthHigh"]),
        "triggered_at": fmt_ts(BASE_DT + timedelta(days=RNG.randint(200, 295), hours=RNG.randint(0, 23))),
    }
    for i in range(40)
]

SLOS = [
    {
        "service": s["name"],
        "team": s["team"],
        "target_pct": 99.95 if s["tier"] == "tier-1" else 99.9,
        "current_pct": round(99.98 - (0.35 if s["health"] == "down" else (0.12 if s["health"] == "degraded" else 0.01)), 3),
        "error_budget_remaining_pct": 0.0 if s["health"] == "down" else (24.5 if s["health"] == "degraded" else 86.2),
    }
    for s in SERVICES
]

CLUSTERS = [
    {"name": "prod-us-east-1", "env": "prod", "region": "us-east-1", "nodes": 48, "k8s_version": "1.31.2"},
    {"name": "prod-us-west-2", "env": "prod", "region": "us-west-2", "nodes": 36, "k8s_version": "1.31.2"},
    {"name": "prod-eu-central-1", "env": "prod", "region": "eu-central-1", "nodes": 32, "k8s_version": "1.31.2"},
    {"name": "staging-us-east-1", "env": "staging", "region": "us-east-1", "nodes": 14, "k8s_version": "1.31.4"},
    {"name": "staging-eu-central-1", "env": "staging", "region": "eu-central-1", "nodes": 10, "k8s_version": "1.31.4"},
    {"name": "dev-us-west-2", "env": "dev", "region": "us-west-2", "nodes": 8, "k8s_version": "1.32.0-rc.1"},
]

RUNNERS = [
    {"id": f"gh-linux-xl-{i + 1}", "arch": "x86_64", "vcpu": 16, "ram_gb": 64, "status": "busy" if i < 5 else "idle"}
    for i in range(8)
]

FLAKY_TESTS = [
    {
        "repo": REPO_NAMES[i % len(REPO_NAMES)],
        "test": f"tests::integration::case_{i + 1:02d}",
        "workflow": WORKFLOWS[i % len(WORKFLOWS)][0],
        "flake_rate_pct": round(RNG.uniform(2.5, 28.0), 1),
        "failures_30d": RNG.randint(3, 29),
    }
    for i in range(18)
]

# ---------------------------------------------------------------------------
# 8. Assemble 60-tool Catalog (14 github, 12 linear, 12 ci, 11 incidents, 11 cloud)
# ---------------------------------------------------------------------------
def p(name, kind="string", required=False, desc=""):
    return {"name": name, "type": kind, "required": required, "desc": desc}


TOOLS = [
    # --- github (14) ---
    {
        "op": "github_list_repos",
        "command": "github list-repos",
        "description": "List repositories with optional team filter. Returns: repo, default_branch, team, language, stars, visibility.",
        "params": [p("team", desc="Owning team key"), p("limit", "int", desc="Max rows")],
        "example": "github list-repos --team platform",
        "aliases": ["github", "repo", "repository", "list"],
    },
    {
        "op": "github_get_repo",
        "command": "github get-repo",
        "description": "Get metadata and open counts for one repository. Returns: repo, default_branch, team, language, open_issues, open_prs, commits.",
        "params": [p("repo", required=True, desc="Repository, e.g. acme/api")],
        "example": 'github get-repo --repo "acme/api"',
        "aliases": ["github", "repo", "stats", "info"],
    },
    {
        "op": "github_list_prs",
        "command": "github list-prs",
        "description": "List pull requests with optional repo/state/author/label filters. Returns: repo, number, title, state, draft, author, head_sha, branch, labels, updated_at, created_at, body.",
        "params": [
            p("repo", desc="Repository, e.g. acme/api"),
            p("state", desc="open, merged, or closed"),
            p("author", desc="Author login"),
            p("label", desc="Filter by label"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": 'github list-prs --repo "acme/api" --state open',
        "aliases": ["github", "pr", "pull", "request", "draft", "head_sha"],
    },
    {
        "op": "github_get_pr",
        "command": "github get-pr",
        "description": "Get a single pull request by repo and number. Returns full PR record with comments and body.",
        "params": [p("repo", required=True, desc="Repository"), p("number", "int", required=True, desc="PR number")],
        "example": 'github get-pr --repo "acme/api" --number 1005',
        "aliases": ["github", "pr", "pull", "detail"],
    },
    {
        "op": "github_list_pr_reviews",
        "command": "github list-pr-reviews",
        "description": "List review comments for a pull request. Returns: author, created_at, body.",
        "params": [p("repo", required=True, desc="Repository"), p("number", "int", required=True, desc="PR number")],
        "example": 'github list-pr-reviews --repo "acme/api" --number 1005',
        "aliases": ["github", "pr", "review", "comment"],
    },
    {
        "op": "github_list_issues",
        "command": "github list-issues",
        "description": "List GitHub issues across all or one repo with optional state/label/author/assignee filters. Returns: repo, number, title, state, labels, author, assignee, created_at, updated_at, body.",
        "params": [
            p("repo", desc="Repository, e.g. acme/api"),
            p("state", desc="open or closed"),
            p("label", desc="Filter by label, e.g. security"),
            p("author", desc="Author login"),
            p("assignee", desc="Assignee login"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": "github list-issues --state open --label security",
        "aliases": ["github", "issue", "bug", "security", "label"],
    },
    {
        "op": "github_get_issue",
        "command": "github get-issue",
        "description": "Get a single GitHub issue by repo and number. Returns full issue record.",
        "params": [p("repo", required=True, desc="Repository"), p("number", "int", required=True, desc="Issue number")],
        "example": 'github get-issue --repo "acme/api" --number 205',
        "aliases": ["github", "issue", "detail"],
    },
    {
        "op": "github_list_commits",
        "command": "github list-commits",
        "description": "List commits across all or one repo with optional author/branch filters. Returns: repo, sha, branch, message, author, date, additions, deletions, files_changed.",
        "params": [
            p("repo", desc="Repository, e.g. acme/api"),
            p("author", desc="Author login"),
            p("branch", desc="Branch name"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": 'github list-commits --repo "acme/api"',
        "aliases": ["github", "commit", "author", "contributor", "additions", "deletions", "lines"],
    },
    {
        "op": "github_get_commit",
        "command": "github get-commit",
        "description": "Get a single commit by repo and sha. Returns commit record with additions and deletions.",
        "params": [p("repo", required=True, desc="Repository"), p("sha", required=True, desc="Commit SHA")],
        "example": 'github get-commit --repo "acme/api" --sha abcdef012345',
        "aliases": ["github", "commit", "sha"],
    },
    {
        "op": "github_list_branches",
        "command": "github list-branches",
        "description": "List branches in a repository. Returns: repo, name, head_sha, protected.",
        "params": [p("repo", required=True, desc="Repository")],
        "example": 'github list-branches --repo "acme/api"',
        "aliases": ["github", "branch", "ref"],
    },
    {
        "op": "github_list_releases",
        "command": "github list-releases",
        "description": "List releases for all or one repository, newest first. Returns: repo, tag, name, author, published_at, prerelease, notes.",
        "params": [p("repo", desc="Repository"), p("limit", "int", desc="Max rows")],
        "example": 'github list-releases --repo "acme/api"',
        "aliases": ["github", "release", "tag", "version"],
    },
    {
        "op": "github_search_code",
        "command": "github search-code",
        "description": "Search source code across repositories. Returns: repo, path, line, text.",
        "params": [p("query", required=True, desc="Search text"), p("repo", desc="Optional repository filter"), p("limit", "int", desc="Max rows")],
        "example": 'github search-code --query "rate limit"',
        "aliases": ["github", "search", "code", "grep"],
    },
    {
        "op": "github_list_users",
        "command": "github list-users",
        "description": "List organization engineers with optional team/role filter. Returns: login, name, team, role, email, timezone.",
        "params": [p("team", desc="Team key"), p("role", desc="Role name"), p("limit", "int", desc="Max rows")],
        "example": "github list-users --team platform",
        "aliases": ["github", "user", "engineer", "member", "people"],
    },
    {
        "op": "github_get_user",
        "command": "github get-user",
        "description": "Get one user profile by login. Returns: login, name, team, role, email, timezone.",
        "params": [p("login", required=True, desc="User login")],
        "example": "github get-user --login alice",
        "aliases": ["github", "user", "profile"],
    },
    # --- linear (12) ---
    {
        "op": "linear_list_tickets",
        "command": "linear list-tickets",
        "description": "List Linear tickets with optional team/service/status/priority/assignee filters. Returns: id, title, team, service, priority, status, assignee, labels, points, created_at, description.",
        "params": [
            p("team", desc="Ticket team key"),
            p("service", desc="Service name"),
            p("status", desc="open, in_progress, blocked, or done"),
            p("priority", desc="urgent, high, medium, or low"),
            p("assignee", desc="Assignee login"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": "linear list-tickets --priority urgent",
        "aliases": ["linear", "ticket", "issue", "priority", "urgent", "backlog"],
    },
    {
        "op": "linear_get_ticket",
        "command": "linear get-ticket",
        "description": "Get a single Linear ticket by id. Returns full ticket record with description and comments.",
        "params": [p("id", required=True, desc="Ticket id, e.g. ENG-101")],
        "example": "linear get-ticket --id ENG-101",
        "aliases": ["linear", "ticket", "detail"],
    },
    {
        "op": "linear_search_tickets",
        "command": "linear search-tickets",
        "description": "Search Linear tickets by text in title or description. Returns matching ticket records.",
        "params": [p("query", required=True, desc="Search text"), p("team", desc="Team key"), p("status", desc="Ticket status"), p("limit", "int", desc="Max rows")],
        "example": 'linear search-tickets --query "circuit breaker"',
        "aliases": ["linear", "search", "ticket", "find"],
    },
    {
        "op": "linear_list_comments",
        "command": "linear list-comments",
        "description": "List comments on a Linear ticket. Returns: author, created_at, body.",
        "params": [p("ticket_id", required=True, desc="Ticket id, e.g. ENG-101")],
        "example": "linear list-comments --ticket_id ENG-101",
        "aliases": ["linear", "comment", "ticket"],
    },
    {
        "op": "linear_list_projects",
        "command": "linear list-projects",
        "description": "List Linear projects with optional team/status filter. Returns: id, name, team, status, lead, target_date, summary.",
        "params": [p("team", desc="Team key"), p("status", desc="in_progress, planned, or completed"), p("limit", "int", desc="Max rows")],
        "example": "linear list-projects --team platform",
        "aliases": ["linear", "project", "roadmap"],
    },
    {
        "op": "linear_get_project",
        "command": "linear get-project",
        "description": "Get a single Linear project by id. Returns full project record.",
        "params": [p("id", required=True, desc="Project id, e.g. PRJ-1")],
        "example": "linear get-project --id PRJ-1",
        "aliases": ["linear", "project", "detail"],
    },
    {
        "op": "linear_list_cycles",
        "command": "linear list-cycles",
        "description": "List Linear sprint cycles with optional team/active filter. Returns: id, team, name, start_date, end_date, active, completed_points, total_points.",
        "params": [p("team", desc="Team key"), p("active", "bool", desc="Filter by active cycle")],
        "example": "linear list-cycles --active true",
        "aliases": ["linear", "cycle", "sprint"],
    },
    {
        "op": "linear_list_teams",
        "command": "linear list-teams",
        "description": "List Linear engineering teams. Returns: key, name, lead, member_count, slack_channel.",
        "params": [p("limit", "int", desc="Max rows")],
        "example": "linear list-teams",
        "aliases": ["linear", "team"],
    },
    {
        "op": "linear_get_team",
        "command": "linear get-team",
        "description": "Get a single Linear team record by key. Returns: key, name, lead, member_count, slack_channel.",
        "params": [p("team", required=True, desc="Team key, e.g. platform")],
        "example": "linear get-team --team platform",
        "aliases": ["linear", "team", "detail"],
    },
    {
        "op": "linear_list_labels",
        "command": "linear list-labels",
        "description": "List Linear ticket labels with usage counts. Returns: label, count.",
        "params": [p("team", desc="Optional team key")],
        "example": "linear list-labels",
        "aliases": ["linear", "label", "tag"],
    },
    {
        "op": "linear_list_blocked",
        "command": "linear list-blocked",
        "description": "List blocked Linear tickets (status == blocked). Returns ticket records.",
        "params": [p("team", desc="Team key"), p("service", desc="Service name")],
        "example": "linear list-blocked --team platform",
        "aliases": ["linear", "blocked", "ticket"],
    },
    {
        "op": "linear_team_backlog_stats",
        "command": "linear team-backlog-stats",
        "description": "Aggregate ticket counts by status and priority filtered by ticket.team (not cloud service ownership). Returns counts object.",
        "params": [p("team", required=True, desc="Ticket team key")],
        "example": "linear team-backlog-stats --team platform",
        "aliases": ["linear", "stats", "backlog", "summary"],
    },
    # --- ci (12) ---
    {
        "op": "ci_list_runs",
        "command": "ci list-runs",
        "description": "List CI runs (newest created_at first) with optional repo/workflow/branch/status/commit_sha filters. Returns: id, repo, workflow, branch, commit_sha, status, duration_sec, failed_job, log_excerpt, created_at.",
        "params": [
            p("repo", desc="Repository, e.g. acme/api"),
            p("workflow", desc="Workflow name"),
            p("branch", desc="Branch name, e.g. main"),
            p("status", desc="success, failure, or cancelled"),
            p("commit_sha", desc="Commit SHA"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": 'ci list-runs --repo "acme/api" --branch main --status success',
        "aliases": ["ci", "run", "build", "workflow", "pipeline", "duration", "failed"],
    },
    {
        "op": "ci_get_run",
        "command": "ci get-run",
        "description": "Get a single CI run by id. Returns full CI run record including log_excerpt.",
        "params": [p("id", required=True, desc="Run id, e.g. RUN-5001")],
        "example": "ci get-run --id RUN-5001",
        "aliases": ["ci", "run", "detail"],
    },
    {
        "op": "ci_get_run_logs",
        "command": "ci get-run-logs",
        "description": "Get log excerpt for a CI run. Returns: id, repo, workflow, status, failed_job, log_excerpt.",
        "params": [p("id", required=True, desc="Run id")],
        "example": "ci get-run-logs --id RUN-5001",
        "aliases": ["ci", "log", "output", "error"],
    },
    {
        "op": "ci_list_jobs",
        "command": "ci list-jobs",
        "description": "List individual jobs for a CI run. Returns: run_id, job, status, duration_sec.",
        "params": [p("run_id", required=True, desc="Run id")],
        "example": "ci list-jobs --run_id RUN-5001",
        "aliases": ["ci", "job", "step"],
    },
    {
        "op": "ci_list_workflows",
        "command": "ci list-workflows",
        "description": "List distinct CI workflows and overall run counts across all branches and statuses. Returns: workflow, total_runs, pass_rate.",
        "params": [p("repo", desc="Optional repository filter")],
        "example": "ci list-workflows",
        "aliases": ["ci", "workflow", "pipeline"],
    },
    {
        "op": "ci_get_latest_run",
        "command": "ci get-latest-run",
        "description": "Get the most recent CI run (by created_at) matching repo/commit_sha/branch/workflow. Returns single CI run or null.",
        "params": [
            p("repo", desc="Repository"),
            p("commit_sha", desc="Commit SHA"),
            p("branch", desc="Branch name"),
            p("workflow", desc="Workflow name"),
        ],
        "example": 'ci get-latest-run --repo "acme/api" --commit_sha abcdef012345',
        "aliases": ["ci", "latest", "run", "commit", "status"],
    },
    {
        "op": "ci_list_failed_runs",
        "command": "ci list-failed-runs",
        "description": "List failed CI runs (status == failure) newest first. Returns full CI run records.",
        "params": [p("repo", desc="Repository"), p("branch", desc="Branch"), p("workflow", desc="Workflow"), p("limit", "int", desc="Max rows")],
        "example": 'ci list-failed-runs --repo "acme/api"',
        "aliases": ["ci", "failed", "failure", "error", "flaky"],
    },
    {
        "op": "ci_list_artifacts",
        "command": "ci list-artifacts",
        "description": "List build artifacts uploaded by a CI run. Returns: run_id, name, size_kb.",
        "params": [p("run_id", required=True, desc="Run id")],
        "example": "ci list-artifacts --run_id RUN-5001",
        "aliases": ["ci", "artifact", "bundle"],
    },
    {
        "op": "ci_list_runners",
        "command": "ci list-runners",
        "description": "List CI runner fleet with optional status filter. Returns: id, arch, vcpu, ram_gb, status.",
        "params": [p("status", desc="busy or idle")],
        "example": "ci list-runners",
        "aliases": ["ci", "runner", "agent", "fleet"],
    },
    {
        "op": "ci_search_logs",
        "command": "ci search-logs",
        "description": "Search CI run log_excerpt text for a substring. Returns matching CI run records.",
        "params": [p("query", required=True, desc="Log search query"), p("repo", desc="Repository"), p("limit", "int", desc="Max rows")],
        "example": 'ci search-logs --query "503"',
        "aliases": ["ci", "search", "log", "grep"],
    },
    {
        "op": "ci_workflow_stats",
        "command": "ci workflow-stats",
        "description": "Compute run counts and average duration for one workflow with optional branch filter. Returns: workflow, total_runs, success_runs, failure_runs, avg_duration_sec.",
        "params": [p("workflow", required=True, desc="Workflow name"), p("branch", desc="Optional branch filter")],
        "example": "ci workflow-stats --workflow e2e-cypress --branch main",
        "aliases": ["ci", "workflow", "stats", "duration", "slow"],
    },
    {
        "op": "ci_list_flaky_tests",
        "command": "ci list-flaky-tests",
        "description": "List flaky test cases tracked over the last 30 days. Returns: repo, test, workflow, flake_rate_pct, failures_30d.",
        "params": [p("repo", desc="Repository"), p("limit", "int", desc="Max rows")],
        "example": 'ci list-flaky-tests --repo "acme/api"',
        "aliases": ["ci", "flaky", "test"],
    },
    # --- incidents (11) ---
    {
        "op": "incidents_list",
        "command": "incidents list",
        "description": "List incidents with optional service/severity/status filters. Returns: id, service, severity, status, duration_min, started_at, resolved_at, commander, summary, stack_trace.",
        "params": [
            p("service", desc="Service name"),
            p("severity", desc="P1, P2, P3, or P4"),
            p("status", desc="open, investigating, mitigated, or resolved"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": "incidents list --severity P1",
        "aliases": ["incidents", "incident", "outage", "severity", "p1", "p2", "hotspot"],
    },
    {
        "op": "incidents_get",
        "command": "incidents get",
        "description": "Get a single incident by id. Returns full incident record with stack_trace.",
        "params": [p("id", required=True, desc="Incident id, e.g. INC-1001")],
        "example": "incidents get --id INC-1001",
        "aliases": ["incidents", "incident", "detail"],
    },
    {
        "op": "incidents_search",
        "command": "incidents search",
        "description": "Search incidents by text in summary or stack_trace. Returns matching incident records.",
        "params": [p("query", required=True, desc="Search text"), p("severity", desc="P1-P4"), p("limit", "int", desc="Max rows")],
        "example": 'incidents search --query "TimeoutError"',
        "aliases": ["incidents", "search", "stack", "trace", "error"],
    },
    {
        "op": "incidents_get_timeline",
        "command": "incidents get-timeline",
        "description": "Get event timeline for an incident. Returns: id, events ([{timestamp, actor, note}]).",
        "params": [p("id", required=True, desc="Incident id")],
        "example": "incidents get-timeline --id INC-1001",
        "aliases": ["incidents", "timeline", "history"],
    },
    {
        "op": "incidents_list_postmortems",
        "command": "incidents list-postmortems",
        "description": "List resolved incidents with postmortem summaries. Returns: incident_id, service, severity, duration_min, root_cause.",
        "params": [p("service", desc="Service name"), p("severity", desc="Severity"), p("limit", "int", desc="Max rows")],
        "example": "incidents list-postmortems --severity P1",
        "aliases": ["incidents", "postmortem", "rca", "root_cause"],
    },
    {
        "op": "incidents_list_alerts",
        "command": "incidents list-alerts",
        "description": "List monitoring alerts with optional service/severity/status filter. Returns: id, service, severity, status, rule, triggered_at.",
        "params": [p("service", desc="Service name"), p("severity", desc="critical, warning, info"), p("status", desc="firing, acknowledged, resolved"), p("limit", "int", desc="Max rows")],
        "example": "incidents list-alerts --status firing",
        "aliases": ["incidents", "alert", "monitor", "pager"],
    },
    {
        "op": "incidents_get_oncall",
        "command": "incidents get-oncall",
        "description": "Get current on-call engineers by team or service. Returns: service, team, oncall.",
        "params": [p("team", desc="Team key"), p("service", desc="Service name")],
        "example": "incidents get-oncall --team platform",
        "aliases": ["incidents", "oncall", "responder", "pager"],
    },
    {
        "op": "incidents_list_schedules",
        "command": "incidents list-schedules",
        "description": "List on-call rotation schedules per team. Returns: team, primary, secondary, slack_channel.",
        "params": [p("team", desc="Team key")],
        "example": "incidents list-schedules",
        "aliases": ["incidents", "schedule", "rotation", "oncall"],
    },
    {
        "op": "incidents_list_escalations",
        "command": "incidents list-escalations",
        "description": "List escalation policies for services. Returns: service, team, tier, primary, lead.",
        "params": [p("service", desc="Service name")],
        "example": "incidents list-escalations",
        "aliases": ["incidents", "escalation", "policy"],
    },
    {
        "op": "incidents_service_metrics",
        "command": "incidents service-metrics",
        "description": "Compute incident count and average duration across all severities for one service. Returns: service, total, p1_p2_count, open_count, avg_duration_min.",
        "params": [p("service", required=True, desc="Service name")],
        "example": "incidents service-metrics --service checkout-svc",
        "aliases": ["incidents", "metrics", "mttr", "stats"],
    },
    {
        "op": "incidents_list_severities",
        "command": "incidents list-severities",
        "description": "Return incident counts grouped by severity (P1-P4) and open vs resolved status.",
        "params": [],
        "example": "incidents list-severities",
        "aliases": ["incidents", "severity", "summary", "breakdown"],
    },
    # --- cloud (11) ---
    {
        "op": "cloud_list_services",
        "command": "cloud list-services",
        "description": "List cloud services with optional team/health/tier/repo filters. Returns: name, team, repo, health, tier, oncall, region, cpu_pct, mem_pct, description.",
        "params": [
            p("team", desc="Owning team key, e.g. platform"),
            p("health", desc="healthy, degraded, or down"),
            p("tier", desc="tier-1, tier-2, or tier-3"),
            p("repo", desc="Repository"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": "cloud list-services --team platform",
        "aliases": ["cloud", "service", "team", "owner", "health", "unhealthy"],
    },
    {
        "op": "cloud_get_service",
        "command": "cloud get-service",
        "description": "Get details for one cloud service by name. Returns full service record.",
        "params": [p("service", required=True, desc="Service name")],
        "example": "cloud get-service --service auth-gateway",
        "aliases": ["cloud", "service", "detail"],
    },
    {
        "op": "cloud_list_deploys",
        "command": "cloud list-deploys",
        "description": "List deployments with optional service/env/deployer filters. Returns: id, service, version, env, deployer, deployed_at, commit_sha, status, notes.",
        "params": [
            p("service", desc="Service name"),
            p("env", desc="prod, staging, or dev"),
            p("deployer", desc="Deployer login"),
            p("limit", "int", desc="Max rows"),
        ],
        "example": "cloud list-deploys --env prod",
        "aliases": ["cloud", "deploy", "deployment", "release", "rollout", "prod", "regression"],
    },
    {
        "op": "cloud_get_deploy",
        "command": "cloud get-deploy",
        "description": "Get a single deployment by id. Returns full deploy record.",
        "params": [p("id", required=True, desc="Deploy id, e.g. DEP-1001")],
        "example": "cloud get-deploy --id DEP-1001",
        "aliases": ["cloud", "deploy", "detail"],
    },
    {
        "op": "cloud_list_environments",
        "command": "cloud list-environments",
        "description": "List deployment environments and active cluster counts. Returns: env, clusters, regions.",
        "params": [p("service", desc="Optional service name")],
        "example": "cloud list-environments",
        "aliases": ["cloud", "env", "environment"],
    },
    {
        "op": "cloud_get_service_health",
        "command": "cloud get-service-health",
        "description": "Get health probe status and resource usage for one service. Returns: name, team, health, cpu_pct, mem_pct, region.",
        "params": [p("service", required=True, desc="Service name")],
        "example": "cloud get-service-health --service edge-proxy",
        "aliases": ["cloud", "health", "status", "probe"],
    },
    {
        "op": "cloud_list_clusters",
        "command": "cloud list-clusters",
        "description": "List Kubernetes clusters with optional env/region filter. Returns: name, env, region, nodes, k8s_version.",
        "params": [p("env", desc="prod, staging, or dev"), p("region", desc="Cloud region")],
        "example": "cloud list-clusters --env prod",
        "aliases": ["cloud", "cluster", "k8s", "kubernetes"],
    },
    {
        "op": "cloud_list_slos",
        "command": "cloud list-slos",
        "description": "List service SLO targets and remaining error budgets. Returns: service, team, target_pct, current_pct, error_budget_remaining_pct.",
        "params": [p("service", desc="Service name"), p("team", desc="Team key")],
        "example": "cloud list-slos --team payments",
        "aliases": ["cloud", "slo", "sla", "budget", "reliability"],
    },
    {
        "op": "cloud_get_metrics",
        "command": "cloud get-metrics",
        "description": "Get live CPU, memory, and SLO snapshot for a service. Returns metrics object.",
        "params": [p("service", required=True, desc="Service name")],
        "example": "cloud get-metrics --service checkout-svc",
        "aliases": ["cloud", "metrics", "cpu", "memory", "telemetry"],
    },
    {
        "op": "cloud_list_configs",
        "command": "cloud list-configs",
        "description": "List non-secret runtime configuration entries for a service. Returns: service, env, key, value.",
        "params": [p("service", required=True, desc="Service name"), p("env", desc="prod, staging, or dev")],
        "example": "cloud list-configs --service auth-gateway --env prod",
        "aliases": ["cloud", "config", "flag", "setting"],
    },
    {
        "op": "cloud_list_dependencies",
        "command": "cloud list-dependencies",
        "description": "List upstream/downstream service dependencies. Returns: service, depends_on.",
        "params": [p("service", desc="Optional service name")],
        "example": "cloud list-dependencies --service checkout-svc",
        "aliases": ["cloud", "dependency", "graph", "topology"],
    },
]

assert len(TOOLS) == 60, f"expected 60 tools, got {len(TOOLS)}"
ns_counts = defaultdict(int)
for t in TOOLS:
    ns_counts[t["command"].split()[0]] += 1
assert dict(ns_counts) == {"github": 14, "linear": 12, "ci": 12, "incidents": 11, "cloud": 11}, ns_counts


# ---------------------------------------------------------------------------
# 9. Compute exact expected answers for all 8 real-world benchmark tasks
# ---------------------------------------------------------------------------

# Task 1: flaky_ci_prs
latest_ci_by_sha = {}
for run in sorted(
    [r for r in CI_RUNS if r["repo"] == "acme/api"],
    key=lambda r: r["created_at"],
    reverse=True,
):
    latest_ci_by_sha.setdefault(run["commit_sha"], run)

t1_rows = []
for pr in PRS:
    if pr["repo"] == "acme/api" and pr["state"] == "open" and not pr["draft"]:
        latest = latest_ci_by_sha.get(pr["head_sha"])
        if latest and latest["status"] == "failure":
            t1_rows.append(
                (
                    pr["updated_at"],
                    {
                        "number": pr["number"],
                        "title": pr["title"],
                        "author": pr["author"],
                        "failed_job": latest["failed_job"],
                    },
                )
            )
t1_rows.sort(key=lambda x: x[0], reverse=True)
assert len(t1_rows) >= 5, f"need >=5 flaky PRs, got {len(t1_rows)}"
t1_expected = [row for _, row in t1_rows[:5]]

# Task 2: incident_hotspots
t2_groups = defaultdict(list)
for inc in INCIDENTS:
    if inc["severity"] in ("P1", "P2"):
        t2_groups[inc["service"]].append(inc["duration_min"])
t2_all = [
    {
        "service": svc,
        "count": len(durs),
        "avg_duration_min": round(sum(durs) / len(durs), 1),
    }
    for svc, durs in t2_groups.items()
]
t2_all.sort(key=lambda r: (-r["count"], r["service"]))
t2_expected = t2_all[:3]

# Task 3: platform_urgent_tickets
platform_services = {s["name"] for s in SERVICES if s["team"] == "platform"}
t3_counts = defaultdict(int)
for tk in TICKETS:
    if (
        tk["service"] in platform_services
        and tk["status"] in ("open", "in_progress")
        and tk["priority"] in ("urgent", "high")
    ):
        t3_counts[tk["assignee"]] += 1
t3_expected = sorted(
    [{"assignee": k, "count": v} for k, v in t3_counts.items()],
    key=lambda r: (-r["count"], r["assignee"]),
)
assert len(t3_expected) >= 3

# Task 4: deploy_regressions
p1_by_svc_date = {}
for inc in INCIDENTS:
    if inc["severity"] == "P1":
        key = (inc["service"], inc["started_at"][:10])
        assert key not in p1_by_svc_date, f"duplicate P1 on {key}"
        p1_by_svc_date[key] = inc
t4_rows = []
for dep in DEPLOYS:
    if dep["env"] == "prod":
        inc = p1_by_svc_date.get((dep["service"], dep["deployed_at"][:10]))
        if inc:
            t4_rows.append(
                {
                    "service": dep["service"],
                    "version": dep["version"],
                    "deployer": dep["deployer"],
                    "incident_id": inc["id"],
                }
            )
t4_expected = sorted(t4_rows, key=lambda r: r["incident_id"])
assert len(t4_expected) == len(REGRESSION_SPECS), f"expected {len(REGRESSION_SPECS)} regressions, got {len(t4_expected)}"

# Task 5: heavy_contributors
t5_stats = defaultdict(lambda: [0, 0])
for c in COMMITS:
    if c["repo"] in REPO_NAMES:
        t5_stats[c["author"]][0] += 1
        t5_stats[c["author"]][1] += c["additions"] + c["deletions"]
t5_all = [
    {"author": author, "commits": cnt, "lines": lines}
    for author, (cnt, lines) in t5_stats.items()
]
t5_all.sort(key=lambda r: (-r["lines"], r["author"]))
assert t5_all[2]["lines"] > t5_all[3]["lines"], "top 3 heavy contributors should have distinct lines"
t5_expected = t5_all[:3]

# Task 6: slow_ci_workflows
t6_groups = defaultdict(list)
for r in CI_RUNS:
    if r["status"] == "success" and r["branch"] == "main":
        t6_groups[r["workflow"]].append(r["duration_sec"])
t6_all = [
    {
        "workflow": wf,
        "avg_sec": int(round(sum(durs) / len(durs))),
        "runs": len(durs),
    }
    for wf, durs in t6_groups.items()
]
t6_all.sort(key=lambda r: (-r["avg_sec"], r["workflow"]))
assert t6_all[2]["avg_sec"] > t6_all[3]["avg_sec"], "top 3 workflows should have distinct avg_sec"
t6_expected = t6_all[:3]

# Task 7: stale_security_issues
t7_all = [
    {
        "repo": iss["repo"],
        "number": iss["number"],
        "title": iss["title"],
        "created_at": iss["created_at"],
    }
    for iss in ISSUES
    if iss["state"] == "open" and "security" in iss["labels"]
]
t7_all.sort(key=lambda r: r["created_at"])
assert len(t7_all) >= 5
t7_expected = t7_all[:5]

# Task 8: team_ops_summary
team_services_map = defaultdict(set)
for s in SERVICES:
    team_services_map[s["team"]].add(s["name"])

t8_rows = []
for team, svcs in team_services_map.items():
    open_inc = sum(
        1
        for inc in INCIDENTS
        if inc["service"] in svcs and inc["status"] in ("open", "investigating")
    )
    urgent_tk = sum(
        1
        for tk in TICKETS
        if tk["service"] in svcs
        and tk["priority"] == "urgent"
        and tk["status"] in ("open", "in_progress")
    )
    unhealthy = sum(
        1 for s in SERVICES if s["team"] == team and s["health"] in ("degraded", "down")
    )
    t8_rows.append(
        {
            "team": team,
            "open_incidents": open_inc,
            "urgent_tickets": urgent_tk,
            "unhealthy_services": unhealthy,
        }
    )
t8_expected = sorted(t8_rows, key=lambda r: (-r["open_incidents"], r["team"]))


# ---------------------------------------------------------------------------
# 10. Tasks with unambiguous prompts + Nu & JS reference scripts
# ---------------------------------------------------------------------------
TASKS = [
    {
        "id": "flaky_ci_prs",
        "prompt": (
            'In repository acme/api, find open non-draft pull requests (state == "open", draft == false) '
            'whose latest CI run (matching commit_sha == pr.head_sha with the most recent created_at) '
            'has status == "failure". Return the top 5 sorted by PR updated_at descending, '
            "with fields: number, title, author, failed_job."
        ),
        "direct_calls": [
            {"tool": "github_list_prs", "args": {"repo": "acme/api", "state": "open"}},
            {"tool": "ci_list_runs", "args": {"repo": "acme/api"}},
        ],
        "nu_script": (
            'let latest = (ci list-runs --repo "acme/api" | sort-by created_at -r | uniq-by commit_sha | select commit_sha status failed_job)\n'
            'github list-prs --repo "acme/api" --state open\n'
            "| where not draft\n"
            "| join $latest head_sha commit_sha\n"
            '| where status == "failure"\n'
            "| sort-by updated_at -r\n"
            "| first 5\n"
            "| select number title author failed_job"
        ),
        "js_script": (
            'const [prs, runs] = await Promise.all([\n'
            '  tools.github.list_prs({ repo: "acme/api", state: "open" }),\n'
            '  tools.ci.list_runs({ repo: "acme/api" }),\n'
            "]);\n"
            "const latest = new Map();\n"
            "for (const r of [...runs].sort((a, b) => b.created_at.localeCompare(a.created_at))) {\n"
            "  if (!latest.has(r.commit_sha)) latest.set(r.commit_sha, r);\n"
            "}\n"
            "return prs\n"
            '  .filter(p => !p.draft && latest.get(p.head_sha)?.status === "failure")\n'
            "  .sort((a, b) => b.updated_at.localeCompare(a.updated_at))\n"
            "  .slice(0, 5)\n"
            "  .map(p => ({ number: p.number, title: p.title, author: p.author, failed_job: latest.get(p.head_sha).failed_job }));"
        ),
        "expected": t1_expected,
    },
    {
        "id": "incident_hotspots",
        "prompt": (
            'Across all incidents (any status), filter to severity "P1" or "P2", group by service, '
            "and compute count and avg_duration_min (average duration_min rounded to 1 decimal place). "
            "Return the top 3 services sorted by count descending, tie-breaking by service ascending."
        ),
        "direct_calls": [{"tool": "incidents_list", "args": {}}],
        "nu_script": (
            'incidents list\n'
            '| where severity in ["P1" "P2"]\n'
            "| group-by service\n"
            "| items {|svc rows| {service: $svc, count: ($rows | length), avg_duration_min: ($rows | get duration_min | math avg | math round --precision 1)}}\n"
            "| sort-by service -r\n"
            "| sort-by count -r\n"
            "| first 3"
        ),
        "js_script": (
            "const incs = await tools.incidents.list({});\n"
            "const g = {};\n"
            'for (const i of incs) if (i.severity === "P1" || i.severity === "P2") (g[i.service] ||= []).push(i.duration_min);\n'
            "return Object.entries(g)\n"
            "  .map(([service, d]) => ({ service, count: d.length, avg_duration_min: Math.round((d.reduce((a, b) => a + b, 0) / d.length) * 10) / 10 }))\n"
            "  .sort((a, b) => b.count - a.count || a.service.localeCompare(b.service))\n"
            "  .slice(0, 3);"
        ),
        "expected": t2_expected,
    },
    {
        "id": "platform_urgent_tickets",
        "prompt": (
            'Find Linear tickets with status in ["open", "in_progress"] and priority in ["urgent", "high"] '
            'whose service is owned by team "platform" in cloud services (match by cloud service ownership, '
            "not ticket.team). Group by assignee and return [{assignee, count}] sorted by count descending "
            "then assignee ascending."
        ),
        "direct_calls": [
            {"tool": "cloud_list_services", "args": {"team": "platform"}},
            {"tool": "linear_list_tickets", "args": {}},
        ],
        "nu_script": (
            'let svcs = (cloud list-services --team platform | get name)\n'
            "linear list-tickets\n"
            '| where ($it.service in $svcs) and ($it.status in ["open" "in_progress"]) and ($it.priority in ["urgent" "high"])\n'
            "| group-by assignee\n"
            "| items {|a rows| {assignee: $a, count: ($rows | length)}}\n"
            "| sort-by assignee -r\n"
            "| sort-by count -r"
        ),
        "js_script": (
            'const [svcs, tickets] = await Promise.all([\n'
            '  tools.cloud.list_services({ team: "platform" }),\n'
            "  tools.linear.list_tickets({}),\n"
            "]);\n"
            "const set = new Set(svcs.map(s => s.name));\n"
            "const counts = {};\n"
            "for (const t of tickets) {\n"
            '  if (set.has(t.service) && (t.status === "open" || t.status === "in_progress") && (t.priority === "urgent" || t.priority === "high")) {\n'
            "    counts[t.assignee] = (counts[t.assignee] || 0) + 1;\n"
            "  }\n"
            "}\n"
            "return Object.entries(counts)\n"
            "  .map(([assignee, count]) => ({ assignee, count }))\n"
            "  .sort((a, b) => b.count - a.count || a.assignee.localeCompare(b.assignee));"
        ),
        "expected": t3_expected,
    },
    {
        "id": "deploy_regressions",
        "prompt": (
            'Find production deployments (env == "prod") that match a P1 incident (severity == "P1", any status) '
            "on the same service and the same UTC date (first 10 characters YYYY-MM-DD of deployed_at and started_at). "
            "Return [{service, version, deployer, incident_id}] sorted by incident_id ascending."
        ),
        "direct_calls": [
            {"tool": "cloud_list_deploys", "args": {"env": "prod"}},
            {"tool": "incidents_list", "args": {"severity": "P1"}},
        ],
        "nu_script": (
            'let p1s = (incidents list --severity P1 | each {|i| {key: $"($i.service)|($i.started_at | str substring 0..9)", incident_id: $i.id}})\n'
            'cloud list-deploys --env prod\n'
            '| insert key {|d| $"($d.service)|($d.deployed_at | str substring 0..9)"}\n'
            "| join $p1s key\n"
            "| sort-by incident_id\n"
            "| select service version deployer incident_id"
        ),
        "js_script": (
            'const [deploys, incs] = await Promise.all([\n'
            '  tools.cloud.list_deploys({ env: "prod" }),\n'
            '  tools.incidents.list({ severity: "P1" }),\n'
            "]);\n"
            "const map = new Map(incs.map(i => [`${i.service}|${i.started_at.slice(0, 10)}`, i.id]));\n"
            "return deploys\n"
            "  .map(d => ({ d, incident_id: map.get(`${d.service}|${d.deployed_at.slice(0, 10)}`) }))\n"
            "  .filter(x => x.incident_id)\n"
            "  .map(({ d, incident_id }) => ({ service: d.service, version: d.version, deployer: d.deployer, incident_id }))\n"
            "  .sort((a, b) => a.incident_id.localeCompare(b.incident_id));"
        ),
        "expected": t4_expected,
    },
    {
        "id": "heavy_contributors",
        "prompt": (
            "Across repositories acme/api, acme/web, and beta/worker, find the top 3 commit authors by total "
            "lines changed (sum of additions + deletions across all their commits). "
            "Return [{author, commits, lines}] sorted by lines descending (tie-break by author ascending)."
        ),
        "direct_calls": [
            {"tool": "github_list_commits", "args": {"repo": r}} for r in REPO_NAMES
        ],
        "nu_script": (
            '["acme/api" "acme/web" "beta/worker"]\n'
            "| each {|r| github list-commits --repo $r}\n"
            "| flatten\n"
            "| group-by author\n"
            "| items {|a rows| {author: $a, commits: ($rows | length), lines: (($rows | get additions | math sum) + ($rows | get deletions | math sum))}}\n"
            "| sort-by author -r\n"
            "| sort-by lines -r\n"
            "| first 3"
        ),
        "js_script": (
            'const repos = ["acme/api", "acme/web", "beta/worker"];\n'
            "const lists = await Promise.all(repos.map(repo => tools.github.list_commits({ repo })));\n"
            "const agg = {};\n"
            "for (const c of lists.flat()) {\n"
            "  agg[c.author] ||= { author: c.author, commits: 0, lines: 0 };\n"
            "  agg[c.author].commits += 1;\n"
            "  agg[c.author].lines += c.additions + c.deletions;\n"
            "}\n"
            "return Object.values(agg).sort((a, b) => b.lines - a.lines || a.author.localeCompare(b.author)).slice(0, 3);"
        ),
        "expected": t5_expected,
    },
    {
        "id": "slow_ci_workflows",
        "prompt": (
            'Across all repositories, consider CI runs with status == "success" and branch == "main". '
            "Group by workflow and compute avg_sec (average duration_sec rounded to the nearest integer) "
            "and runs (count of matching runs). Return the top 3 workflows sorted by avg_sec descending "
            "(tie-break by workflow ascending) as [{workflow, avg_sec, runs}]."
        ),
        "direct_calls": [
            {"tool": "ci_list_runs", "args": {"branch": "main", "status": "success"}}
        ],
        "nu_script": (
            'ci list-runs --branch main --status success\n'
            "| group-by workflow\n"
            "| items {|w rows| {workflow: $w, avg_sec: ($rows | get duration_sec | math avg | math round | into int), runs: ($rows | length)}}\n"
            "| sort-by workflow -r\n"
            "| sort-by avg_sec -r\n"
            "| first 3"
        ),
        "js_script": (
            'const runs = await tools.ci.list_runs({ branch: "main", status: "success" });\n'
            "const g = {};\n"
            "for (const r of runs) (g[r.workflow] ||= []).push(r.duration_sec);\n"
            "return Object.entries(g)\n"
            "  .map(([workflow, d]) => ({ workflow, avg_sec: Math.round(d.reduce((a, b) => a + b, 0) / d.length), runs: d.length }))\n"
            "  .sort((a, b) => b.avg_sec - a.avg_sec || a.workflow.localeCompare(b.workflow))\n"
            "  .slice(0, 3);"
        ),
        "expected": t6_expected,
    },
    {
        "id": "stale_security_issues",
        "prompt": (
            'Across all repositories (acme/api, acme/web, beta/worker), find the 5 oldest open GitHub issues '
            '(state == "open") carrying label "security". Return [{repo, number, title, created_at}] '
            "sorted by created_at ascending."
        ),
        "direct_calls": [
            {"tool": "github_list_issues", "args": {"repo": r, "state": "open", "label": "security"}}
            for r in REPO_NAMES
        ],
        "nu_script": (
            'github list-issues --state open --label security\n'
            "| sort-by created_at\n"
            "| first 5\n"
            "| select repo number title created_at"
        ),
        "js_script": (
            'const issues = await tools.github.list_issues({ state: "open", label: "security" });\n'
            "return issues\n"
            "  .sort((a, b) => a.created_at.localeCompare(b.created_at))\n"
            "  .slice(0, 5)\n"
            "  .map(({ repo, number, title, created_at }) => ({ repo, number, title, created_at }));"
        ),
        "expected": t7_expected,
    },
    {
        "id": "team_ops_summary",
        "prompt": (
            "For each engineering team owning services in cloud, compute an ops summary using the services "
            "owned by that team: "
            'open_incidents = count of incidents for the team\'s services with status in ["open", "investigating"]; '
            'urgent_tickets = count of Linear tickets for the team\'s services (matched by cloud service ownership, not ticket.team) '
            'with priority == "urgent" and status in ["open", "in_progress"]; '
            'unhealthy_services = count of the team\'s cloud services with health in ["degraded", "down"]. '
            "Return [{team, open_incidents, urgent_tickets, unhealthy_services}] sorted by open_incidents descending then team ascending."
        ),
        "direct_calls": [
            {"tool": "cloud_list_services", "args": {}},
            {"tool": "incidents_list", "args": {}},
            {"tool": "linear_list_tickets", "args": {"priority": "urgent"}},
        ],
        "nu_script": (
            "let svcs = (cloud list-services)\n"
            'let incs = (incidents list | where status in ["open" "investigating"])\n'
            'let tks = (linear list-tickets --priority urgent | where status in ["open" "in_progress"])\n'
            "$svcs\n"
            "| group-by team\n"
            "| items {|team rows|\n"
            "    let names = ($rows | get name)\n"
            "    {\n"
            "      team: $team,\n"
            "      open_incidents: ($incs | where service in $names | length),\n"
            "      urgent_tickets: ($tks | where service in $names | length),\n"
            '      unhealthy_services: ($rows | where health in ["degraded" "down"] | length)\n'
            "    }\n"
            "  }\n"
            "| sort-by team -r\n"
            "| sort-by open_incidents -r"
        ),
        "js_script": (
            "const [svcs, incs, tks] = await Promise.all([\n"
            "  tools.cloud.list_services({}),\n"
            "  tools.incidents.list({}),\n"
            '  tools.linear.list_tickets({ priority: "urgent" }),\n'
            "]);\n"
            'const openIncs = incs.filter(i => i.status === "open" || i.status === "investigating");\n'
            'const openUrgent = tks.filter(t => t.status === "open" || t.status === "in_progress");\n'
            "const byTeam = {};\n"
            "for (const s of svcs) (byTeam[s.team] ||= []).push(s);\n"
            "return Object.entries(byTeam)\n"
            "  .map(([team, rows]) => {\n"
            "    const names = new Set(rows.map(r => r.name));\n"
            "    return {\n"
            "      team,\n"
            "      open_incidents: openIncs.filter(i => names.has(i.service)).length,\n"
            "      urgent_tickets: openUrgent.filter(t => names.has(t.service)).length,\n"
            '      unhealthy_services: rows.filter(r => r.health === "degraded" || r.health === "down").length,\n'
            "    };\n"
            "  })\n"
            "  .sort((a, b) => b.open_incidents - a.open_incidents || a.team.localeCompare(b.team));"
        ),
        "expected": t8_expected,
    },
]

# ---------------------------------------------------------------------------
# 11. Write outputs
# ---------------------------------------------------------------------------
DATA.mkdir(parents=True, exist_ok=True)
world = {
    "repos": REPOS,
    "teams": TEAMS,
    "users": USERS,
    "services": SERVICES,
    "prs": PRS,
    "issues": ISSUES,
    "commits": COMMITS,
    "releases": RELEASES,
    "code": CODE_HITS,
    "ci_runs": CI_RUNS,
    "incidents": INCIDENTS,
    "tickets": TICKETS,
    "projects": PROJECTS,
    "cycles": CYCLES,
    "deploys": DEPLOYS,
    "alerts": ALERTS,
    "slos": SLOS,
    "clusters": CLUSTERS,
    "runners": RUNNERS,
    "flaky_tests": FLAKY_TESTS,
}

tools_path = DATA / "real_tools.json"
world_path = DATA / "real_world.json"
tasks_path = ROOT / "real_tasks.json"

tools_path.write_text(json.dumps({"tools": TOOLS}, indent=2) + "\n")
world_path.write_text(json.dumps(world, separators=(",", ":")) + "\n")
tasks_path.write_text(json.dumps(TASKS, indent=2) + "\n")

print(
    f"wrote {len(TOOLS)} tools ({tools_path.stat().st_size / 1024:.1f} KB), "
    f"real_world.json ({world_path.stat().st_size / 1024:.1f} KB), "
    f"{len(TASKS)} tasks"
)
print(
    f"counts: prs={len(PRS)}, issues={len(ISSUES)}, commits={len(COMMITS)}, "
    f"ci_runs={len(CI_RUNS)}, incidents={len(INCIDENTS)}, tickets={len(TICKETS)}, "
    f"deploys={len(DEPLOYS)}, services={len(SERVICES)}, users={len(USERS)}"
)
for t in TASKS:
    print(f"  {t['id']}: {json.dumps(t['expected'])}")
