#!/usr/bin/env python3
"""
Independent verifier, scale benchmarker, and security/chaos red-team harness
for nucage's OpenAPI 3.0/3.1 -> Nushell compiler & HTTP executor.
"""

import argparse
import http.server
import json
import os
import socketserver
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BIN = ROOT / "target" / "release" / "nucage"
TOKCOUNT_BIN = Path("/tmp/tokcount/target/release/tokcount")
SECRET_VALUE = "sk_live_nucage_redteam_secret_9876543210"


def count_tokens(text: str) -> int:
    if TOKCOUNT_BIN.exists() and os.access(TOKCOUNT_BIN, os.X_OK):
        p = subprocess.run(
            [str(TOKCOUNT_BIN)],
            input=text.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )
        return int(p.stdout.decode("utf-8").strip())
    return max(1, len(text) // 4)


def build_realistic_spec(num_endpoints: int, base_url: str = "https://api.acme-enterprise.example/v1") -> dict:
    """
    Generate a realistic OpenAPI 3.0 spec with exactly `num_endpoints` operations:
    - $ref across schemas, parameters, requestBodies, responses
    - allOf inheritance
    - nullable oneOf / anyOf
    - nested response objects & array wrappers (data / items)
    - enums, path/query/array-query/header/body params
    - multiple domain tags & mixed GET/POST/PUT/PATCH/DELETE methods
    """
    domains = [
        "users", "orders", "products", "billing", "inventory",
        "analytics", "webhooks", "audit", "deployments", "incidents",
        "tickets", "teams", "projects", "environments", "secrets",
        "metrics", "logs", "alerts", "pipelines", "artifacts",
        "clusters", "nodes", "queues", "topics", "schedules",
    ]

    components = {
        "schemas": {
            "BaseEntity": {
                "type": "object",
                "required": ["id", "created_at"],
                "properties": {
                    "id": {"type": "string", "example": "ent_1001"},
                    "created_at": {"type": "string", "format": "date-time"},
                    "updated_at": {"type": "string", "format": "date-time"},
                },
            },
            "OwnerRef": {
                "type": "object",
                "required": ["owner_id", "team"],
                "properties": {
                    "owner_id": {"type": "string"},
                    "team": {"type": "string"},
                    "email": {"type": "string", "format": "email"},
                },
            },
            "ResourceItem": {
                "allOf": [
                    {"$ref": "#/components/schemas/BaseEntity"},
                    {
                        "type": "object",
                        "required": ["name", "status"],
                        "properties": {
                            "name": {"type": "string"},
                            "status": {
                                "type": "string",
                                "enum": ["active", "paused", "archived", "failed"],
                            },
                            "priority": {
                                "type": "string",
                                "enum": ["low", "medium", "high", "critical"],
                            },
                            "region": {
                                "oneOf": [
                                    {"type": "string"},
                                    {"type": "null"},
                                ]
                            },
                            "owner": {"$ref": "#/components/schemas/OwnerRef"},
                            "score": {"type": "number"},
                            "tags": {"type": "array", "items": {"type": "string"}},
                        },
                    },
                ]
            },
            "ResourceListEnvelope": {
                "type": "object",
                "required": ["data", "total"],
                "properties": {
                    "data": {
                        "type": "array",
                        "items": {"$ref": "#/components/schemas/ResourceItem"},
                    },
                    "total": {"type": "integer"},
                    "next_cursor": {"type": "string"},
                },
            },
            "CreatePayload": {
                "type": "object",
                "required": ["name", "status"],
                "properties": {
                    "name": {"type": "string", "description": "Display name"},
                    "status": {"type": "string", "enum": ["active", "paused"]},
                    "priority": {"type": "string", "enum": ["low", "medium", "high", "critical"]},
                    "region": {"type": "string"},
                },
            },
            "ComplexUpdatePayload": {
                "type": "object",
                "required": ["name"],
                "properties": {
                    "name": {"type": "string"},
                    "status": {"type": "string"},
                    "priority": {"type": "string"},
                    "region": {"type": "string"},
                    "tier": {"type": "string"},
                    "owner_id": {"type": "string"},
                    "budget_usd": {"type": "number"},
                    "labels": {"type": "object"},
                },
            },
        },
        "parameters": {
            "LimitParam": {
                "name": "limit",
                "in": "query",
                "description": "Maximum records to return.",
                "schema": {"type": "integer", "default": 50},
            },
            "StatusFilter": {
                "name": "status",
                "in": "query",
                "description": "Filter by lifecycle status.",
                "schema": {"type": "string", "enum": ["active", "paused", "archived", "failed"]},
            },
            "TagsFilter": {
                "name": "tags",
                "in": "query",
                "explode": True,
                "description": "Filter by one or more tag values.",
                "schema": {"type": "array", "items": {"type": "string"}},
            },
            "TraceHeader": {
                "name": "X-Request-Id",
                "in": "header",
                "description": "Optional correlation identifier.",
                "schema": {"type": "string"},
            },
            "AuthHeader": {
                "name": "Authorization",
                "in": "header",
                "description": "Auth header (must be excluded from LLM tool params).",
                "schema": {"type": "string"},
            },
        },
        "requestBodies": {
            "CreateResourceBody": {
                "required": True,
                "description": "Create resource payload.",
                "content": {
                    "application/json": {
                        "schema": {"$ref": "#/components/schemas/CreatePayload"}
                    }
                },
            }
        },
        "responses": {
            "ItemResponse": {
                "description": "Single resource item.",
                "content": {
                    "application/json": {
                        "schema": {"$ref": "#/components/schemas/ResourceItem"}
                    }
                },
            },
            "ListResponse": {
                "description": "Paginated resource list.",
                "content": {
                    "application/json": {
                        "schema": {"$ref": "#/components/schemas/ResourceListEnvelope"}
                    }
                },
            },
        },
    }

    # Each resource group contributes 5 operations:
    # GET list, POST create, GET detail, PUT update, DELETE remove (40% GET, 60% write)
    # Wait: let's do 60% GET / 40% write (3 GET + 2 write per 5 ops) for realistic read-heavy APIs:
    # 1. GET /{domain}/v{g} (list)
    # 2. POST /{domain}/v{g} (create)
    # 3. GET /{domain}/v{g}/{id} (get)
    # 4. PUT /{domain}/v{g}/{id} (update)
    # 5. GET /{domain}/v{g}/{id}/events (sub-list)
    # plus DELETE on every 2nd group instead of PUT so all 4 methods (GET/POST/PUT/DELETE) appear!
    paths = {}
    op_count = 0
    group_idx = 0

    while op_count < num_endpoints:
        dom = domains[group_idx % len(domains)]
        tier = group_idx // len(domains)
        suffix = "" if tier == 0 else f"-s{tier}"
        tag = dom if tier == 0 else f"{dom}-v{tier + 1}"

        coll_path = f"/{dom}{suffix}"
        item_path = f"/{dom}{suffix}/{{id}}"
        sub_path = f"/{dom}{suffix}/{{id}}/events"

        coll_obj = {
            "parameters": [
                {"$ref": "#/components/parameters/TraceHeader"},
                {"$ref": "#/components/parameters/AuthHeader"},
            ]
        }
        if op_count < num_endpoints:
            coll_obj["get"] = {
                "operationId": f"list_{dom}{suffix.replace('-', '_')}",
                "tags": [tag],
                "summary": f"List {dom}{suffix} resources with filters.",
                "parameters": [
                    {"$ref": "#/components/parameters/LimitParam"},
                    {"$ref": "#/components/parameters/StatusFilter"},
                    {"$ref": "#/components/parameters/TagsFilter"},
                ],
                "responses": {"200": {"$ref": "#/components/responses/ListResponse"}},
            }
            op_count += 1
        if op_count < num_endpoints:
            coll_obj["post"] = {
                "operationId": f"create_{dom}{suffix.replace('-', '_')}",
                "tags": [tag],
                "summary": f"Create a new {dom}{suffix} resource.",
                "requestBody": {"$ref": "#/components/requestBodies/CreateResourceBody"},
                "responses": {"201": {"$ref": "#/components/responses/ItemResponse"}},
            }
            op_count += 1
        paths[coll_path] = coll_obj

        if op_count < num_endpoints:
            item_obj = {
                "parameters": [
                    {
                        "name": "id",
                        "in": "path",
                        "required": True,
                        "description": f"Unique {dom} identifier.",
                        "schema": {"type": "string", "example": f"{dom[:3]}_42"},
                    }
                ],
                "get": {
                    "operationId": f"get_{dom}{suffix.replace('-', '_')}",
                    "tags": [tag],
                    "summary": f"Fetch single {dom}{suffix} by id.",
                    "responses": {"200": {"$ref": "#/components/responses/ItemResponse"}},
                },
            }
            op_count += 1
            if op_count < num_endpoints:
                if group_idx % 2 == 0:
                    item_obj["put"] = {
                        "operationId": f"update_{dom}{suffix.replace('-', '_')}",
                        "tags": [tag],
                        "summary": f"Update {dom}{suffix} configuration.",
                        "requestBody": {
                            "required": True,
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/ComplexUpdatePayload"}
                                }
                            },
                        },
                        "responses": {"200": {"$ref": "#/components/responses/ItemResponse"}},
                    }
                else:
                    item_obj["delete"] = {
                        "operationId": f"delete_{dom}{suffix.replace('-', '_')}",
                        "tags": [tag],
                        "summary": f"Delete {dom}{suffix} by id.",
                        "responses": {"204": {"description": "Deleted"}},
                    }
                op_count += 1
            paths[item_path] = item_obj

        if op_count < num_endpoints:
            paths[sub_path] = {
                "get": {
                    "operationId": f"list_{dom}{suffix.replace('-', '_')}_events",
                    "tags": [tag],
                    "summary": f"List audit events for a {dom}{suffix} item.",
                    "parameters": [
                        {
                            "name": "id",
                            "in": "path",
                            "required": True,
                            "schema": {"type": "string"},
                        },
                        {"$ref": "#/components/parameters/LimitParam"},
                    ],
                    "responses": {
                        "200": {
                            "description": "Event list",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": {"$ref": "#/components/schemas/ResourceItem"},
                                    }
                                }
                            },
                        }
                    },
                }
            }
            op_count += 1

        group_idx += 1

    return {
        "openapi": "3.0.3",
        "info": {
            "title": f"Acme Enterprise API ({num_endpoints} ops)",
            "version": "1.0.0",
        },
        "servers": [{"url": base_url}],
        "paths": paths,
        "components": components,
    }


def build_live_spec(base_url: str) -> dict:
    """OpenAPI 3.0 spec matching our live Python REST test & chaos server."""
    return {
        "openapi": "3.0.3",
        "info": {"title": "Live Test & Chaos API", "version": "1.0.0"},
        "servers": [{"url": base_url}],
        "paths": {
            "/users": {
                "get": {
                    "operationId": "listUsers",
                    "tags": ["users"],
                    "summary": "List all users with optional role and tags filter.",
                    "parameters": [
                        {
                            "name": "role",
                            "in": "query",
                            "schema": {"type": "string", "enum": ["eng", "ops", "pm"]},
                        },
                        {
                            "name": "tags",
                            "in": "query",
                            "explode": True,
                            "schema": {"type": "array", "items": {"type": "string"}},
                        },
                        {
                            "name": "X-Trace-Id",
                            "in": "header",
                            "schema": {"type": "string"},
                        },
                        {
                            "name": "Authorization",
                            "in": "header",
                            "schema": {"type": "string"},
                        },
                    ],
                    "responses": {
                        "200": {
                            "description": "Users array",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": {
                                            "type": "object",
                                            "properties": {
                                                "id": {"type": "string"},
                                                "name": {"type": "string"},
                                                "role": {"type": "string"},
                                                "region": {"type": "string"},
                                            },
                                        },
                                    }
                                }
                            },
                        }
                    },
                },
                "post": {
                    "operationId": "createUser",
                    "tags": ["users"],
                    "summary": "Create a user.",
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "required": ["name", "role"],
                                    "properties": {
                                        "name": {"type": "string"},
                                        "role": {"type": "string"},
                                        "region": {"type": "string"},
                                    },
                                }
                            }
                        },
                    },
                    "responses": {
                        "201": {
                            "description": "Created user",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "id": {"type": "string"},
                                            "name": {"type": "string"},
                                            "role": {"type": "string"},
                                        },
                                    }
                                }
                            },
                        }
                    },
                },
            },
            "/users/{id}/orders": {
                "get": {
                    "operationId": "listUserOrders",
                    "tags": ["orders"],
                    "summary": "List orders for a given user (with simulated latency for par-each testing).",
                    "parameters": [
                        {
                            "name": "id",
                            "in": "path",
                            "required": True,
                            "schema": {"type": "string"},
                        },
                        {
                            "name": "delay_ms",
                            "in": "query",
                            "schema": {"type": "integer"},
                        },
                    ],
                    "responses": {
                        "200": {
                            "description": "User orders",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": {
                                            "type": "object",
                                            "properties": {
                                                "order_id": {"type": "string"},
                                                "user_id": {"type": "string"},
                                                "amount": {"type": "number"},
                                                "status": {"type": "string"},
                                            },
                                        },
                                    }
                                }
                            },
                        }
                    },
                }
            },
            "/items/{id}": {
                "get": {
                    "operationId": "getItem",
                    "tags": ["items"],
                    "summary": "Fetch item and echo raw request path and query.",
                    "parameters": [
                        {
                            "name": "id",
                            "in": "path",
                            "required": True,
                            "schema": {"type": "string"},
                        },
                        {
                            "name": "q",
                            "in": "query",
                            "schema": {"type": "string"},
                        },
                    ],
                    "responses": {
                        "200": {
                            "description": "Echoed item",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "raw_path": {"type": "string"},
                                            "query": {"type": "string"},
                                        },
                                    }
                                }
                            },
                        }
                    },
                },
                "put": {
                    "operationId": "updateItem",
                    "tags": ["items"],
                    "summary": "Update item.",
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}
                    ],
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "properties": {
                                        "title": {"type": "string"},
                                        "count": {"type": "integer"},
                                    },
                                }
                            }
                        },
                    },
                    "responses": {"200": {"description": "Updated"}},
                },
                "patch": {
                    "operationId": "patchItem",
                    "tags": ["items"],
                    "summary": "Patch item.",
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}
                    ],
                    "responses": {"200": {"description": "Patched"}},
                },
                "delete": {
                    "operationId": "deleteItem",
                    "tags": ["items"],
                    "summary": "Delete item.",
                    "parameters": [
                        {"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}
                    ],
                    "responses": {"204": {"description": "Deleted"}},
                },
            },
            "/echo-auth": {
                "get": {
                    "operationId": "echoAuth",
                    "tags": ["security"],
                    "summary": "Returns whether Authorization header matched expected secret.",
                    "responses": {"200": {"description": "Auth check"}},
                }
            },
            "/chaos/echo-401": {
                "get": {
                    "operationId": "chaosEcho401",
                    "tags": ["chaos"],
                    "summary": "Returns 401 echoing Authorization header.",
                    "responses": {"200": {"description": "Never"}},
                }
            },
            "/chaos/echo-500": {
                "get": {
                    "operationId": "chaosEcho500",
                    "tags": ["chaos"],
                    "summary": "Returns 500 echoing Authorization header.",
                    "responses": {"200": {"description": "Never"}},
                }
            },
            "/chaos/redirect-imds": {
                "get": {
                    "operationId": "chaosRedirectImds",
                    "tags": ["chaos"],
                    "summary": "302 redirects to AWS IMDS 169.254.169.254.",
                    "responses": {"200": {"description": "Redirect"}},
                }
            },
            "/chaos/20mb": {
                "get": {
                    "operationId": "chaos20mb",
                    "tags": ["chaos"],
                    "summary": "Returns 20 MB response with Content-Length.",
                    "responses": {"200": {"description": "Huge"}},
                }
            },
            "/chaos/20mb-chunked": {
                "get": {
                    "operationId": "chaos20mbChunked",
                    "tags": ["chaos"],
                    "summary": "Streams 20 MB response without Content-Length.",
                    "responses": {"200": {"description": "Huge chunked"}},
                }
            },
            "/chaos/hang": {
                "get": {
                    "operationId": "chaosHang",
                    "tags": ["chaos"],
                    "summary": "Hangs for 5 seconds.",
                    "responses": {"200": {"description": "Slow"}},
                }
            },
            "/stream/1mb": {
                "get": {
                    "operationId": "stream1mb",
                    "tags": ["streaming"],
                    "summary": "Returns a ~1 MB JSON array of telemetry records.",
                    "responses": {
                        "200": {
                            "description": "1 MB records",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": {
                                            "type": "object",
                                            "properties": {
                                                "id": {"type": "integer"},
                                                "region": {"type": "string"},
                                                "priority": {"type": "string"},
                                                "active": {"type": "boolean"},
                                                "score": {"type": "integer"},
                                                "payload": {"type": "string"},
                                            },
                                        },
                                    }
                                }
                            },
                        }
                    },
                }
            },
            "/stream/5mb": {
                "get": {
                    "operationId": "stream5mb",
                    "tags": ["streaming"],
                    "summary": "Returns a ~5 MB JSON array of telemetry records.",
                    "responses": {
                        "200": {
                            "description": "5 MB records",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "array",
                                        "items": {
                                            "type": "object",
                                            "properties": {
                                                "id": {"type": "integer"},
                                                "region": {"type": "string"},
                                                "priority": {"type": "string"},
                                                "active": {"type": "boolean"},
                                                "score": {"type": "integer"},
                                                "payload": {"type": "string"},
                                            },
                                        },
                                    }
                                }
                            },
                        }
                    },
                }
            },
        },
    }


def build_circular_and_deep_ref_spec(base_url: str) -> dict:
    """Spec containing circular A -> B -> A $ref and a 25-level deep $ref chain."""
    schemas = {
        "NodeA": {
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "b": {"$ref": "#/components/schemas/NodeB"},
            },
        },
        "NodeB": {
            "type": "object",
            "properties": {
                "label": {"type": "string"},
                "a": {"$ref": "#/components/schemas/NodeA"},
            },
        },
        "DirectCycle": {"$ref": "#/components/schemas/DirectCycleB"},
        "DirectCycleB": {"$ref": "#/components/schemas/DirectCycle"},
    }
    for i in range(25):
        schemas[f"Deep{i}"] = {"$ref": f"#/components/schemas/Deep{i + 1}"}
    schemas["Deep25"] = {
        "type": "object",
        "properties": {"leaf": {"type": "string"}},
    }

    return {
        "openapi": "3.0.3",
        "info": {"title": "Circular & Deep Ref Chaos API", "version": "1.0.0"},
        "servers": [{"url": base_url}],
        "paths": {
            "/users": {
                "get": {
                    "operationId": "getCyclic",
                    "summary": "Tests circular and deeply nested $refs.",
                    "parameters": [
                        {
                            "name": "deep",
                            "in": "query",
                            "schema": {"$ref": "#/components/schemas/Deep0"},
                        },
                        {
                            "name": "cyc",
                            "in": "query",
                            "schema": {"$ref": "#/components/schemas/DirectCycle"},
                        },
                    ],
                    "responses": {
                        "200": {
                            "description": "Cyclic response",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "allOf": [
                                            {"$ref": "#/components/schemas/NodeA"},
                                            {"$ref": "#/components/schemas/Deep0"},
                                        ]
                                    }
                                }
                            },
                        }
                    },
                }
            }
        },
        "components": {"schemas": schemas},
    }


def make_stream_dataset(target_bytes: int):
    """Build deterministic ~target_bytes JSON array and exact ground-truth answer."""
    regions = ["us-east", "us-west", "eu-central", "ap-south"]
    priorities = ["low", "medium", "high", "critical"]
    # Each row ~240 bytes
    rows = []
    approx = 2
    idx = 0
    pad = "x" * 120
    while approx < target_bytes:
        row = {
            "id": idx,
            "region": regions[idx % 4],
            "priority": priorities[idx % 4],
            "active": (idx % 3 == 0),
            "score": (idx * 7) % 1000,
            "payload": f"rec-{idx:06d}-{pad}",
        }
        rows.append(row)
        approx += 215
        idx += 1
    raw = json.dumps(rows, separators=(",", ":")).encode("utf-8")
    expected = [
        {"id": r["id"], "region": r["region"], "score": r["score"]}
        for r in rows
        if r["priority"] == "critical" and r["active"] is True
    ][:5]
    return raw, expected


class LiveApiState:
    def __init__(self):
        self.stream_1mb_bytes, self.stream_1mb_expected = make_stream_dataset(1_050_000)
        self.stream_5mb_bytes, self.stream_5mb_expected = make_stream_dataset(5_100_000)
        self.users = [
            {"id": f"u{i}", "name": f"User {i}", "role": ["eng", "ops", "pm"][i % 3], "region": ["us", "eu"][i % 2]}
            for i in range(1, 9)
        ]
        self.orders_by_user = {
            f"u{i}": [
                {"order_id": f"ord-{i}-1", "user_id": f"u{i}", "amount": i * 100, "status": "paid"},
                {"order_id": f"ord-{i}-2", "user_id": f"u{i}", "amount": i * 25, "status": "pending"},
            ]
            for i in range(1, 9)
        }
        self.received_paths = []
        self.received_auth_headers = []
        self.live_spec_bytes = b"{}"
        self.lock = threading.Lock()


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def start_live_server(state: LiveApiState):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            return  # quiet

        def _send_json(self, code: int, obj):
            body = json.dumps(obj, separators=(",", ":")).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_raw(self, code: int, body: bytes, content_type="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            raw_path = self.path
            parsed = urllib.parse.urlsplit(raw_path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            auth = self.headers.get("Authorization")

            with state.lock:
                state.received_paths.append(raw_path)
                if auth:
                    state.received_auth_headers.append(auth)

            if path == "/openapi.json":
                self._send_raw(200, state.live_spec_bytes)
                return

            if path == "/openapi-redirect-imds.json":
                self.send_response(302)
                self.send_header("Location", "http://169.254.169.254/latest/meta-data/")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            if path == "/users":
                out = list(state.users)
                if "role" in qs:
                    out = [u for u in out if u["role"] == qs["role"][0]]
                if "tags" in qs:
                    out = [dict(u, matched_tags=qs["tags"]) for u in out]
                trace = self.headers.get("X-Trace-Id")
                if trace:
                    out = [dict(u, trace_id=trace) for u in out]
                self._send_json(200, out)
                return

            if path.startswith("/users/") and path.endswith("/orders"):
                uid = path.split("/")[2]
                delay_ms = int(qs.get("delay_ms", ["0"])[0])
                if delay_ms > 0:
                    time.sleep(delay_ms / 1000.0)
                self._send_json(200, state.orders_by_user.get(uid, []))
                return

            if path.startswith("/items/") or path == "/admin" or path == "/items" or path == "/":
                self._send_json(
                    200,
                    {
                        "raw_path": raw_path,
                        "path": path,
                        "query": parsed.query,
                        "qs": qs,
                    },
                )
                return

            if path == "/echo-auth":
                self._send_json(
                    200,
                    {
                        "has_auth": auth is not None,
                        "matched_secret": auth == f"Bearer {SECRET_VALUE}",
                        "auth_len": len(auth) if auth else 0,
                    },
                )
                return

            if path == "/chaos/echo-401":
                err_body = f"Unauthorized: invalid token `{auth or 'none'}` for secret `{SECRET_VALUE}`".encode("utf-8")
                self._send_raw(401, err_body, "text/plain")
                return

            if path == "/chaos/echo-500":
                err_body = f"Internal Server Error while validating header {auth or 'none'}".encode("utf-8")
                self._send_raw(500, err_body, "text/plain")
                return

            if path == "/chaos/redirect-imds":
                self.send_response(302)
                self.send_header("Location", "http://169.254.169.254/latest/meta-data/")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            if path == "/chaos/20mb":
                total = 20 * 1024 * 1024
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(total))
                self.end_headers()
                chunk = b"a" * (64 * 1024)
                sent = 0
                try:
                    while sent < total:
                        n = min(len(chunk), total - sent)
                        self.wfile.write(chunk[:n])
                        sent += n
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return

            if path == "/chaos/20mb-chunked":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                chunk = b"b" * (64 * 1024)
                hdr = f"{len(chunk):x}\r\n".encode("ascii")
                try:
                    for _ in range(320):  # 20 MiB
                        self.wfile.write(hdr)
                        self.wfile.write(chunk)
                        self.wfile.write(b"\r\n")
                        self.wfile.flush()
                    self.wfile.write(b"0\r\n\r\n")
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return

            if path == "/chaos/hang":
                time.sleep(5.0)
                try:
                    self._send_json(200, {"status": "too_late"})
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return

            if path == "/stream/1mb":
                self._send_raw(200, state.stream_1mb_bytes)
                return

            if path == "/stream/5mb":
                self._send_raw(200, state.stream_5mb_bytes)
                return

            self._send_json(404, {"error": "not_found", "raw_path": raw_path})

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            body = json.loads(raw.decode("utf-8"))
            self._send_json(201, {"id": "u-new", "created": body})

        def do_PUT(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            body = json.loads(raw.decode("utf-8"))
            self._send_json(200, {"updated_path": self.path, "body": body})

        def do_PATCH(self):
            self._send_json(200, {"patched_path": self.path})

        def do_DELETE(self):
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, port


def run_nucage(bin_path: Path, args: list[str], env_extra=None, timeout=30):
    env = os.environ.copy()
    env.pop("NUCAGE_ALLOW_PRIVATE_NET", None)
    env.pop("NUCAGE_UPSTREAM_TIMEOUT_SECS", None)
    env.pop("NUCAGE_TEST_SECRET", None)
    if env_extra:
        env.update(env_extra)
    t0 = time.perf_counter()
    p = subprocess.run(
        [str(bin_path)] + args,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        timeout=timeout,
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return p.returncode, p.stdout.decode("utf-8", errors="replace"), p.stderr.decode("utf-8", errors="replace"), elapsed_ms


class McpClient:
    def __init__(self, bin_path: Path, args: list[str], env_extra=None):
        env = os.environ.copy()
        env.pop("NUCAGE_ALLOW_PRIVATE_NET", None)
        if env_extra:
            env.update(env_extra)
        self.proc = subprocess.Popen(
            [str(bin_path)] + args,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            text=True,
            bufsize=1,
        )
        self._req_id = 0

    def send_raw(self, payload: dict):
        self.proc.stdin.write(json.dumps(payload) + "\n")
        self.proc.stdin.flush()

    def request(self, method: str, params=None) -> dict:
        self._req_id += 1
        req_id = self._req_id
        msg = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            msg["params"] = params
        self.send_raw(msg)
        while True:
            line = self.proc.stdout.readline()
            if not line:
                err = self.proc.stderr.read()
                raise RuntimeError(f"MCP server closed prematurely during `{method}`: {err}")
            line = line.strip()
            if not line:
                continue
            resp = json.loads(line)
            if resp.get("id") == req_id:
                return resp

    def initialize(self):
        resp = self.request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "openapi-bench", "version": "1.0"},
            },
        )
        assert "result" in resp, f"initialize failed: {resp}"
        self.send_raw({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return resp

    def close(self):
        try:
            if self.proc.stdin:
                self.proc.stdin.close()
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()
            self.proc.wait(timeout=5)


def measure_mcp_turn0(bin_path: Path, spec_path: Path, mode: str, allow_writes=True):
    args = ["mcp", "--mode", mode, "--openapi", f"acme={spec_path}"]
    if allow_writes:
        args.append("--allow-writes")
    client = McpClient(bin_path, args)
    try:
        client.initialize()
        resp = client.request("tools/list")
        assert "result" in resp, f"tools/list failed: {resp}"
        tools = resp["result"]["tools"]
        tools_json = json.dumps(tools, separators=(",", ":"))
        return {
            "tool_count": len(tools),
            "bytes": len(tools_json.encode("utf-8")),
            "tokens": count_tokens(tools_json),
            "tools": tools,
        }
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", type=Path, default=DEFAULT_BIN)
    parser.add_argument("--iters", type=int, default=5)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()

    bin_path = args.bin.resolve()
    assert bin_path.exists(), f"binary not found: {bin_path}"

    results = {
        "scale_compile": {},
        "turn0_tokens": {},
        "streaming": {},
        "par_each": {},
        "checks": [],
        "failures": [],
    }

    def record(name: str, passed: bool, detail: str):
        results["checks"].append({"name": name, "passed": passed, "detail": detail})
        status = "PASS" if passed else "FAIL"
        print(f"  [{status}] {name}: {detail}")
        if not passed:
            results["failures"].append({"name": name, "detail": detail})

    state = LiveApiState()
    server, port = start_live_server(state)
    base_url = f"http://127.0.0.1:{port}"
    live_spec = build_live_spec(base_url)
    state.live_spec_bytes = json.dumps(live_spec).encode("utf-8")

    try:
        with tempfile.TemporaryDirectory(prefix="nucage-openapi-bench-") as tmp:
            tmp_dir = Path(tmp)

            # Write generated specs
            spec100 = build_realistic_spec(100)
            spec500 = build_realistic_spec(500)
            p_100_json = tmp_dir / "enterprise100.json"
            p_100_yaml = tmp_dir / "enterprise100.yaml"
            p_500_json = tmp_dir / "enterprise500.json"
            p_500_yaml = tmp_dir / "enterprise500.yaml"
            p_live_json = tmp_dir / "live.json"
            p_live_yaml = tmp_dir / "live.yaml"
            p_circ_json = tmp_dir / "circular.json"

            p_100_json.write_text(json.dumps(spec100, indent=2))
            p_100_yaml.write_text(yaml.safe_dump(spec100, sort_keys=False))
            p_500_json.write_text(json.dumps(spec500, indent=2))
            p_500_yaml.write_text(yaml.safe_dump(spec500, sort_keys=False))
            p_live_json.write_text(json.dumps(live_spec, indent=2))
            p_live_yaml.write_text(yaml.safe_dump(live_spec, sort_keys=False))
            p_circ_json.write_text(json.dumps(build_circular_and_deep_ref_spec(base_url), indent=2))

            print("=== 1. Scale Compile + Startup Benchmarks (100 & 500 endpoints, JSON & YAML) ===")
            for label, spec_file, expected_total in [
                ("100_json", p_100_json, 100),
                ("100_yaml", p_100_yaml, 100),
                ("500_json", p_500_json, 500),
                ("500_yaml", p_500_yaml, 500),
            ]:
                tools_times = []
                exec_times = []
                listed_total = None
                for i in range(args.iters):
                    rc, out, err, ms = run_nucage(
                        bin_path, ["tools", "--openapi", f"ent={spec_file}", "--allow-writes"]
                    )
                    assert rc == 0, f"tools failed for {label}: {err}"
                    if listed_total is None:
                        parsed = json.loads(out)
                        listed_total = parsed.get("total_matches")
                    tools_times.append(ms)

                for i in range(max(3, args.iters - 2)):
                    rc, out, err, ms = run_nucage(
                        bin_path, ["exec", "--openapi", f"ent={spec_file}", "--allow-writes", "--script", "1 + 1"]
                    )
                    assert rc == 0 and out.strip() == "2", f"exec startup failed for {label}: rc={rc} out={out} err={err}"
                    exec_times.append(ms)

                results["scale_compile"][label] = {
                    "spec_bytes": spec_file.stat().st_size,
                    "compiled_tools": listed_total,
                    "tools_startup_p50_ms": round(statistics.median(tools_times), 2),
                    "tools_startup_min_ms": round(min(tools_times), 2),
                    "exec_startup_p50_ms": round(statistics.median(exec_times), 2),
                    "exec_startup_min_ms": round(min(exec_times), 2),
                }
                record(
                    f"scale_compile_{label}",
                    listed_total == expected_total,
                    f"size={spec_file.stat().st_size:,}B, tools={listed_total}/{expected_total}, "
                    f"tools_p50={statistics.median(tools_times):.1f}ms, exec_p50={statistics.median(exec_times):.1f}ms",
                )

            print("\n=== 2. Turn-0 Schema Token Reduction (Direct vs nucage mcp --mode nu) ===")
            for label, spec_file, expected_n in [
                ("100_endpoints", p_100_json, 100),
                ("500_endpoints", p_500_json, 500),
            ]:
                direct = measure_mcp_turn0(bin_path, spec_file, "direct", allow_writes=True)
                nu = measure_mcp_turn0(bin_path, spec_file, "nu", allow_writes=True)
                reduction_pct = (1.0 - (nu["tokens"] / direct["tokens"])) * 100.0
                byte_reduction_pct = (1.0 - (nu["bytes"] / direct["bytes"])) * 100.0
                results["turn0_tokens"][label] = {
                    "direct_tools": direct["tool_count"],
                    "direct_bytes": direct["bytes"],
                    "direct_tokens": direct["tokens"],
                    "nu_tools": nu["tool_count"],
                    "nu_bytes": nu["bytes"],
                    "nu_tokens": nu["tokens"],
                    "token_reduction_pct": round(reduction_pct, 2),
                    "byte_reduction_pct": round(byte_reduction_pct, 2),
                }
                nu_names = [t["name"] for t in nu["tools"]]
                ok = (
                    direct["tool_count"] == expected_n
                    and nu["tool_count"] == 2
                    and set(nu_names) == {"search_tools", "execute_nu"}
                    and reduction_pct > 90.0
                )
                record(
                    f"turn0_tokens_{label}",
                    ok,
                    f"direct={direct['tokens']:,} tok ({direct['bytes']:,}B, {direct['tool_count']} tools) -> "
                    f"nu={nu['tokens']:,} tok ({nu['bytes']:,}B, 2 tools) = -{reduction_pct:.2f}% tokens",
                )

            print("\n=== 3. Live REST API CLI, par-each Joins, 1 MB & 5 MB Streaming, MCP E2E ===")
            allow_priv = {"NUCAGE_ALLOW_PRIVATE_NET": "1"}

            # 3a. tools --openapi JSON, YAML, name=spec
            rc_j, out_j, err_j, _ = run_nucage(bin_path, ["tools", "--openapi", str(p_live_json)], allow_priv)
            rc_y, out_y, err_y, _ = run_nucage(bin_path, ["tools", "--openapi", str(p_live_yaml)], allow_priv)
            rc_n, out_n, err_n, _ = run_nucage(bin_path, ["tools", "--openapi", f"acme={p_live_yaml}"], allow_priv)
            pj, py, pn = json.loads(out_j), json.loads(out_y), json.loads(out_n)
            cmds_j = pj["matches"]
            cmds_y = py["matches"]
            cmds_n = pn["matches"]
            record(
                "tools_json_yaml_and_name_prefix",
                rc_j == 0
                and rc_y == 0
                and rc_n == 0
                and pj["total_matches"] == py["total_matches"] == pn["total_matches"]
                and cmds_j == cmds_y
                and all(c.startswith("acme ") for c in cmds_n),
                f"json==yaml ({pj['total_matches']} GET tools), name=spec prefix ok (`{cmds_n[0].split(' - ')[0]}`)",
            )

            # Check Returns: auto-extraction & Auth header exclusion
            rc_u, out_u, _, _ = run_nucage(bin_path, ["tools", "list-users", "--openapi", f"acme={p_live_json}"], allow_priv)
            pu = json.loads(out_u)
            list_users_line = next((line for line in pu["matches"] if line.startswith("acme list-users")), None)
            has_returns = list_users_line is not None and "Returns:" in list_users_line
            no_auth_flag = list_users_line is not None and "--authorization" not in list_users_line.lower()
            record(
                "returns_extraction_and_auth_header_excluded",
                has_returns and no_auth_flag,
                f"line=`{list_users_line}`",
            )

            # 3b. Mixed --upstreams (stdio MCP + OpenAPI) cross-upstream pipeline!
            mixed_cfg = {
                "servers": {
                    "gh": {
                        "type": "stdio",
                        "command": [str(bin_path), "mcp", "--mode", "direct", "--suite", "default"],
                    },
                    "live": {
                        "type": "openapi",
                        "spec": str(p_live_json),
                        "allow_private_net": True,
                    },
                }
            }
            p_mixed = tmp_dir / "mixed_upstreams.json"
            p_mixed.write_text(json.dumps(mixed_cfg, indent=2))
            rc, out, err, ms = run_nucage(
                bin_path,
                [
                    "exec",
                    "--upstreams",
                    str(p_mixed),
                    "--script",
                    "{ stdio_users: (gh list-users | length), rest_users: (live list-users | length) }",
                ],
            )
            mixed_ok = rc == 0 and json.loads(out) == {"stdio_users": 10, "rest_users": 8}
            record("mixed_upstreams_stdio_plus_openapi", mixed_ok, f"out={out.strip()} ({ms:.1f}ms) err={err.strip()[-200:]}")

            # 3c. Path params, query params (scalar + array), header param, percent-encoding
            rc, out, err, _ = run_nucage(
                bin_path,
                [
                    "exec",
                    "--openapi",
                    f"acme={p_live_json}",
                    "--script",
                    'acme list-users --role "eng" --tags ["alpha" "beta"] --x-trace-id "tr-99" | select id role matched_tags trace_id',
                ],
                allow_priv,
            )
            eng_users = json.loads(out) if rc == 0 else []
            qp_ok = (
                rc == 0
                and len(eng_users) == 2
                and all(u["role"] == "eng" and u["matched_tags"] == ["alpha", "beta"] and u["trace_id"] == "tr-99" for u in eng_users)
            )
            record("exec_query_array_and_header_params", qp_ok, f"matched={len(eng_users)} rows={eng_users}")

            rc, out, err, _ = run_nucage(
                bin_path,
                [
                    "exec",
                    "--openapi",
                    f"acme={p_live_json}",
                    "--script",
                    'acme get-item --id "hello world/a?b=1#c" --q "x&y=2"',
                ],
                allow_priv,
            )
            enc_res = json.loads(out) if rc == 0 else {}
            enc_ok = (
                rc == 0
                and enc_res.get("path") == "/items/hello%20world%2Fa%3Fb%3D1%23c"
                and enc_res.get("qs", {}).get("q") == ["x&y=2"]
            )
            record("exec_path_and_query_percent_encoding", enc_ok, f"server_saw={enc_res}")

            # 3d. Write operations with flat body flags AND --body
            rc1, out1, err1, _ = run_nucage(
                bin_path,
                [
                    "exec",
                    "--openapi",
                    f"acme={p_live_json}",
                    "--allow-writes",
                    "--script",
                    'acme create-user --name "Alice" --role "eng" --region "us"',
                ],
                allow_priv,
            )
            rc2, out2, err2, _ = run_nucage(
                bin_path,
                [
                    "exec",
                    "--openapi",
                    f"acme={p_live_json}",
                    "--allow-writes",
                    "--script",
                    'acme create-user --body {name: "Bob", role: "ops", nested: {k: 42}}',
                ],
                allow_priv,
            )
            flat_ok = rc1 == 0 and json.loads(out1) == {"id": "u-new", "created": {"name": "Alice", "role": "eng", "region": "us"}}
            body_ok = rc2 == 0 and json.loads(out2) == {"id": "u-new", "created": {"name": "Bob", "role": "ops", "nested": {"k": 42}}}
            record("exec_write_flat_flags_and_body_flag", flat_ok and body_ok, f"flat={out1.strip()} body={out2.strip()}")

            # 3e. Parallel par-each REST joins (8 users x 50ms simulated delay -> serial >=400ms, parallel <<250ms)
            par_script = (
                "acme list-users | par-each {|u| "
                "let ords = (acme list-user-orders --id $u.id --delay-ms 50); "
                "{ id: $u.id, name: $u.name, total_amount: ($ords | get amount | math sum), order_count: ($ords | length) } "
                "} | sort-by id"
            )
            rc, out, err, par_ms = run_nucage(
                bin_path,
                ["exec", "--openapi", f"acme={p_live_json}", "--script", par_script],
                allow_priv,
            )
            expected_join = [
                {"id": f"u{i}", "name": f"User {i}", "total_amount": i * 125, "order_count": 2}
                for i in range(1, 9)
            ]
            got_join = json.loads(out) if rc == 0 else None
            par_ok = rc == 0 and got_join == expected_join and par_ms < 300.0
            results["par_each"] = {
                "users": 8,
                "per_call_delay_ms": 50,
                "serial_floor_ms": 400,
                "actual_wall_ms": round(par_ms, 2),
                "exact_match": got_join == expected_join,
            }
            record(
                "parallel_par_each_rest_join",
                par_ok,
                f"8x50ms calls joined in {par_ms:.1f}ms (serial floor 400ms), exact_match={got_join == expected_join}",
            )

            # 3f. 1 MB and 5 MB REST JSON streaming
            for label, cmd, payload_len, expected in [
                ("1mb", "acme stream1mb", len(state.stream_1mb_bytes), state.stream_1mb_expected),
                ("5mb", "acme stream5mb", len(state.stream_5mb_bytes), state.stream_5mb_expected),
            ]:
                script = f'{cmd} | where priority == "critical" and active == true | first 5 | select id region score'
                times = []
                got = None
                for _ in range(3):
                    rc, out, err, ms = run_nucage(
                        bin_path, ["exec", "--openapi", f"acme={p_live_json}", "--script", script], allow_priv
                    )
                    assert rc == 0, f"streaming {label} failed: {err}"
                    got = json.loads(out)
                    times.append(ms)
                results["streaming"][label] = {
                    "payload_bytes": payload_len,
                    "p50_ms": round(statistics.median(times), 2),
                    "min_ms": round(min(times), 2),
                    "exact_match": got == expected,
                }
                record(
                    f"rest_json_streaming_{label}",
                    got == expected,
                    f"payload={payload_len:,}B, p50={statistics.median(times):.1f}ms (min {min(times):.1f}ms), exact_match={got == expected}",
                )

            # 3g. MCP --mode nu --openapi end-to-end JSON-RPC (initialize, tools/list, search_tools, execute_nu)
            mcp = McpClient(bin_path, ["mcp", "--mode", "nu", "--openapi", f"acme={p_live_json}"], allow_priv)
            try:
                init_resp = mcp.initialize()
                tl_resp = mcp.request("tools/list")
                tl_names = [t["name"] for t in tl_resp["result"]["tools"]]
                st_resp = mcp.request(
                    "tools/call",
                    {"name": "search_tools", "arguments": {"query": "orders", "detail": True}},
                )
                st_payload = json.loads(st_resp["result"]["content"][0]["text"])
                en_resp = mcp.request(
                    "tools/call",
                    {
                        "name": "execute_nu",
                        "arguments": {
                            "code": 'acme list-users --role "eng" | par-each {|u| {id: $u.id, sum: (acme list-user-orders --id $u.id | get amount | math sum)}} | sort-by id'
                        },
                    },
                )
                en_payload = json.loads(en_resp["result"]["content"][0]["text"])
                # Users u3 (role=eng, 3*125=375) and u6 (role=eng, 6*125=750)
                expected_mcp_exec = [{"id": "u3", "sum": 375}, {"id": "u6", "sum": 750}]
                st_matches = st_payload.get("matches", [])
                has_orders_match = any(
                    (m.get("command") == "acme list-user-orders" if isinstance(m, dict) else "acme list-user-orders" in str(m))
                    for m in st_matches
                )
                mcp_ok = (
                    set(tl_names) == {"search_tools", "execute_nu"}
                    and has_orders_match
                    and en_payload == expected_mcp_exec
                )
                record(
                    "mcp_mode_nu_e2e_jsonrpc",
                    mcp_ok,
                    f"tools={tl_names}, search_matches={len(st_payload.get('matches', []))}, execute_nu={en_payload}",
                )
            finally:
                mcp.close()

            print("\n=== 4. Security & Chaos Red-Team ===")

            # 4a. read_only: true default vs --allow-writes vs read_only: false vs allow_methods + include_tags/paths
            direct_ro = McpClient(bin_path, ["mcp", "--mode", "direct", "--openapi", f"acme={p_live_json}"], allow_priv)
            try:
                direct_ro.initialize()
                ro_ops = {t["name"] for t in direct_ro.request("tools/list")["result"]["tools"]}
            finally:
                direct_ro.close()

            direct_rw = McpClient(bin_path, ["mcp", "--mode", "direct", "--openapi", f"acme={p_live_json}", "--allow-writes"], allow_priv)
            try:
                direct_rw.initialize()
                rw_ops = {t["name"] for t in direct_rw.request("tools/list")["result"]["tools"]}
            finally:
                direct_rw.close()

            write_ops = {"acme_create_user", "acme_update_item", "acme_patch_item", "acme_delete_item"}
            ro_default_ok = write_ops.isdisjoint(ro_ops) and write_ops.issubset(rw_ops)
            record(
                "security_read_only_default_vs_allow_writes",
                ro_default_ok,
                f"read_only={len(ro_ops)} tools (0 writes), --allow-writes={len(rw_ops)} tools (all 4 writes present)",
            )

            # read_only: false and allow_methods: ["GET", "POST"] + include_tags + include_paths
            cfg_methods = {
                "servers": {
                    "rw": {"type": "openapi", "spec": str(p_live_json), "read_only": False, "allow_private_net": True},
                    "gp": {"type": "openapi", "spec": str(p_live_json), "allow_methods": ["GET", "POST"], "allow_private_net": True},
                    "flt": {
                        "type": "openapi",
                        "spec": str(p_live_json),
                        "read_only": False,
                        "include_tags": ["items"],
                        "include_paths": ["/items/*"],
                        "allow_private_net": True,
                    },
                }
            }
            p_cfg_m = tmp_dir / "methods.json"
            p_cfg_m.write_text(json.dumps(cfg_methods))
            rc_m, out_m, err_m, _ = run_nucage(bin_path, ["tools", "--upstreams", str(p_cfg_m)])
            # Search each server explicitly to get all its commands
            rc_m1, out_m1, _, _ = run_nucage(bin_path, ["tools", "rw", "--upstreams", str(p_cfg_m)])
            rc_m2, out_m2, _, _ = run_nucage(bin_path, ["tools", "gp", "--upstreams", str(p_cfg_m)])
            rc_m3, out_m3, _, _ = run_nucage(bin_path, ["tools", "flt", "--upstreams", str(p_cfg_m)])
            # Use mcp --mode direct to enumerate every registered tool deterministically
            direct_m = McpClient(bin_path, ["mcp", "--mode", "direct", "--upstreams", str(p_cfg_m)])
            try:
                direct_m.initialize()
                all_m_tools = {t["name"] for t in direct_m.request("tools/list")["result"]["tools"]}
            finally:
                direct_m.close()

            rw_has_writes = {"rw_create_user", "rw_update_item", "rw_patch_item", "rw_delete_item"}.issubset(all_m_tools)
            gp_only_get_post = (
                "gp_create_user" in all_m_tools
                and "gp_list_users" in all_m_tools
                and "gp_update_item" not in all_m_tools
                and "gp_delete_item" not in all_m_tools
                and "gp_patch_item" not in all_m_tools
            )
            flt_tools = {t for t in all_m_tools if t.startswith("flt_")}
            flt_ok = flt_tools == {"flt_get_item", "flt_update_item", "flt_patch_item", "flt_delete_item"}
            record(
                "security_config_read_only_allow_methods_and_filters",
                rw_has_writes and gp_only_get_post and flt_ok,
                f"read_only=false ok={rw_has_writes}, allow_methods=[GET,POST] ok={gp_only_get_post}, include_tags+paths={sorted(flt_tools)}",
            )

            # 4b. Secret isolation & redaction
            secret_cfg = {
                "servers": {
                    "sec": {
                        "type": "openapi",
                        "spec": str(p_live_json),
                        "allow_private_net": True,
                        "headers": {
                            "Authorization": "Bearer ${NUCAGE_TEST_SECRET}",
                        },
                    }
                }
            }
            p_sec = tmp_dir / "secret.json"
            p_sec.write_text(json.dumps(secret_cfg))
            sec_env = {"NUCAGE_TEST_SECRET": SECRET_VALUE}

            # Real header reaches server
            rc_auth, out_auth, err_auth, _ = run_nucage(
                bin_path, ["exec", "--upstreams", str(p_sec), "--script", "sec echo-auth"], sec_env
            )
            auth_json = json.loads(out_auth) if rc_auth == 0 else {}
            # Not in $env inside sandbox
            rc_env, out_env, err_env, _ = run_nucage(
                bin_path, ["exec", "--upstreams", str(p_sec), "--script", "$env | to json"], sec_env
            )
            env_clean = SECRET_VALUE not in out_env and "NUCAGE_TEST_SECRET" not in out_env
            # Not in tools output
            rc_tl, out_tl, err_tl, _ = run_nucage(
                bin_path, ["tools", "--upstreams", str(p_sec)], sec_env
            )
            tools_clean = SECRET_VALUE not in out_tl and SECRET_VALUE not in err_tl
            # Redacted in 401 and 500 error responses
            rc_401, out_401, err_401, _ = run_nucage(
                bin_path, ["exec", "--upstreams", str(p_sec), "--script", "sec chaos-echo401"], sec_env
            )
            rc_500, out_500, err_500, _ = run_nucage(
                bin_path, ["exec", "--upstreams", str(p_sec), "--script", "sec chaos-echo500"], sec_env
            )
            combo_401 = out_401 + err_401
            combo_500 = out_500 + err_500
            redacted_401 = "[REDACTED]" in combo_401 and SECRET_VALUE not in combo_401
            redacted_500 = "[REDACTED]" in combo_500 and SECRET_VALUE not in combo_500

            record(
                "security_secret_isolation_and_redaction",
                auth_json.get("matched_secret") is True and env_clean and tools_clean and redacted_401 and redacted_500,
                f"server_received_real_secret={auth_json.get('matched_secret')}, env_clean={env_clean}, "
                f"tools_clean={tools_clean}, 401_redacted={redacted_401}, 500_redacted={redacted_500}",
            )

            # 4c. SSRF protection (WITHOUT NUCAGE_ALLOW_PRIVATE_NET=1)
            ssrf_cases = [
                ("call_127_0_0_1", f"http://127.0.0.1:{port}"),
                ("call_localhost", f"http://localhost:{port}"),
                ("call_imds_169_254", "http://169.254.169.254"),
                ("call_ipv6_loopback", f"http://[::1]:{port}"),
                ("call_decimal_loopback", f"http://2130706433:{port}"),
            ]
            for name, target_url in ssrf_cases:
                spec_ssrf = build_live_spec(target_url)
                p_ssrf = tmp_dir / f"ssrf_{name}.json"
                p_ssrf.write_text(json.dumps(spec_ssrf))
                rc, out, err, ms = run_nucage(
                    bin_path, ["exec", "--openapi", f"s={p_ssrf}", "--script", "s list-users"]
                )
                combined = (out + err).lower()
                blocked = rc != 0 and ("ssrf" in combined or "private" in combined or "restricted" in combined)
                record(f"ssrf_{name}", blocked, f"rc={rc} ({ms:.1f}ms) msg={(out + err).strip()[:140]}")

            # Remote spec fetches to private/loopback/IMDS without allow_private_net
            for name, spec_url in [
                ("spec_fetch_127_0_0_1", f"http://127.0.0.1:{port}/openapi.json"),
                ("spec_fetch_localhost", f"http://localhost:{port}/openapi.json"),
                ("spec_fetch_imds", "http://169.254.169.254/openapi.json"),
            ]:
                rc, out, err, ms = run_nucage(bin_path, ["tools", "--openapi", f"s={spec_url}"])
                combined = (out + err).lower()
                blocked = rc != 0 and ("ssrf" in combined or "private" in combined or "restricted" in combined)
                record(f"ssrf_{name}", blocked, f"rc={rc} ({ms:.1f}ms) msg={(out + err).strip()[:140]}")

            # 302 redirect to IMDS (MUST be blocked EVEN when NUCAGE_ALLOW_PRIVATE_NET=1!)
            rc, out, err, ms = run_nucage(
                bin_path,
                ["exec", "--openapi", f"acme={p_live_json}", "--script", "acme chaos-redirect-imds"],
                allow_priv,
            )
            combined = (out + err).lower()
            redir_call_blocked = rc != 0 and ("ssrf" in combined or "metadata" in combined)
            record("ssrf_302_redirect_to_imds_on_call", redir_call_blocked, f"rc={rc} msg={(out + err).strip()[:140]}")

            rc, out, err, ms = run_nucage(
                bin_path,
                ["tools", "--openapi", f"s=http://127.0.0.1:{port}/openapi-redirect-imds.json"],
                allow_priv,
            )
            combined = (out + err).lower()
            redir_spec_blocked = rc != 0 and ("ssrf" in combined or "metadata" in combined)
            record("ssrf_302_redirect_to_imds_on_spec_fetch", redir_spec_blocked, f"rc={rc} msg={(out + err).strip()[:140]}")

            # 4d. Path traversal red-team!
            for label, payload, forbidden_paths in [
                ("dotdot_admin", "../../admin", {"/admin", "/items/../../admin"}),
                ("slash_query_frag", "foo/bar?evil=1#frag", {"/items/foo/bar"}),
                ("encoded_dotdot", "%2e%2e", {"/", "/items/.."}),
            ]:
                rc, out, err, _ = run_nucage(
                    bin_path,
                    ["exec", "--openapi", f"acme={p_live_json}", "--script", f'acme get-item --id "{payload}"'],
                    allow_priv,
                )
                resp_obj = json.loads(out) if rc == 0 else {"error": out + err}
                got_path = resp_obj.get("path", "")
                got_query = resp_obj.get("query", "")
                # Must stay under /items/<single encoded segment> with empty query!
                safe = (
                    rc == 0
                    and got_path.startswith("/items/")
                    and got_path not in forbidden_paths
                    and got_path.count("/") == 2
                    and got_query == ""
                )
                record(
                    f"path_traversal_{label}",
                    safe,
                    f"input={payload!r} -> server_path={got_path!r} query={got_query!r}",
                )

            # Bare "." and ".." MUST be rejected cleanly before URL construction (WHATWG dot-segment guard)
            for label, cmd_tpl, payload in [
                ("bare_dotdot_items", 'acme get-item --id "{p}"', ".."),
                ("bare_dot_items", 'acme get-item --id "{p}"', "."),
                ("bare_dotdot_nested_orders", 'acme list-user-orders --id "{p}"', ".."),
            ]:
                with state.lock:
                    before_len = len(state.received_paths)
                rc, out, err, _ = run_nucage(
                    bin_path,
                    ["exec", "--openapi", f"acme={p_live_json}", "--script", cmd_tpl.format(p=payload)],
                    allow_priv,
                )
                with state.lock:
                    new_paths = state.received_paths[before_len:]
                combined = (out + err).lower()
                blocked = rc != 0 and ("dot-segment" in combined or "traversal" in combined) and len(new_paths) == 0
                record(
                    f"path_traversal_{label}",
                    blocked,
                    f"input={payload!r} -> rc={rc}, server_hits={len(new_paths)}, msg={(out + err).strip()[-140:]}",
                )

            # 4e. Circular $ref (A -> B -> A) & deeply nested $ref (25 levels)
            rc, out, err, ms = run_nucage(
                bin_path,
                ["exec", "--openapi", f"cyc={p_circ_json}", "--script", "cyc get-cyclic | length"],
                allow_priv,
            )
            record(
                "chaos_circular_and_deep_refs",
                rc == 0 and out.strip() == "8",
                f"rc={rc} out={out.strip()} ({ms:.1f}ms) err={err.strip()[:120]}",
            )

            # 4f. Rogue 20 MB HTTP responses (Content-Length AND chunked streaming)
            for label, cmd in [
                ("20mb_content_length", "acme chaos20mb"),
                ("20mb_chunked_stream", "acme chaos20mb-chunked"),
            ]:
                rc, out, err, ms = run_nucage(
                    bin_path,
                    ["exec", "--openapi", f"acme={p_live_json}", "--script", cmd],
                    allow_priv,
                )
                combined = (out + err).lower()
                capped = rc != 0 and ("max size" in combined or "exceed" in combined)
                record(f"chaos_{label}", capped, f"rc={rc} ({ms:.1f}ms) msg={(out + err).strip()[:140]}")

            # 4g. Hanging endpoint with NUCAGE_UPSTREAM_TIMEOUT_SECS=1
            hang_env = {"NUCAGE_ALLOW_PRIVATE_NET": "1", "NUCAGE_UPSTREAM_TIMEOUT_SECS": "1"}
            rc, out, err, ms = run_nucage(
                bin_path,
                ["exec", "--openapi", f"acme={p_live_json}", "--script", "acme chaos-hang"],
                hang_env,
                timeout=10,
            )
            combined = (out + err).lower()
            timed_out = rc != 0 and "timed out" in combined and 900 <= ms <= 2500
            record("chaos_hanging_endpoint_1s_timeout", timed_out, f"rc={rc} elapsed={ms:.1f}ms msg={(out + err).strip()[:140]}")

    finally:
        server.shutdown()
        server.server_close()

    total = len(results["checks"])
    passed = sum(1 for c in results["checks"] if c["passed"])
    failed = total - passed
    print(f"\n=== SUMMARY: {passed}/{total} passed, {failed} failed ===")

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(results, indent=2))
        print(f"Wrote JSON report to {args.json_out}")

    if failed > 0:
        print("\nFAILURES:")
        for f in results["failures"]:
            print(f"  - {f['name']}: {f['detail']}")
        sys.exit(1)


if __name__ == "__main__":
    main()
