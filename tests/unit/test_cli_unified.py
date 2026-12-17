"""Tests for the unified ``docstore`` CLI (new and modified commands).

A stateful fake cluster behind ``httpx.MockTransport`` plays router (port 8000),
coordinator (port 8100) and shard nodes (ports 82xx). Query filtering/sorting uses the
project's real evaluator and sorter, so query commands are exercised end to end.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import httpx
import pytest
from click.testing import CliRunner, Result

from docstore.client import cli_admin, cli_dev, live_demo
from docstore.client.cli import cli
from docstore.client.cli_support import (
    EXIT_AUTH,
    EXIT_CONFLICT,
    EXIT_INVALID,
    EXIT_NOT_FOUND,
    EXIT_OP_FAILED,
    EXIT_OUTCOME_UNKNOWN,
    EXIT_PARTIAL,
    EXIT_TIMEOUT,
    EXIT_UNAVAILABLE,
    EXIT_UNHEALTHY,
    EXIT_USAGE,
    load_env_file,
)
from docstore.client.client import DocStoreClient, FencedError
from docstore.query.evaluator import evaluate_filter
from docstore.query.sorter import sort_documents

pytestmark = pytest.mark.unit

HALF = 2**62
END = 2**63


def _err(code: str, msg: str, status: int) -> httpx.Response:
    return httpx.Response(status, json={"error_code": code, "error_message": msg})


class FakeCluster:
    """Minimal stateful stand-in for router + coordinator + 4 shard nodes."""

    def __init__(self) -> None:
        self.docs: dict[int, dict[str, Any]] = {}
        self.dedup: dict[str, int] = {}
        self.shards: dict[str, dict[str, Any]] = {
            "shard0": {
                "primary": "s0p:8200",
                "follower": "s0f:8201",
                "term": 3,
                "replica_state": "SYNCED",
                "ranges": [(0, HALF)],
                "epoch": 3,
            },
            "shard1": {
                "primary": "s1p:8202",
                "follower": "s1f:8203",
                "term": 5,
                "replica_state": "SYNCED",
                "ranges": [(HALF, END)],
                "epoch": 5,
            },
        }
        self.router_map_version = 4
        self.map_version = 4
        self.migrations: dict[str, dict[str, Any]] = {}
        self.migration_script: list[str] = ["SNAPSHOT_COPY", "CATCHUP", "CUTOVER", "DONE"]
        self.failover_ok = True
        self.down_ports: set[int] = set()
        self.write_errors: dict[int, tuple[int, str]] = {}
        self.admin_token = "admin-token"
        self.api_key = "api-key"
        self.requests: list[httpx.Request] = []
        self.node_seq = {8200: 10, 8201: 10, 8202: 20, 8203: 20}

    # ── helpers ──────────────────────────────────────────────────────────
    def shard_of(self, doc_id: int) -> str:
        return "shard0" if doc_id < HALF else "shard1"

    def status(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "map_version": self.map_version,
            "shards": {
                sid: {
                    "primary": s["primary"],
                    "follower": s["follower"],
                    "term": s["term"],
                    "replica_state": s["replica_state"],
                    "degraded": s["replica_state"] != "SYNCED",
                    "lease_holder": s["primary"].split(":")[0] if s.get("leased", True) else None,
                    "lease_remaining_s": 2.5,
                    "ranges": [{"start": a, "end": b, "epoch": s["epoch"]} for a, b in s["ranges"]],
                }
                for sid, s in self.shards.items()
            },
            "failover_metrics": [],
            "nodes": [],
        }

    def entries(self) -> list[dict[str, Any]]:
        out = []
        for sid, s in self.shards.items():
            for a, b in s["ranges"]:
                out.append(
                    {
                        "shard_id": sid,
                        "range": {"start": a, "end": b},
                        "primary": s["primary"],
                        "follower": s["follower"],
                        "ownership_epoch": s["epoch"],
                        "map_version": self.map_version,
                    }
                )
        return out

    def meta(self, sid: str, mode: str = "primary") -> dict[str, Any]:
        return {
            "served_by": mode,
            "term": self.shards[sid]["term"],
            "ownership_epoch": 1,
            "applied_seq": 1,
            "replication_lag": 0 if mode == "follower" else None,
        }

    # ── transport ────────────────────────────────────────────────────────
    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        port = request.url.port
        if port in self.down_ports:
            raise httpx.ConnectError("connection refused", request=request)
        if port == 8000:
            return self.router(request)
        if port == 8100:
            return self.coordinator(request)
        return self.node(request, port or 0)

    def router(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        if path == "/health":
            return httpx.Response(
                200, json={"status": "ok", "map_version": self.router_map_version, "shard_count": 2}
            )
        if request.headers.get("X-Api-Key") != self.api_key:
            return _err("AUTH_FAILED", "Invalid or missing API key.", 401)
        if path == "/status":
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "map_version": self.router_map_version,
                    "shards": self.entries(),
                },
            )
        body = json.loads(request.content) if request.content else {}
        if path == "/query":
            docs = [d for d in self.docs.values() if evaluate_filter(d, body.get("filter", {}))]
            docs = sort_documents(docs, body.get("sort_field"), body.get("sort_dir", "asc"))
            page = docs[body.get("skip", 0) : body.get("skip", 0) + body.get("limit", 100)]
            return httpx.Response(
                200,
                json={
                    "documents": page,
                    "total": len(docs),
                    "meta": self.meta("shard0", body["read_mode"]),
                },
            )
        if path == "/doc" and method == "POST":
            doc = body["document"]
            did = doc["doc_id"]
            rid = body["request_id"]
            if rid in self.dedup:
                return httpx.Response(
                    201,
                    json={
                        "outcome": "COMMITTED",
                        "request_id": rid,
                        "seq": self.dedup[rid],
                        "meta": self.meta(self.shard_of(did)),
                    },
                )
            if did in self.write_errors:
                st, code = self.write_errors[did]
                return _err(code, f"{code} for {did}", st)
            sid = self.shard_of(did)
            if body.get("term") is not None and body["term"] != self.shards[sid]["term"]:
                return _err("STALE_TERM", "Write carries a stale term.", 409)
            if did in self.docs:
                return _err("DUPLICATE_KEY", f"doc_id={did} already exists.", 409)
            self.docs[did] = doc
            self.dedup[rid] = len(self.dedup) + 1
            return httpx.Response(
                201,
                json={
                    "outcome": "COMMITTED",
                    "request_id": rid,
                    "seq": self.dedup[rid],
                    "meta": self.meta(sid),
                },
            )
        m = re.fullmatch(r"/doc/(\d+)", path)
        if m:
            did = int(m.group(1))
            sid = self.shard_of(did)
            if method == "GET":
                if did not in self.docs:
                    return _err("NOT_FOUND", f"doc_id={did} not found.", 404)
                mode = request.url.params.get("read_mode", "primary")
                return httpx.Response(
                    200, json={"document": self.docs[did], "meta": self.meta(sid, mode)}
                )
            if body.get("term") is not None and body["term"] != self.shards[sid]["term"]:
                return _err("STALE_TERM", "Write carries a stale term.", 409)
            if did not in self.docs:
                return _err("NOT_FOUND", f"doc_id={did} not found.", 404)
            if method == "PUT":
                if body["document"].get("doc_id") != did:
                    return _err("VALIDATION_ERROR", "doc_id in path and body must match.", 400)
                self.docs[did] = body["document"]
            else:
                del self.docs[did]
            return httpx.Response(
                200,
                json={
                    "outcome": "COMMITTED",
                    "request_id": body["request_id"],
                    "seq": 9,
                    "meta": self.meta(sid),
                },
            )
        return _err("NOT_FOUND", path, 404)

    def coordinator(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        if path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        if request.headers.get("X-Admin-Token") != self.admin_token:
            return _err("AUTH_FAILED", "Bad admin token", 401)
        if path == "/admin/status":
            return httpx.Response(200, json=self.status())
        if path == "/shardmap":
            return httpx.Response(
                200, json={"map_version": self.map_version, "entries": self.entries()}
            )
        m = re.fullmatch(r"/admin/failover/(\w+)", path)
        if m and method == "POST":
            sid = m.group(1)
            if not self.failover_ok or sid not in self.shards:
                return _err("FAILOVER_FAILED", f"Failover failed or blocked for shard {sid}.", 400)
            s = self.shards[sid]
            s["primary"], s["follower"] = s["follower"], s["primary"]
            s["term"] += 1
            s["epoch"] += 1
            self.map_version += 1
            return httpx.Response(200, json={"status": "ok", "shard_id": sid, "promoted": True})
        if path == "/admin/migrate" and method == "POST":
            body = json.loads(request.content)
            rng = body["range"]
            src = self.shards.get(body["from_shard"])
            if not src or not any(a <= rng["start"] and rng["end"] <= b for a, b in src["ranges"]):
                return _err("MIGRATION_CONFLICT", "Source does not own the range", 409)
            mid = f"mig-{len(self.migrations) + 1}"
            rec = {
                "migration_id": mid,
                "from_shard": body["from_shard"],
                "to_shard": body["to_shard"],
                "range_start": rng["start"],
                "range_end": rng["end"],
                "state": "PLANNED",
                "docs_copied": 0,
                "catchup_ops_replayed": 0,
                "pause_duration_s": 0.0,
                "error": None,
                "created_at": float(len(self.migrations)),
                "_script": list(self.migration_script),
            }
            self.migrations[mid] = rec
            if body.get("sync"):
                rec["_script"] = []
                final = self.migration_script[-1]
                rec["state"] = final
                if final == "ABORTED":
                    rec["error"] = "checksum mismatch"
                    return _err("MIGRATION_FAILED", "checksum mismatch", 500)
                return httpx.Response(200, json=self._public(rec))
            return httpx.Response(
                200,
                json={
                    "status": "planned",
                    "migration_id": mid,
                    "from_shard": rec["from_shard"],
                    "to_shard": rec["to_shard"],
                    "range": rng,
                },
            )
        m = re.fullmatch(r"/admin/migrate/([\w-]+)", path)
        if m:
            rec = self.migrations.get(m.group(1))
            if rec is None:
                return _err("NOT_FOUND", f"Migration {m.group(1)} not found", 404)
            if rec["_script"]:
                rec["state"] = rec["_script"].pop(0)
                rec["docs_copied"] += 2
                if rec["state"] == "ABORTED":
                    rec["error"] = "checksum mismatch"
            return httpx.Response(200, json=self._public(rec))
        if path == "/admin/migrations":
            return httpx.Response(200, json=[self._public(r) for r in self.migrations.values()])
        return _err("NOT_FOUND", path, 404)

    @staticmethod
    def _public(rec: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in rec.items() if not k.startswith("_")}

    def node(self, request: httpx.Request, port: int) -> httpx.Response:
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        sid = "shard0" if port in (8200, 8201) else "shard1"
        s = self.shards[sid]
        role = "primary" if s["primary"].endswith(f":{port}") else "follower"
        return httpx.Response(
            200,
            json={
                "node_id": f"node-{port}",
                "shard_id": sid,
                "role": role,
                "term": s["term"],
                "ready": True,
                "last_applied_seq": self.node_seq[port],
                "doc_count": 3,
                "lease_remaining_s": 2.0 if role == "primary" else 0.0,
                "follower_state": "SYNCED",
                "follower_acked_seq": self.node_seq[port],
                "replication_lag": 0 if role == "follower" else None,
                "ranges": [],
            },
        )


@pytest.fixture
def fake() -> FakeCluster:
    return FakeCluster()


def make_client(fake: FakeCluster, **kw: Any) -> DocStoreClient:
    opts: dict[str, Any] = {"max_retries": 0, "backoff_base_s": 0.0}
    opts.update(kw)
    return DocStoreClient(
        router_url="http://router:8000",
        coordinator_url="http://coord:8100",
        api_key=opts.pop("api_key", fake.api_key),
        admin_token=opts.pop("admin_token", fake.admin_token),
        http_client=httpx.Client(transport=httpx.MockTransport(fake)),
        **opts,
    )


def run(
    fake: FakeCluster,
    args: list[str],
    output: str = "json",
    input: str | None = None,
    **client_kw: Any,
) -> Result:
    obj = {"client": make_client(fake, **client_kw), "output": output}
    return CliRunner().invoke(cli, args, obj=obj, input=input)


def out_json(res: Result) -> Any:
    return json.loads(res.stdout)


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_admin.time, "sleep", lambda _s: None)


@pytest.fixture(autouse=True)
def _quiet_httpx(caplog: pytest.LogCaptureFixture) -> None:
    # pyproject sets log_cli=true: every live-logged record (httpx logs each request at
    # INFO) makes pytest swap sys.stdout back to its own capture mid-command, so the
    # CLI's output would escape CliRunner. Keep httpx below the live-log level.
    caplog.set_level("WARNING", logger="httpx")


# ═══ documents ═══════════════════════════════════════════════════════════════


def test_crud_roundtrip_json_and_table(fake: FakeCluster) -> None:
    res = run(fake, ["insert", "-d", '{"doc_id": 5, "t": "a"}'])
    assert res.exit_code == 0, res.output
    assert out_json(res)["outcome"] == "COMMITTED"

    res = run(fake, ["get", "5", "--read-mode", "follower"], output="table")
    assert res.exit_code == 0
    assert '"t": "a"' in res.stdout and "served_by=follower" in res.output

    # update without doc_id in the body: the CLI adds it
    res = run(fake, ["update", "5", "-d", '{"t": "b"}'], output="table")
    assert res.exit_code == 0 and "Updated doc 5" in res.output
    assert fake.docs[5] == {"doc_id": 5, "t": "b"}

    res = run(fake, ["delete", "5"])
    assert res.exit_code == 0 and 5 not in fake.docs
    res = run(fake, ["get", "5"])
    assert res.exit_code == EXIT_NOT_FOUND and "NOT_FOUND" in res.output


def test_insert_from_stdin_file(fake: FakeCluster) -> None:
    res = run(fake, ["insert", "-f", "-"], input='{"doc_id": 8}')
    assert res.exit_code == 0 and 8 in fake.docs


@pytest.mark.parametrize(
    ("args", "needle"),
    [
        (["insert"], "Must specify either --doc or --file"),
        (["insert", "-d", "{bad"], "not valid JSON"),
        (["insert", "-d", "[1]"], "must be a JSON object"),
        (["insert", "-d", '{"x": 1}'], "must contain an integer 'doc_id'"),
        (["insert", "-d", '{"doc_id": -1}'], "doc_id must be in"),
        (["insert", "-d", '{"doc_id": true}'], "doc_id must be an integer"),
        (["insert", "-d", '{"doc_id": 1}', "-f", "README.md"], "either --doc or --file"),
        (["update", "5", "-d", '{"doc_id": 6}'], "does not match DOC_ID"),
        (["get", "abc"], "Invalid value"),
        (["query", "--limit", "5000"], "1<=x<=1000"),
        (["query", "--skip", "-1"], "Invalid value"),
        (["query", "-q", "[]"], "must be a JSON object"),
        (["query", "--page", "2", "--skip", "1"], "cannot be combined"),
        (["query", "--page-size", "5"], "--page-size requires --page"),
        (["query", "--all", "--limit", "5"], "--all cannot be combined"),
        (
            [
                "migrate",
                "start",
                "--from-shard",
                "a",
                "--to-shard",
                "b",
                "--start",
                "5",
                "--end",
                "5",
            ],
            "must be less than",
        ),
        (
            [
                "migrate",
                "start",
                "--from-shard",
                "a",
                "--to-shard",
                "a",
                "--start",
                "0",
                "--end",
                "5",
            ],
            "must differ",
        ),
        (["migrate", "--from-shard", "a"], "missing option"),
        (["migrate", "--from-shard", "a", "list"], "after the subcommand"),
        (["nosuchcommand"], "No such command"),
    ],
)
def test_usage_errors_exit_64_without_network(
    fake: FakeCluster, args: list[str], needle: str
) -> None:
    res = run(fake, args)
    assert res.exit_code == EXIT_USAGE, res.output
    assert needle in res.output
    assert not [r for r in fake.requests if r.url.path != "/admin/status"]


def test_invalid_filter_rejected_locally_with_exit_5(fake: FakeCluster) -> None:
    res = run(fake, ["query", "-q", '{"$where": 1}'])
    assert res.exit_code == EXIT_INVALID and "INVALID_QUERY" in res.output
    assert fake.requests == []


@pytest.mark.parametrize(
    ("status", "code", "exit_code"),
    [
        (503, "REPLICATION_UNAVAILABLE", EXIT_UNAVAILABLE),
        (202, "OUTCOME_UNKNOWN", EXIT_OUTCOME_UNKNOWN),
        (400, "OUT_OF_RANGE", EXIT_INVALID),
        (413, "DOC_TOO_LARGE", EXIT_INVALID),
        (409, "NOT_PRIMARY", EXIT_CONFLICT),
        (500, "INTERNAL", 1),
    ],
)
def test_error_codes_map_to_exit_codes(
    fake: FakeCluster, status: int, code: str, exit_code: int
) -> None:
    fake.write_errors[7] = (status, code)
    res = run(fake, ["insert", "-d", '{"doc_id": 7}', "--request-id", "rid-7"])
    assert res.exit_code == exit_code, res.output
    assert code in res.output
    assert "request_id: rid-7 (retry with --request-id rid-7)" in res.output


def test_network_and_auth_errors(fake: FakeCluster) -> None:
    fake.down_ports.add(8000)
    res = run(fake, ["get", "1"])
    assert res.exit_code == EXIT_UNAVAILABLE and "docstore doctor" in res.output
    fake.down_ports.clear()
    res = run(fake, ["get", "1"], api_key="wrong")
    assert res.exit_code == EXIT_AUTH and "Authentication failed" in res.output


def test_term_pinning_fences_stale_writes(fake: FakeCluster) -> None:
    res = run(fake, ["insert", "-d", '{"doc_id": 1}', "--term", "2"])
    assert res.exit_code == EXIT_CONFLICT and "STALE_TERM" in res.output
    assert json.loads(fake.requests[-1].content)["term"] == 2
    res = run(fake, ["insert", "-d", '{"doc_id": 1}', "--term", "3"])
    assert res.exit_code == 0
    with make_client(fake) as c, pytest.raises(FencedError):
        c.delete(1, term=99)


# ═══ query ═══════════════════════════════════════════════════════════════════


def _seed(fake: FakeCluster, n: int) -> None:
    for i in range(n):
        did = i * (END // n)
        fake.docs[did] = {"doc_id": did, "n": i, "even": i % 2 == 0}


def test_query_page_count_fields_and_table(fake: FakeCluster) -> None:
    _seed(fake, 30)
    res = run(fake, ["query", "-q", '{"even": true}', "--count"])
    assert out_json(res) == {"total": 15}
    res = run(fake, ["query", "--page", "2", "--page-size", "10"])
    body = json.loads(fake.requests[-1].content)
    assert (body["skip"], body["limit"], body["sort_field"]) == (10, 10, "doc_id")
    assert [d["n"] for d in out_json(res)["documents"]] == list(range(10, 20))
    res = run(
        fake,
        ["query", "-s", "n", "--sort-dir", "desc", "--limit", "3", "--fields", "n"],
        output="table",
    )
    assert res.exit_code == 0
    assert "DOC_ID" in res.stdout and "N" in res.stdout and "EVEN" not in res.stdout
    assert "3 document(s) (skip=0, limit=3) of 30 matching" in res.output


def test_query_all_uses_doc_id_cursor(fake: FakeCluster, monkeypatch: pytest.MonkeyPatch) -> None:
    _seed(fake, 25)
    from docstore.client import cli as cli_mod

    real = cli_mod.query_all
    monkeypatch.setattr(cli_mod, "query_all", lambda *a, **k: real(*a, **{**k, "page_size": 10}))
    res = run(fake, ["query", "--all", "--read-mode", "follower"])
    data = out_json(res)
    assert data["total"] == 25 and data["pages"] == 3
    assert [d["n"] for d in data["documents"]] == list(range(25))
    last = json.loads(fake.requests[-1].content)
    assert "$gt" in json.dumps(last["filter"]) and last["read_mode"] == "follower"


# ═══ bulk-load ═══════════════════════════════════════════════════════════════


def test_bulk_load_partial_failure_report_and_retry(fake: FakeCluster, tmp_path: Path) -> None:
    fake.docs[3] = {"doc_id": 3}
    fake.write_errors[4] = (202, "OUTCOME_UNKNOWN")
    src = tmp_path / "docs.json"
    src.write_text(json.dumps([{"doc_id": 1}, 7, {"doc_id": 3}, {"doc_id": 4}, {"doc_id": 5}]))
    report = tmp_path / "failed.json"
    res = run(fake, ["bulk-load", str(src), "-c", "3", "--report", str(report)])
    assert res.exit_code == EXIT_PARTIAL, res.output
    summary = json.loads(res.stdout)
    assert (summary["total"], summary["succeeded"], summary["failed"]) == (5, 2, 3)
    codes = {e["index"]: e["error_code"] for e in summary["errors"]}
    assert codes == {1: "INVALID_DOCUMENT", 2: "DUPLICATE_KEY", 3: "OUTCOME_UNKNOWN"}
    failures = json.loads(report.read_text())["failures"]
    assert all(f["request_id"] for f in failures)
    rid_4 = next(f["request_id"] for f in failures if f["doc_id"] == 4)

    # Retry: the OUTCOME_UNKNOWN document is re-sent with its ORIGINAL request_id.
    del fake.write_errors[4]
    res = run(fake, ["bulk-load", str(report), "--retry-report"])
    sent = [json.loads(r.content) for r in fake.requests if r.url.path == "/doc"]
    assert any(b["request_id"] == rid_4 and b["document"]["doc_id"] == 4 for b in sent)
    assert 4 in fake.docs
    assert res.exit_code == EXIT_PARTIAL  # the int and the duplicate still fail


def test_bulk_load_success_ndjson_and_stop_on_error(fake: FakeCluster, tmp_path: Path) -> None:
    nd = tmp_path / "docs.ndjson"
    nd.write_text('{"doc_id": 1}\n\n{"doc_id": 2}\n')
    res = run(fake, ["bulk-load", str(nd)], output="table")
    assert res.exit_code == 0 and "inserted 2 document(s)" in res.output
    arr = tmp_path / "dup.json"
    arr.write_text(json.dumps([{"doc_id": 1}, {"doc_id": 10}, {"doc_id": 11}]))
    res = run(fake, ["bulk-load", str(arr), "--stop-on-error"])
    s = json.loads(res.stdout)
    assert res.exit_code == EXIT_PARTIAL and s["skipped"] == 2 and 10 not in fake.docs


def test_bulk_load_bad_input(fake: FakeCluster, tmp_path: Path) -> None:
    f = tmp_path / "x.json"
    f.write_text('{"a": 1}')
    assert run(fake, ["bulk-load", str(f), "--format", "json"]).exit_code == EXIT_USAGE
    f.write_text('{"doc_id": 1}\nnot json\n')
    res = run(fake, ["bulk-load", str(f)])
    assert res.exit_code == EXIT_USAGE and "line 2" in res.output


# ═══ cluster / replication / node ════════════════════════════════════════════


def test_status_and_shardmap_tables(fake: FakeCluster) -> None:
    res = run(fake, ["cluster", "status"], output="table")
    assert res.exit_code == 0 and "Cluster status" in res.stdout and "SYNCED" in res.stdout
    assert out_json(run(fake, ["status"]))["map_version"] == 4  # legacy alias, raw JSON
    res = run(fake, ["shardmap"], output="table")
    assert "RANGE START" in res.stdout and "s1p:8202" in res.stdout
    res = run(fake, ["cluster", "shardmap", "--source", "router"])
    assert res.exit_code == 0 and fake.requests[-1].url.path == "/status"


def test_cluster_health(fake: FakeCluster) -> None:
    res = run(fake, ["cluster", "health"])
    data = out_json(res)
    assert res.exit_code == 0 and data["healthy"] is True
    fake.shards["shard1"]["replica_state"] = "DOWN"
    fake.shards["shard1"]["leased"] = False
    fake.router_map_version = 3
    res = run(fake, ["cluster", "health"], output="table")
    assert res.exit_code == EXIT_UNHEALTHY
    assert "no lease holder" in res.stdout and "router map" in res.stdout


def test_cluster_distribution(fake: FakeCluster) -> None:
    _seed(fake, 8)  # ids i * 2^60: four below 2^62 (shard0), four above (shard1)
    res = run(fake, ["cluster", "distribution"])
    data = out_json(res)
    assert data["total"] == 8
    assert {r["shard_id"]: r["count"] for r in data["ranges"]} == {"shard0": 4, "shard1": 4}
    res = run(fake, ["cluster", "distribution", "-q", '{"even": true}'], output="table")
    assert "per shard: shard0=2, shard1=2" in res.output


def test_replication_and_check(fake: FakeCluster) -> None:
    res = run(fake, ["replication"])
    rows = out_json(res)
    assert res.exit_code == 0 and [r["lag_ops"] for r in rows] == [0, 0]
    assert run(fake, ["replication", "--check"]).exit_code == 0
    fake.node_seq[8203] = 17
    res = run(fake, ["replication", "shard1", "--check"], output="table")
    assert res.exit_code == EXIT_UNHEALTHY and "3" in res.stdout
    assert run(fake, ["replication", "nope"]).exit_code == EXIT_USAGE


def test_node_status(fake: FakeCluster) -> None:
    res = run(fake, ["node", "status"])
    nodes = out_json(res)
    assert res.exit_code == 0 and len(nodes) == 4
    assert {n["node_id"]: n["role"] for n in nodes}["node-8202"] == "primary"
    res = run(fake, ["node", "status", "s1f", "127.0.0.1:8200"], output="table")
    assert res.exit_code == 0 and "node-8203" in res.stdout and "node-8200" in res.stdout
    fake.down_ports.add(8201)
    res = run(fake, ["node", "status"], output="table")
    assert res.exit_code == EXIT_UNHEALTHY and "UNREACHABLE" in res.stdout
    assert run(fake, ["node", "status", "ghost"]).exit_code == EXIT_USAGE


def test_node_host_override(fake: FakeCluster) -> None:
    obj = {"client": make_client(fake), "output": "json", "node_host": "10.9.8.7"}
    res = CliRunner().invoke(cli, ["node", "status", "s0p"], obj=obj)
    assert res.exit_code == 0 and fake.requests[-1].url.host == "10.9.8.7"


# ═══ failover ════════════════════════════════════════════════════════════════


def test_failover_requires_confirmation(fake: FakeCluster) -> None:
    res = run(fake, ["failover", "shard1"])  # stdin is not a TTY
    assert res.exit_code == EXIT_USAGE and "pass --yes" in res.output
    assert fake.shards["shard1"]["term"] == 5


def test_failover_success_shows_before_after(fake: FakeCluster) -> None:
    res = run(fake, ["failover", "shard1", "--yes"])
    assert res.exit_code == 0, res.output
    data = out_json(res)
    assert data["before"]["primary"] == "s1p:8202" and data["after"]["primary"] == "s1f:8203"
    assert (data["before"]["term"], data["after"]["term"]) == (5, 6)
    res = run(fake, ["failover", "shard0", "--yes"], output="table")
    assert "Failover shard0" in res.stdout and "term 3 → 4" in res.output
    assert "Cluster status" in res.stdout


def test_failover_refused_and_force_flag(fake: FakeCluster) -> None:
    fake.failover_ok = False
    res = run(fake, ["failover", "shard0", "--yes", "--force"])
    assert res.exit_code == EXIT_OP_FAILED and "FAILOVER_FAILED" in res.output
    post = [r for r in fake.requests if r.method == "POST"][-1]
    assert post.url.params["force"] == "true"
    assert run(fake, ["failover", "nope", "--yes"]).exit_code == EXIT_USAGE


# ═══ migrate ═════════════════════════════════════════════════════════════════


def test_migrate_start_status_list_watch(fake: FakeCluster) -> None:
    res = run(
        fake,
        [
            "migrate",
            "start",
            "--from-shard",
            "shard0",
            "--to-shard",
            "shard1",
            "--start",
            "0",
            "--end",
            "1000",
        ],
    )
    data = out_json(res)
    assert res.exit_code == 0 and data["status"] == "planned"
    mid = data["migration_id"]
    assert json.loads(fake.requests[-1].content)["sync"] is False

    res = run(fake, ["migrate", "watch", mid, "--interval", "0.05"], output="table")
    assert res.exit_code == 0, res.output
    for state in ("SNAPSHOT_COPY", "CATCHUP", "CUTOVER", "DONE"):
        assert state in res.output
    assert f"migration {mid} DONE" in res.output

    assert out_json(run(fake, ["migrate", "status", mid]))["state"] == "DONE"
    listed = out_json(run(fake, ["migrate", "list", "--state", "done"]))
    assert [m["migration_id"] for m in listed] == [mid]
    assert run(fake, ["migrate", "status", "missing"]).exit_code == EXIT_NOT_FOUND


def test_migrate_start_watch_aborted_and_timeout(fake: FakeCluster) -> None:
    fake.migration_script = ["SNAPSHOT_COPY", "ABORTED"]
    res = run(
        fake,
        [
            "migrate",
            "start",
            "--from-shard",
            "shard0",
            "--to-shard",
            "shard1",
            "--start",
            "0",
            "--end",
            "10",
            "--watch",
        ],
    )
    assert res.exit_code == EXIT_OP_FAILED and "checksum mismatch" in res.output
    fake.migration_script = ["SNAPSHOT_COPY"] + ["CATCHUP"] * 10_000
    res = run(
        fake,
        [
            "migrate",
            "start",
            "--from-shard",
            "shard0",
            "--to-shard",
            "shard1",
            "--start",
            "100",
            "--end",
            "110",
            "--watch",
            "--timeout",
            "1",
        ],
        output="table",
    )
    assert res.exit_code == EXIT_TIMEOUT, res.output


def test_migrate_legacy_form_and_failure_reporting(fake: FakeCluster) -> None:
    res = run(
        fake,
        [
            "migrate",
            "--from-shard",
            "shard0",
            "--to-shard",
            "shard1",
            "--start",
            "0",
            "--end",
            "100",
        ],
    )
    assert res.exit_code == 0 and out_json(res)["state"] == "DONE"
    assert json.loads(fake.requests[-1].content)["sync"] is True

    fake.migration_script = ["ABORTED"]
    res = run(
        fake,
        [
            "migrate",
            "--from-shard",
            "shard0",
            "--to-shard",
            "shard1",
            "--start",
            "200",
            "--end",
            "300",
        ],
    )
    assert res.exit_code == EXIT_OP_FAILED
    assert "migration_id: mig-2" in res.output and "docstore migrate status mig-2" in res.output

    res = run(
        fake,
        [
            "migrate",
            "start",
            "--from-shard",
            "shard1",
            "--to-shard",
            "shard0",
            "--start",
            "0",
            "--end",
            "10",
        ],
    )
    assert res.exit_code == EXIT_CONFLICT and "MIGRATION_CONFLICT" in res.output
    assert run(fake, ["migrate"]).exit_code == 0  # bare group prints help


# ═══ doctor ══════════════════════════════════════════════════════════════════


def test_doctor_healthy_and_broken(fake: FakeCluster, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        cli_admin,
        "docker_containers",
        lambda _p: [
            {"name": "docstore-s0p", "state": "running", "status": "Up (healthy)"},
            {"name": "docstore-s1f", "state": "exited", "status": "Exited (0)"},
        ],
    )
    res = run(fake, ["doctor"])
    checks = {c["check"]: c for c in out_json(res)["checks"]}
    assert res.exit_code == EXIT_UNHEALTHY  # the exited container
    assert checks["container docstore-s1f"]["hint"] == "docker start docstore-s1f"
    assert checks["node s0p"]["status"] == "PASS" and checks["router auth"]["status"] == "PASS"

    monkeypatch.setattr(cli_admin, "docker_containers", lambda _p: None)
    fake.down_ports.add(8203)
    res = run(fake, ["doctor"], output="table")
    assert res.exit_code == EXIT_UNHEALTHY and "start it: docker start docstore-s1f" in res.stdout
    fake.down_ports.clear()
    res = run(fake, ["doctor"], admin_token="bad")
    assert res.exit_code == EXIT_UNHEALTHY and "ADMIN_TOKEN" in res.stdout


def test_doctor_all_pass(fake: FakeCluster, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_admin, "docker_containers", lambda _p: None)
    res = run(fake, ["doctor"], output="table")
    assert res.exit_code == 0 and "cluster is healthy" in res.output


# ═══ global options ══════════════════════════════════════════════════════════


def test_env_file_verbose_and_output_flag(
    tmp_path: Path, fake: FakeCluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = tmp_path / ".env"
    env.write_text("# c\nCLIENT_API_KEY='k-from-file'\nexport ADMIN_TOKEN=t-from-file\nJUNK\n")
    assert load_env_file(str(env)) == {
        "CLIENT_API_KEY": "k-from-file",
        "ADMIN_TOKEN": "t-from-file",
    }
    monkeypatch.delenv("CLIENT_API_KEY", raising=False)
    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    captured: dict[str, Any] = {}

    class Spy(DocStoreClient):
        def __init__(self, **kw: Any) -> None:
            captured.update(kw)
            kw["http_client"] = httpx.Client(transport=httpx.MockTransport(fake))
            super().__init__(**kw)

    monkeypatch.setattr("docstore.client.cli.DocStoreClient", Spy)
    res = CliRunner().invoke(
        cli, ["--env-file", str(env), "-o", "json", "--timeout", "3", "cluster", "health"], obj={}
    )
    assert captured["api_key"] == "k-from-file" and captured["admin_token"] == "t-from-file"
    assert captured["timeout_s"] == 3.0
    assert json.loads(res.stdout)["healthy"] in (True, False)
    res = CliRunner().invoke(
        cli, ["--env-file", str(tmp_path / "missing"), "cluster", "health"], obj={}
    )
    assert "cannot read --env-file" in res.output
    assert res.exit_code == EXIT_USAGE


def test_verbose_http_logging() -> None:
    from docstore.client.cli_support import make_http_client

    seen: list[str] = []
    client = make_http_client(1.0, verbose=True)
    client._transport = httpx.MockTransport(lambda r: httpx.Response(200, json={}))
    import click

    orig = click.echo
    try:
        click.echo = lambda msg=None, **kw: seen.append(str(msg))  # type: ignore[assignment]
        client.get("http://x:1/health")
    finally:
        click.echo = orig  # type: ignore[assignment]
    assert any("→ GET http://x:1/health" in s for s in seen)
    assert any("← 200 GET /health" in s for s in seen)


def test_help_lists_all_commands_and_exit_codes() -> None:
    res = CliRunner().invoke(cli, ["--help"])
    assert res.exit_code == 0
    for name in (
        "insert",
        "get",
        "update",
        "delete",
        "query",
        "bulk-load",
        "status",
        "shardmap",
        "cluster",
        "replication",
        "failover",
        "migrate",
        "node",
        "doctor",
        "test",
        "bench",
        "demo",
    ):
        assert re.search(rf"^\s+{re.escape(name)}\s", res.output, re.M), name
    assert "Exit codes" in res.output
    for sub in (
        ["cluster", "--help"],
        ["migrate", "--help"],
        ["node", "--help"],
        ["bench", "--help"],
    ):
        assert CliRunner().invoke(cli, sub).exit_code == 0


# ═══ test / bench / demo ═════════════════════════════════════════════════════


def test_test_and_bench_commands_build_real_invocations(
    fake: FakeCluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[list[str], dict[str, str]]] = []
    monkeypatch.setattr(
        cli_dev, "_run", lambda argv, root, env, verbose: calls.append((argv, env)) or 0
    )
    res = run(fake, ["test", "fault", "-k", "lease", "-x", "--", "-vv"])
    assert res.exit_code == 0
    argv, env = calls[-1]
    assert argv[1:4] == ["-m", "pytest", "tests/"] and ["-m", "fault"] == argv[4:6]
    assert "-k" in argv and "lease" in argv and "-x" in argv and argv[-1] == "-vv"
    assert env["ENABLE_TEST_HOOKS"] == "true" and env["PYTHONPATH"].split(":")[0].endswith("src")

    run(fake, ["test", "docker"])
    argv, env = calls[-1]
    assert "tests/integration/test_smoke_docker.py" in argv
    assert env["CLIENT_API_KEY"] == fake.api_key and env["ADMIN_TOKEN"] == fake.admin_token

    run(fake, ["bench", "run"])
    assert calls[-2][0][-2:] == ["-m", "bench.runner"] and calls[-1][0][-2:] == ["-m", "bench.plot"]
    run(fake, ["bench", "load", "--ops", "50"])
    argv, env = calls[-1]
    assert "bench.load_generator" in argv and "50" in argv and env["CLIENT_API_KEY"]
    assert fake.api_key not in argv  # the key goes through the environment, not argv

    monkeypatch.setattr(cli_dev, "_run", lambda *a: 3)
    assert run(fake, ["test", "unit"]).exit_code == 3


def test_test_suite_names_point_at_real_files() -> None:
    root = cli_dev.repo_root()
    for name in ("cli", "docker"):
        for arg in cli_dev.TEST_SUITES[name][0]:
            if arg.startswith("tests/"):
                assert (root / arg).is_file(), arg


def test_demo_requires_confirmation_and_healthy_cluster(
    fake: FakeCluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    res = run(fake, ["demo"])
    assert res.exit_code == EXIT_USAGE and "pass --yes" in res.output
    # Unhealthy cluster: the preflight fails and nothing is written or paused.
    fake.shards["shard0"]["replica_state"] = "DOWN"
    monkeypatch.setattr(live_demo.shutil, "which", lambda _n: "/usr/bin/docker")
    res = run(fake, ["demo", "--yes"])
    assert res.exit_code == EXIT_OP_FAILED
    assert "shard0 follower is DOWN" in res.output
    assert not [r for r in fake.requests if r.method in ("POST", "PUT", "DELETE")]
    data = json.loads(res.stdout)
    assert data["passed"] is False


def test_demo_in_process_delegates_to_script(
    fake: FakeCluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    called: list[bool] = []
    monkeypatch.setattr(live_demo, "run_in_process_demo", lambda: called.append(True))
    res = run(fake, ["demo", "--in-process"], output="table")
    assert res.exit_code == 0 and called == [True]


def test_demo_step_verifications(fake: FakeCluster, monkeypatch: pytest.MonkeyPatch) -> None:
    """Steps 1-4 of the live demo run against the fake cluster and verify themselves."""
    import click

    monkeypatch.setattr(live_demo.shutil, "which", lambda _n: "/usr/bin/docker")
    client = make_client(fake)
    ctx = click.Context(cli, obj={"client": client, "output": "table"})
    demo = live_demo.LiveDemo(ctx, client, live_demo.DemoConfig(n_docs=20, window_docs=4, seed=1))
    with ctx:
        demo.preflight()
        assert demo.step_load() == "24 docs loaded"
        assert "shard0=" in demo.step_distribution()
        demo.step_crud()
        demo.step_reads()
        demo.step_integrity()
    # The model really is checked: corrupt one document and the integrity step fails.
    victim = next(iter(demo.s.expected))
    fake.docs[victim] = {**fake.docs[victim], "rating": 99}
    with ctx, pytest.raises(live_demo.DemoFailure, match="different"):
        demo.step_integrity()


# ═══ hints and failover metrics ══════════════════════════════════════════════


def test_replication_unavailable_hint_explains_refused_writes(fake: FakeCluster) -> None:
    fake.write_errors[9] = (503, "REPLICATION_UNAVAILABLE")
    res = run(fake, ["insert", "-d", '{"doc_id": 9}'])
    assert res.exit_code == EXIT_UNAVAILABLE
    assert "follower is not SYNCED" in res.output
    assert "is the cluster running" not in res.output
    fake.down_ports.add(8000)  # a real connectivity problem keeps the generic hint
    res = run(fake, ["get", "1"])
    assert res.exit_code == EXIT_UNAVAILABLE and "docstore doctor" in res.output


def test_cluster_status_shows_restoration_metrics(
    fake: FakeCluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_status = fake.status

    def status_with_metrics() -> dict[str, Any]:
        st = real_status()
        st["failover_metrics"] = [
            {
                "shard_id": "shard1",
                "term": 6,
                "detection_timestamp": 1.0,
                "failover_time_s": 5.2,
                "read_restoration_time_s": 5.4,
                "write_restoration_time_s": 9.8,
            },
            {"shard_id": "shard0", "term": 4, "detection_timestamp": 2.0, "failover_time_s": 5.1},
        ]
        return st

    monkeypatch.setattr(fake, "status", status_with_metrics)
    res = run(fake, ["cluster", "status"], output="table")
    assert res.exit_code == 0
    assert "READ_RESTORE_S" in res.stdout and "WRITE_RESTORE_S" in res.stdout
    rows = [
        ln.split() for ln in res.stdout.splitlines() if ln.startswith("shard1 ") and "9.8" in ln
    ]
    assert rows and rows[0][1] == "6" and rows[0][-2:] == ["5.4", "9.8"]
    pending = [
        ln.split() for ln in res.stdout.splitlines() if ln.startswith("shard0 ") and "5.1" in ln
    ]
    assert pending and pending[0][-2:] == ["-", "-"]  # no read/write served yet
