"""Live, self-verifying end-to-end demo against a running (Docker Compose) cluster.

Every step talks to the real router / coordinator / shard nodes and checks its result
against an independently tracked expected state. The primary failure is a real
``docker pause`` of the primary's container: the frozen process keeps believing it is
primary, which lets the demo show fencing of a genuinely stale primary.

Steps:
   1 load sample documents             7 stale-primary write rejection
   2 distribution across shards        8 restore failed primary, verify recovery
   3 CRUD and distributed queries      9 live key-range migration
   4 primary vs follower reads        10 data integrity + checksums
   5 continuous writes + failure      11 final cluster status
   6 automatic failover + term bump
"""

from __future__ import annotations

import random
import shutil

# runs the local docker CLI with fixed arguments (bandit B404)
import subprocess  # nosec B404
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import click
import httpx

from docstore.client.cli_admin import (
    map_entries,
    migration_progress_line,
    node_name,
    owner_of,
    render_cluster_status,
    shard_distribution,
    watch_migration,
)
from docstore.client.cli_support import node_url, short_range, table
from docstore.client.client import (
    FENCING_ERROR_CODES,
    DocStoreClient,
    DocStoreClientError,
    DuplicateKeyError,
    FencedError,
    NotFoundError,
)
from docstore.common.models import DOC_ID_MAX
from docstore.coordinator.migration import compute_deterministic_checksum

KEY_SPACE_END = DOC_ID_MAX + 1
CATEGORIES = ["databases", "networking", "consensus", "storage", "systems"]
STEPS = [
    "Load sample documents",
    "Distribution across shards",
    "CRUD and distributed queries",
    "Primary vs follower reads",
    "Continuous writes during a primary failure",
    "Automatic failover and term increment",
    "Stale-primary write rejection (fencing)",
    "Restore the failed primary and verify recovery",
    "Live key-range migration",
    "Data integrity and checksums",
    "Final cluster status",
]


class DemoFailure(Exception):
    """A verification inside a demo step did not hold."""


@dataclass
class StepResult:
    number: int
    title: str
    ok: bool
    detail: str
    seconds: float


@dataclass
class WriteRecord:
    doc_id: int
    shard_id: str
    t_start: float
    t_end: float
    ok: bool
    error_code: str | None = None
    request_id: str | None = None


@dataclass
class DemoConfig:
    n_docs: int = 60
    window_docs: int = 15
    shard: str | None = None
    container_prefix: str = "docstore-"
    cleanup: bool = False
    seed: int | None = None
    failover_timeout: float = 45.0
    recovery_timeout: float = 90.0


@dataclass
class _State:
    run_id: str = ""
    expected: dict[int, dict[str, Any]] = field(default_factory=dict)
    paused: str | None = None
    target_shard: str = ""
    term_before: int = 0
    old_primary: str = ""
    old_follower: str = ""
    new_term: int = 0
    window: tuple[int, int] = (0, 0)
    mig_source: str = ""
    mig_dest: str = ""


def _ok(msg: str) -> None:
    click.echo("   " + click.style("✔ ", fg="green", bold=True) + msg)


def _note(msg: str) -> None:
    click.echo("   " + click.style("· ", fg="cyan") + msg)


def check(cond: bool, msg: str, detail: str = "") -> None:
    """Print a passed verification or raise DemoFailure."""
    if not cond:
        raise DemoFailure(f"{msg}" + (f" — {detail}" if detail else ""))
    _ok(msg)


def checksum(docs: list[dict[str, Any]]) -> tuple[int, str]:
    return compute_deterministic_checksum(docs)


class LiveDemo:
    def __init__(self, ctx: click.Context, client: DocStoreClient, cfg: DemoConfig) -> None:
        self.ctx = ctx
        self.c = client
        self.cfg = cfg
        self.s = _State(run_id=uuid.uuid4().hex[:8])
        seed = cfg.seed if cfg.seed is not None else self.s.run_id
        # sample data only (bandit B311)
        self.rng = random.Random(seed)  # noqa: S311  # nosec B311
        self.docker = shutil.which("docker")
        self.results: list[StepResult] = []

    # ── infrastructure ───────────────────────────────────────────────────────

    def _docker(self, *args: str) -> str:
        if not self.docker:
            raise DemoFailure("the live demo needs the docker CLI (or use --in-process)")
        # fixed argv, no shell (bandit B603)
        proc = subprocess.run(  # noqa: S603  # nosec B603
            [self.docker, *args], capture_output=True, text=True, timeout=30
        )
        if proc.returncode != 0:
            raise DemoFailure(f"docker {' '.join(args)} failed: {proc.stderr.strip()}")
        return proc.stdout.strip()

    def container(self, addr: str) -> str:
        return f"{self.cfg.container_prefix}{node_name(addr)}"

    def status(self) -> dict[str, Any]:
        return self.c.status()

    def shard(self, shard_id: str) -> dict[str, Any]:
        return dict(self.status()["shards"][shard_id])

    def entries(self) -> list[dict[str, Any]]:
        return map_entries(self.c.shard_map())

    def wait_for(
        self, what: str, fn: Callable[[], Any], timeout: float, interval: float = 0.25
    ) -> Any:
        deadline = time.monotonic() + timeout
        last_exc: Exception | None = None
        while time.monotonic() < deadline:
            try:
                v = fn()
                if v:
                    return v
            except DocStoreClientError as exc:
                last_exc = exc
            time.sleep(interval)
        raise DemoFailure(
            f"timed out after {timeout}s waiting for {what}"
            + (f" (last error: {last_exc})" if last_exc else "")
        )

    def scan(
        self, filter_extra: dict[str, Any] | None = None, read_mode: str = "primary"
    ) -> list[dict[str, Any]]:
        from docstore.client.cli import query_all

        f: dict[str, Any] = {"demo_run": self.s.run_id}
        if filter_extra:
            f = {"$and": [f, filter_extra]}
        docs, _, _ = query_all(self.c, f, None, "asc", read_mode)
        return docs

    def make_doc(self, doc_id: int, i: int, **extra: Any) -> dict[str, Any]:
        return {
            "doc_id": doc_id,
            "demo_run": self.s.run_id,
            "title": f"Demo doc {i}",
            "category": self.rng.choice(CATEGORIES),
            "rating": self.rng.randint(1, 5),
            "price": round(self.rng.uniform(1, 100), 2),
            **extra,
        }

    def resolve(self, doc_id: int) -> bool:
        """Read back a write whose outcome is unknown; track it if it is ours."""
        try:
            doc = self.c.get(doc_id)["document"]
        except NotFoundError:
            return False
        if doc.get("demo_run") != self.s.run_id:
            return False
        self.s.expected[doc_id] = doc
        return True

    def random_id_in(self, start: int, end: int) -> int:
        while True:
            did = self.rng.randrange(start, min(end, KEY_SPACE_END))
            if did not in self.s.expected:
                return did

    # ── runner ───────────────────────────────────────────────────────────────

    def run(self) -> list[StepResult]:
        steps = [
            self.step_load,
            self.step_distribution,
            self.step_crud,
            self.step_reads,
            self.step_failure,
            self.step_failover,
            self.step_stale_primary,
            self.step_recovery,
            self.step_migration,
            self.step_integrity,
            self.step_final_status,
        ]
        try:
            try:
                self.preflight()
            except DemoFailure as exc:
                click.echo("   " + click.style(f"✖ preflight: {exc}", fg="red", bold=True))
                self.results.append(StepResult(0, "Preflight", False, str(exc), 0.0))
                return self.results
            for n, (title, fn) in enumerate(zip(STEPS, steps, strict=True), 1):
                click.echo()
                click.echo(
                    click.style(f"━━ Step {n}/{len(STEPS)} · {title} ", bold=True, fg="magenta")
                    + click.style("━" * 20, fg="magenta")
                )
                t0 = time.monotonic()
                try:
                    detail = fn() or ""
                    self.results.append(
                        StepResult(n, title, True, detail, round(time.monotonic() - t0, 2))
                    )
                except DemoFailure as exc:
                    click.echo("   " + click.style(f"✖ {exc}", fg="red", bold=True))
                    self.results.append(
                        StepResult(n, title, False, str(exc), round(time.monotonic() - t0, 2))
                    )
                    if n < len(STEPS):  # later steps depend on earlier ones
                        click.echo()
                        self.step_final_status()
                    break
        finally:
            self._stop_writers()
            self.restore_paused()
            if self.cfg.cleanup and self.s.expected:
                self.cleanup()
            self.render_summary()
        return self.results

    def restore_paused(self) -> None:
        if self.s.paused:
            try:
                self._docker("unpause", self.s.paused)
                click.echo(click.style(f"   (safety) unpaused {self.s.paused}", fg="yellow"))
            except DemoFailure as exc:
                click.echo(click.style(f"   could not unpause {self.s.paused}: {exc}", fg="red"))
            self.s.paused = None

    def cleanup(self) -> None:
        ids = list(self.s.expected)
        click.echo()
        _note(f"cleanup: deleting {len(ids)} demo document(s)")
        for did in ids:
            try:
                self.c.delete(did)
            except DocStoreClientError:
                pass

    def render_summary(self) -> None:
        click.echo()
        table(
            ["step", "title", "result", "time_s", "detail"],
            [
                [
                    r.number,
                    r.title,
                    ("PASS", "green") if r.ok else ("FAIL", "red"),
                    r.seconds,
                    r.detail[:70],
                ]
                for r in self.results
            ],
            title=f"Demo summary (run {self.s.run_id})",
        )

    # ── preflight ────────────────────────────────────────────────────────────

    def preflight(self) -> None:
        click.echo(click.style(f"Sharded-Docstore live demo · run {self.s.run_id}", bold=True))
        try:
            self.c.router_health()
            self.c.coordinator_health()
            status = self.status()
        except DocStoreClientError as exc:
            raise DemoFailure(
                f"cluster not reachable/authorized: {exc.message} (run `docstore doctor`)"
            ) from exc
        if not self.docker:
            raise DemoFailure("the live demo needs the docker CLI (or use --in-process)")
        problems = []
        for sid, s in status["shards"].items():
            if not s.get("lease_holder"):
                problems.append(f"{sid} has no lease-holding primary")
            if s.get("replica_state") != "SYNCED":
                problems.append(f"{sid} follower is {s.get('replica_state')}")
            for addr in (s["primary"], s.get("follower")):
                if addr:
                    try:
                        self.c.node_status(node_url(self.ctx, addr))
                    except DocStoreClientError:
                        problems.append(f"node {addr} unreachable at {node_url(self.ctx, addr)}")
        if problems:
            raise DemoFailure(
                "cluster is not healthy: " + "; ".join(problems) + " — run `docstore doctor`"
            )
        _ok(
            f"cluster healthy: {len(status['shards'])} shards, all primaries leased, "
            "all followers SYNCED, all nodes reachable"
        )

    # ── step 1 ───────────────────────────────────────────────────────────────

    def step_load(self) -> str:
        entries = self.entries()
        shard_ids = sorted({e["shard_id"] for e in entries})
        # Migration window: inside the largest single range, moved to another shard.
        big = max(entries, key=lambda e: e["range"]["end"] - e["range"]["start"])
        width = 1_000_000
        w0 = self.rng.randrange(
            big["range"]["start"], min(big["range"]["end"], KEY_SPACE_END) - width
        )
        self.s.window = (w0, w0 + width)
        self.s.mig_source = big["shard_id"]
        self.s.mig_dest = next(s for s in shard_ids if s != big["shard_id"])

        docs: list[dict[str, Any]] = []
        n = self.cfg.n_docs
        for i in range(n):  # spread uniformly over the whole key space
            did = int((i + self.rng.random()) * KEY_SPACE_END / n)
            did = min(did, DOC_ID_MAX)
            if not (w0 <= did < w0 + width):
                docs.append(self.make_doc(did, i))
        offsets = sorted(self.rng.sample(range(width), self.cfg.window_docs))
        for j, off in enumerate(offsets):
            docs.append(self.make_doc(w0 + off, 1000 + j, window=True))

        _note(
            f"{len(docs)} documents (demo_run={self.s.run_id}): {len(docs) - len(offsets)} "
            f"spread over the key space + {len(offsets)} in {short_range(*self.s.window)}"
        )
        bar = click.progressbar(length=len(docs), label="   loading", show_pos=True)
        with bar:
            summary = self.c.bulk_load(docs, concurrency=8, progress=lambda _i, _ok: bar.update(1))
        check(
            summary["failed"] == 0,
            f"bulk-load: {summary['succeeded']}/{summary['total']} inserted "
            f"in {summary['elapsed_s']}s",
            f"{summary['failed']} failed: {summary['errors'][:3]}",
        )
        for d in docs:
            self.s.expected[d["doc_id"]] = d
        total = self.c.query(filter={"demo_run": self.s.run_id}, limit=1)["total"]
        check(total == len(docs), f"query count for this run = {total}")
        return f"{len(docs)} docs loaded"

    # ── step 2 ───────────────────────────────────────────────────────────────

    def expected_per_range(self, entries: list[dict[str, Any]]) -> list[int]:
        counts = [0] * len(entries)
        for did in self.s.expected:
            for i, e in enumerate(entries):
                if e["range"]["start"] <= did < e["range"]["end"]:
                    counts[i] += 1
        return counts

    def show_distribution(self) -> list[dict[str, Any]]:
        entries = self.entries()
        dist = shard_distribution(self.c, entries, {"demo_run": self.s.run_id})
        total = sum(d["count"] for d in dist) or 1
        table(
            ["shard", "range", "primary", "docs", "share"],
            [
                [
                    d["shard_id"],
                    short_range(d["range"]["start"], d["range"]["end"]),
                    node_name(e.get("primary")),
                    d["count"],
                    f"{100 * d['count'] / total:5.1f}% " + "▇" * round(25 * d["count"] / total),
                ]
                for d, e in zip(dist, entries, strict=True)
            ],
        )
        want = self.expected_per_range(entries)
        got = [d["count"] for d in dist]
        check(
            got == want,
            "every range holds exactly the documents whose doc_id it owns",
            f"got {got}, expected {want}",
        )
        return dist

    def step_distribution(self) -> str:
        dist = self.show_distribution()
        per: dict[str, int] = {}
        for d in dist:
            per[d["shard_id"]] = per.get(d["shard_id"], 0) + d["count"]
        check(
            sum(per.values()) == len(self.s.expected),
            f"sum over shards = {sum(per.values())} = documents loaded",
        )
        return ", ".join(f"{k}={v}" for k, v in sorted(per.items()))

    # ── step 3 ───────────────────────────────────────────────────────────────

    def step_crud(self) -> str:
        ids = sorted(i for i, d in self.s.expected.items() if not d.get("window"))
        a, b = ids[0], ids[1]
        got = self.c.get(a)["document"]
        check(got == self.s.expected[a], f"get {a} returns the inserted document")

        upd = {**self.s.expected[a], "title": "Demo doc (updated)", "rating": 5}
        r = self.c.update(a, upd)
        check(r.get("outcome") == "COMMITTED", f"update {a} committed (seq {r.get('seq')})")
        self.s.expected[a] = upd
        check(self.c.get(a)["document"] == upd, f"get {a} returns the updated document")

        self.c.delete(b)
        self.s.expected.pop(b)
        try:
            self.c.get(b)
            raise DemoFailure(f"doc {b} still readable after delete")
        except NotFoundError:
            _ok(f"delete {b}: subsequent get → NOT_FOUND")
        try:
            self.c.insert(upd)
            raise DemoFailure("duplicate insert was accepted")
        except DuplicateKeyError:
            _ok(f"re-insert {a} rejected with DUPLICATE_KEY")

        # Distributed query: filter + sort + limit, checked against the local model.
        f = {"demo_run": self.s.run_id, "rating": {"$gte": 4}}
        res = self.c.query(filter=f, sort_field="price", sort_dir="desc", limit=5)
        local = sorted(
            (d for d in self.s.expected.values() if d["rating"] >= 4),
            key=lambda d: d["price"],
            reverse=True,
        )
        table(
            ["doc_id", "title", "rating", "price"],
            [[d["doc_id"], d["title"], d["rating"], d["price"]] for d in res["documents"]],
        )
        check(
            res["total"] == len(local),
            f"scatter-gather query rating>=4: total {res['total']} matches local model",
        )
        check(
            [d["price"] for d in res["documents"]] == [d["price"] for d in local[:5]],
            "top-5 by price (desc) merged correctly across shards",
        )

        p1 = self.c.query(filter={"demo_run": self.s.run_id}, sort_field="doc_id", limit=10)
        p2 = self.c.query(
            filter={"demo_run": self.s.run_id}, sort_field="doc_id", skip=10, limit=10
        )
        got_ids = [d["doc_id"] for d in p1["documents"] + p2["documents"]]
        check(
            got_ids == sorted(self.s.expected)[:20],
            "pagination: pages 1-2 (skip/limit) are disjoint and in global doc_id order",
        )
        pick = sorted(self.s.expected)[::7][:3]
        r_in = self.c.query(filter={"doc_id": {"$in": pick}})
        check(
            sorted(d["doc_id"] for d in r_in["documents"]) == sorted(pick),
            f"shard-key routed $in query returned exactly {len(pick)} docs",
        )
        return "get/update/delete/duplicate/query/pagination verified"

    # ── step 4 ───────────────────────────────────────────────────────────────

    def step_reads(self) -> str:
        did = sorted(self.s.expected)[len(self.s.expected) // 2]
        prim = self.c.get(did, read_mode="primary")

        def follower_matches() -> dict[str, Any] | None:
            r = self.c.get(did, read_mode="follower")
            return r if r["document"] == self.s.expected[did] else None

        fol = self.wait_for("follower to serve the latest version", follower_matches, 10)
        rows = []
        for mode, r in (("primary", prim), ("follower", fol)):
            m = r.get("meta") or {}
            rows.append(
                [
                    mode,
                    m.get("served_by"),
                    m.get("term"),
                    m.get("applied_seq"),
                    m.get("replication_lag") if m.get("replication_lag") is not None else "-",
                ]
            )
        table(["read_mode", "served_by", "term", "applied_seq", "replication_lag"], rows)
        check(
            prim["document"] == fol["document"] == self.s.expected[did],
            f"doc {did}: primary and follower return the same document",
        )
        check(
            (prim.get("meta") or {}).get("served_by") != (fol.get("meta") or {}).get("served_by"),
            "the two reads were served by different replicas",
        )

        def follower_count() -> int | None:
            t = self.c.query(filter={"demo_run": self.s.run_id}, limit=1, read_mode="follower")[
                "total"
            ]
            return t if t == len(self.s.expected) else None

        t = self.wait_for("follower query to see every document", follower_count, 10)
        check(t == len(self.s.expected), f"follower scatter-gather query sees all {t} documents")
        return f"served_by {rows[0][1]} / {rows[1][1]}"

    # ── steps 5-6 ────────────────────────────────────────────────────────────

    def _writer(self, stop: threading.Event, pool: list[dict[str, Any]], tag: str) -> None:
        """Insert continuously into the ranges in ``pool``; record every outcome.

        Short timeouts and few retries so each rejection is recorded as it happens
        instead of one request blocking the writer for the whole outage.
        """
        wc = DocStoreClient(
            router_url=self.c.router_url,
            coordinator_url=self.c.coordinator_url,
            api_key=self.c.api_key,
            timeout_s=2.0,
            max_retries=2,
            backoff_base_s=0.1,
        )
        i = 0
        with wc:
            while not stop.is_set():
                e = pool[i % len(pool)]
                did = self.random_id_in(e["range"]["start"], e["range"]["end"])
                rid = str(uuid.uuid4())
                doc = self.make_doc(did, 5000 + i, phase="failover", writer=tag)
                t0 = time.monotonic()
                try:
                    wc.insert(doc, request_id=rid)
                    self.s.expected[did] = doc
                    rec = WriteRecord(
                        did, e["shard_id"], t0, time.monotonic(), True, request_id=rid
                    )
                except DocStoreClientError as exc:
                    code = exc.error_code or ("NETWORK" if exc.status_code is None else "ERROR")
                    rec = WriteRecord(did, e["shard_id"], t0, time.monotonic(), False, code, rid)
                self._records.append(rec)
                i += 1
                time.sleep(0.05)

    def _stop_writers(self) -> None:
        stop = getattr(self, "_stop", None)
        if stop is not None and not stop.is_set():
            stop.set()
            for th in getattr(self, "_threads", []):
                th.join(timeout=30)

    def _write_table(self, since: float) -> None:
        recs = [r for r in list(self._records) if r.t_start >= since]
        rows = []
        for label, group in (
            (self.s.target_shard, [r for r in recs if r.shard_id == self.s.target_shard]),
            ("other shards", [r for r in recs if r.shard_id != self.s.target_shard]),
        ):
            codes: dict[str, int] = {}
            for r in group:
                if not r.ok:
                    codes[r.error_code or "ERROR"] = codes.get(r.error_code or "ERROR", 0) + 1
            rows.append(
                [
                    label,
                    (sum(r.ok for r in group), "green"),
                    (sum(not r.ok for r in group), "red" if codes else None),
                    ", ".join(f"{k} x{v}" for k, v in sorted(codes.items())) or "-",
                ]
            )
        table(["writes since the fault", "acknowledged", "rejected", "rejection codes"], rows)

    def step_failure(self) -> str:
        status = self.status()
        entries = self.entries()
        shards = sorted(status["shards"])
        target = self.cfg.shard or next(
            (s for s in shards if s not in (self.s.mig_source, self.s.mig_dest)), shards[0]
        )
        if target not in status["shards"]:
            raise DemoFailure(f"unknown shard {target!r}")
        st = status["shards"][target]
        self.s.target_shard = target
        self.s.term_before = int(st["term"])
        self.s.old_primary = st["primary"]
        self.s.old_follower = st["follower"]
        name = self.container(st["primary"])
        state = self._docker("inspect", "-f", "{{.State.Status}}", name)
        check(
            state == "running",
            f"target {target}: primary {st['primary']} (container {name}) running, "
            f"term {self.s.term_before}",
        )

        self._records: list[WriteRecord] = []
        self._stop = threading.Event()
        self._threads = [
            threading.Thread(
                target=self._writer,
                daemon=True,
                args=(self._stop, [e for e in entries if e["shard_id"] == target], "target"),
            ),
            threading.Thread(
                target=self._writer,
                daemon=True,
                args=(self._stop, [e for e in entries if e["shard_id"] != target], "others"),
            ),
        ]
        for th in self._threads:
            th.start()
        time.sleep(2.0)
        acked = [r for r in list(self._records) if r.ok]
        check(
            any(r.shard_id == target for r in acked) and any(r.shard_id != target for r in acked),
            f"two continuous writers running ({target} and the other shards): "
            f"{len(acked)} writes acknowledged so far",
        )
        self._docker("pause", name)
        self.s.paused = name
        self._t_fail = time.monotonic()
        _note(
            click.style(
                f"FAULT INJECTED: docker pause {name} (primary frozen, not killed)",
                fg="yellow",
                bold=True,
            )
        )
        return f"paused {name} with writes in flight"

    def step_failover(self) -> str:
        target = self.s.target_shard

        def promoted() -> dict[str, Any] | None:
            s = self.shard(target)
            if (
                int(s["term"]) > self.s.term_before
                and s["primary"] != self.s.old_primary
                and s.get("lease_holder")
            ):
                return s
            return None

        s = self.wait_for(f"{target} to be promoted", promoted, self.cfg.failover_timeout)
        self._t_prom = time.monotonic()
        self.s.new_term = int(s["term"])
        _note(
            f"coordinator detected the dead primary and promoted {s['primary']} "
            f"{self._t_prom - self._t_fail:.2f}s after the fault"
        )
        table(
            ["", "before", "after"],
            [
                ["primary", self.s.old_primary, (s["primary"], "green")],
                ["term", self.s.term_before, (s["term"], "green")],
                ["lease holder", node_name(self.s.old_primary), s.get("lease_holder")],
                [
                    "replica state",
                    "SYNCED",
                    (
                        s.get("replica_state"),
                        "green" if s.get("replica_state") == "SYNCED" else "yellow",
                    ),
                ],
            ],
        )
        check(s["primary"] == self.s.old_follower, "the follower was promoted to primary")
        check(
            self.s.new_term == self.s.term_before + 1,
            f"term incremented {self.s.term_before} → {self.s.new_term}",
        )
        time.sleep(2.0)  # observe the cluster while the shard runs on one replica
        self._write_table(self._t_fail)
        recs = [r for r in list(self._records) if r.t_start >= self._t_fail]
        others = [r for r in recs if r.shard_id != target]
        check(
            any(r.ok for r in others) and all(r.ok for r in others),
            f"other shards kept accepting writes during the failure "
            f"({sum(r.ok for r in others)} acknowledged, 0 rejected)",
        )
        tgt_fail = {r.error_code for r in recs if r.shard_id == target and not r.ok}
        if tgt_fail:
            _note(
                f"writes to {target} were not acknowledged during the outage "
                f"({', '.join(sorted(c or '' for c in tgt_fail))}): nothing is acknowledged "
                "without a leased primary and an in-sync replica"
            )
        return (
            f"promoted in {self._t_prom - self._t_fail:.2f}s, "
            f"term {self.s.term_before}→{self.s.new_term}"
        )

    # ── step 7 ───────────────────────────────────────────────────────────────

    def step_stale_primary(self) -> str:
        target = self.s.target_shard
        e = next(e for e in self.entries() if e["shard_id"] == target)
        name = self.s.paused or self.container(self.s.old_primary)
        old_url = node_url(self.ctx, self.s.old_primary)

        # (a) The frozen old primary wakes up still believing it is primary.
        self._docker("unpause", name)
        self.s.paused = None
        _note(f"docker unpause {name}: the old primary resumes with term {self.s.term_before}")
        did = self.random_id_in(e["range"]["start"], e["range"]["end"])
        doc = self.make_doc(did, 9000, phase="stale-primary")
        resp = None
        for _ in range(20):
            try:
                resp = httpx.post(
                    f"{old_url}/doc",
                    json={"request_id": str(uuid.uuid4()), "document": doc},
                    headers={"X-Api-Key": self.c.api_key},
                    timeout=5.0,
                )
                break
            except httpx.TransportError:
                time.sleep(0.1)
        if resp is None:
            raise DemoFailure(f"old primary {old_url} not reachable after unpause")
        body = (
            resp.json()
            if resp.headers.get("content-type", "").startswith("application/json")
            else {}
        )
        code = body.get("error_code")
        _note(f"direct write to old primary {old_url} → HTTP {resp.status_code} {code}")
        check(
            resp.status_code >= 400 and code in FENCING_ERROR_CODES,
            f"stale primary refused the write ({code})",
            f"HTTP {resp.status_code} {body}",
        )
        try:
            self.c.get(did)
            raise DemoFailure(f"doc {did} written through the stale primary is visible")
        except NotFoundError:
            _ok("the rejected write is not visible anywhere in the cluster")

        # (b) A client pinning the old term is fenced by the new primary.
        did2 = self.random_id_in(e["range"]["start"], e["range"]["end"])
        doc2 = self.make_doc(did2, 9001, phase="term-pinned")
        try:
            self.c.insert(doc2, term=self.s.term_before)
            raise DemoFailure("write pinned to the old term was accepted")
        except FencedError as exc:
            check(
                exc.error_code == "STALE_TERM",
                f"write pinned to old term {self.s.term_before} rejected: {exc.error_code}",
            )
        r = self.c.insert(doc2, term=self.s.new_term)
        self.s.expected[did2] = doc2
        check(
            r.get("outcome") == "COMMITTED",
            f"same write pinned to current term {self.s.new_term} committed",
        )
        return f"stale primary → {code}; old term → STALE_TERM"

    # ── step 8 ───────────────────────────────────────────────────────────────

    def step_recovery(self) -> str:
        target = self.s.target_shard
        _note(
            f"{node_name(self.s.old_primary)} (unpaused in step 7) must step down, resync "
            "and rejoin as follower…"
        )
        t0 = time.monotonic()

        def rejoined() -> dict[str, Any] | None:
            s = self.shard(target)
            ok = s.get("follower") == self.s.old_primary and s.get("replica_state") == "SYNCED"
            return s if ok else None

        s = self.wait_for(
            f"{self.s.old_primary} to rejoin {target} as a SYNCED follower",
            rejoined,
            self.cfg.recovery_timeout,
        )
        _note(f"rejoined as SYNCED follower after {time.monotonic() - t0:.1f}s")

        # Writes to the shard resume once it has an in-sync replica again.
        t_rejoin = time.monotonic()

        def resumed() -> WriteRecord | None:
            return next(
                (
                    r
                    for r in list(self._records)
                    if r.ok and r.shard_id == target and r.t_start >= t_rejoin
                ),
                None,
            )

        first = self.wait_for(f"writes to {target} to resume", resumed, 30)
        restore = first.t_end - self._t_fail
        self._stop_writers()
        self._write_table(self._t_fail)
        _ok(
            f"writes to {target} acknowledged again: write restoration {restore:.2f}s "
            "after the fault"
        )

        new_p = node_url(self.ctx, s["primary"])
        old_p = node_url(self.ctx, self.s.old_primary)

        def caught_up() -> tuple[dict[str, Any], dict[str, Any]] | None:
            a, b = self.c.node_status(new_p), self.c.node_status(old_p)
            return (a, b) if a["last_applied_seq"] == b["last_applied_seq"] else None

        a, b = self.wait_for("follower to catch up", caught_up, 30)
        table(
            ["node", "role", "term", "last_applied_seq", "docs"],
            [
                [
                    a["node_id"],
                    (a["role"], "green"),
                    a["term"],
                    a["last_applied_seq"],
                    a["doc_count"],
                ],
                [b["node_id"], b["role"], b["term"], b["last_applied_seq"], b["doc_count"]],
            ],
        )
        check(b["role"] == "follower", f"old primary {b['node_id']} is now a follower")
        check(
            b["term"] == a["term"] == self.s.new_term,
            f"both replicas agree on term {self.s.new_term}",
        )
        check(
            a["doc_count"] == b["doc_count"],
            f"replicas hold the same number of documents ({a['doc_count']})",
        )

        # A rejected write may still have committed (e.g. OUTCOME_UNKNOWN): resolve each.
        # Only documents tagged with this run count; DUPLICATE_KEY means the id was taken
        # by data that is not ours.
        for r in [r for r in self._records if not r.ok and r.error_code != "DUPLICATE_KEY"]:
            if self.resolve(r.doc_id):
                _note(f"doc {r.doc_id} was reported {r.error_code} but did commit; tracked")

        ids = [r.doc_id for r in self._records if r.ok]
        found: set[int] = set()
        for k in range(0, len(ids), 500):
            res = self.c.query(filter={"doc_id": {"$in": ids[k : k + 500]}}, limit=1000)
            found.update(d["doc_id"] for d in res["documents"])
        lost = [x for x in ids if x not in found]
        check(
            not lost,
            f"all {len(ids)} acknowledged writes from steps 5-8 are durable (0 lost)",
            f"lost: {lost[:5]}",
        )
        return f"rejoined; writes restored {restore:.2f}s after fault; {len(ids)} acked, 0 lost"

    # ── step 9 ───────────────────────────────────────────────────────────────

    def step_migration(self) -> str:
        w0, w1 = self.s.window
        src, dst = self.s.mig_source, self.s.mig_dest
        win = {"doc_id": {"$gte": w0, "$lt": w1}}
        before = self.scan(win)
        cnt0, sum0 = checksum(before)
        _note(f"window {short_range(w0, w1)} on {src}: {cnt0} docs, sha256 {sum0[:16]}…")
        owner = owner_of(self.entries(), w0)
        check(owner is not None and owner["shard_id"] == src, f"window currently owned by {src}")

        rec = self.c.migrate(from_shard=src, to_shard=dst, start=w0, end=w1, sync=False)
        mid = rec["migration_id"]
        _note(f"migration {mid} started (async): {src} → {dst}")

        # Live writes into the migrating range while it moves.
        stop = threading.Event()
        live: list[tuple[int, dict[str, Any], bool]] = []

        def live_writer() -> None:
            wc = DocStoreClient(
                router_url=self.c.router_url, api_key=self.c.api_key, timeout_s=4.0, max_retries=10
            )
            ids = sorted(d for d in self.s.expected if w0 <= d < w1)
            k = 0
            with wc:
                while not stop.is_set() and ids:
                    did = ids[k % len(ids)]
                    doc = {**self.s.expected[did], "rating": (k % 5) + 1, "live_update": k}
                    try:
                        wc.update(did, doc)
                        self.s.expected[did] = doc
                        live.append((did, doc, True))
                    except DocStoreClientError:
                        live.append((did, doc, False))
                    k += 1
                    time.sleep(0.03)

        th = threading.Thread(target=live_writer, daemon=True)
        th.start()
        try:
            final, timed_out = watch_migration(
                self.c,
                mid,
                interval=0.2,
                timeout=120,
                on_change=lambda r, t: click.echo("   " + migration_progress_line(r, t)),
            )
        finally:
            stop.set()
            th.join(timeout=30)
        check(
            not timed_out and final["state"] == "DONE",
            f"migration reached DONE (copied {final.get('docs_copied')}, replayed "
            f"{final.get('catchup_ops_replayed')} ops, write pause "
            f"{(final.get('pause_duration_s') or 0) * 1000:.0f} ms)",
            f"state {final.get('state')}: {final.get('error')}",
        )
        _note(
            f"{sum(ok for *_, ok in live)} live updates committed during the migration "
            f"({sum(not ok for *_, ok in live)} failed after retries)"
        )
        for did, _doc, ok in live:
            if not ok:  # resolve: the update may or may not have committed
                self.resolve(did)
        owner = owner_of(self.entries(), w0)
        check(
            owner is not None and owner["shard_id"] == dst,
            f"shard map now routes the window to {dst} "
            f"(epoch {owner and owner.get('ownership_epoch')})",
        )
        after = self.scan(win)
        exp = [self.s.expected[d] for d in sorted(self.s.expected) if w0 <= d < w1]
        cnt1, sum1 = checksum(after)
        cnt_e, sum_e = checksum(exp)
        _note(
            f"after: {cnt1} docs, sha256 {sum1[:16]}… · expected {cnt_e} docs, sha256 {sum_e[:16]}…"
        )
        check(
            (cnt1, sum1) == (cnt_e, sum_e),
            "window checksum after migration equals the expected state (no loss, "
            "no duplicates, live updates preserved)",
        )
        return f"{cnt1} docs {src}→{dst}, pause {(final.get('pause_duration_s') or 0):.3f}s"

    # ── step 10 ──────────────────────────────────────────────────────────────

    def step_integrity(self) -> str:
        docs = self.scan()
        got = {d["doc_id"]: d for d in docs}
        exp = self.s.expected
        missing = [i for i in exp if i not in got]
        extra = [i for i in got if i not in exp]
        diff = [i for i in exp if i in got and got[i] != exp[i]]
        c_got, s_got = checksum(docs)
        c_exp, s_exp = checksum(list(exp.values()))
        table(
            ["source", "documents", "sha256"],
            [
                ["cluster (router, primary)", c_got, s_got],
                ["expected (client model)", c_exp, s_exp],
            ],
        )
        check(
            not missing and not extra and not diff and s_got == s_exp,
            "cluster contents match the expected state exactly",
            f"missing={missing[:3]} extra={extra[:3]} different={diff[:3]}",
        )

        rows = []
        for e in self.entries():
            bounds: dict[str, Any] = {"$gte": e["range"]["start"]}
            if e["range"]["end"] <= DOC_ID_MAX:
                bounds["$lt"] = e["range"]["end"]

            def same(b: dict[str, Any] = bounds) -> tuple[tuple[int, str], tuple[int, str]] | None:
                p = checksum(self.scan({"doc_id": b}, "primary"))
                f = checksum(self.scan({"doc_id": b}, "follower"))
                return (p, f) if p == f else None

            p, f = self.wait_for(f"follower of {e['shard_id']} to converge", same, 15)
            rows.append(
                [
                    e["shard_id"],
                    short_range(e["range"]["start"], e["range"]["end"]),
                    p[0],
                    p[1][:16] + "…",
                    (f[1][:16] + "…", "green"),
                ]
            )
        table(["shard", "range", "docs", "primary sha256", "follower sha256"], rows)
        _ok(f"primary and follower checksums identical for all {len(rows)} ranges")
        return f"{c_got} docs, sha256 {s_got[:12]}…"

    # ── step 11 ──────────────────────────────────────────────────────────────

    def step_final_status(self) -> str:
        status = self.status()
        render_cluster_status(status)
        unhealthy = [
            sid
            for sid, s in status["shards"].items()
            if not s.get("lease_holder") or s.get("replica_state") != "SYNCED"
        ]
        if self.results and all(r.ok for r in self.results):
            check(
                not unhealthy,
                "every shard has a leased primary and a SYNCED follower",
                f"unhealthy: {unhealthy}",
            )
        return "all shards healthy" if not unhealthy else f"unhealthy: {unhealthy}"


def run_in_process_demo(fast: bool = True) -> None:
    """Run the repository's scripted in-process demo (scripts/demo.py)."""
    import asyncio
    import importlib.util

    from docstore.client.cli_dev import repo_root

    path = repo_root() / "scripts" / "demo.py"
    spec = importlib.util.spec_from_file_location("docstore_scripts_demo", path)
    if spec is None or spec.loader is None:
        raise DemoFailure(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    asyncio.run(module.run_demo(fast=fast))
