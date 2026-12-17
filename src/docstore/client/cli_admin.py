"""Operator commands: cluster, replication, failover, migrate, node, doctor.

Every command here calls a real endpoint:
  coordinator  GET /health, GET /admin/status, GET /shardmap, POST /admin/failover/{shard},
               POST /admin/migrate, GET /admin/migrate/{id}, GET /admin/migrations
  router       GET /health, GET /status, POST /query
  shard node   GET /health, GET /status
"""

from __future__ import annotations

import shutil

# only runs the local `docker` CLI with fixed arguments (bandit B404)
import subprocess  # nosec B404
import sys
import time
from collections.abc import Callable
from typing import Any

import click

from docstore.client.cli_support import (
    EXIT_CONFLICT,
    EXIT_ERROR,
    EXIT_INTERRUPTED,
    EXIT_NOT_FOUND,
    EXIT_OK,
    EXIT_OP_FAILED,
    EXIT_TIMEOUT,
    EXIT_UNHEALTHY,
    CLIUsageError,
    emit,
    emit_json,
    error,
    exit_code_for,
    fail,
    get_client,
    info,
    is_json,
    kv,
    node_url,
    short_range,
    state_color,
    success,
    table,
    warn,
)
from docstore.client.client import DocStoreClient, DocStoreClientError
from docstore.common.models import DOC_ID_MAX

MIGRATION_PIPELINE = [
    "PLANNED",
    "SNAPSHOT_COPY",
    "CATCHUP",
    "PAUSE",
    "FINAL_CATCHUP",
    "VERIFY",
    "CUTOVER",
    "CLEANUP",
    "DONE",
]
MIGRATION_TERMINAL = {"DONE", "ABORTED"}


# ═══════════════════════════════════════════════════════════════════════════
# Shared helpers (also used by the live demo)
# ═══════════════════════════════════════════════════════════════════════════


def map_entries(shard_map: dict[str, Any]) -> list[dict[str, Any]]:
    """Entries of a coordinator /shardmap or router /status response, sorted by range."""
    entries = shard_map.get("entries") or shard_map.get("shards") or []
    if isinstance(entries, dict):  # defensive: never a dict for these endpoints
        entries = list(entries.values())
    return sorted(entries, key=lambda e: e["range"]["start"])


def owner_of(entries: list[dict[str, Any]], doc_id: int) -> dict[str, Any] | None:
    for e in entries:
        if e["range"]["start"] <= doc_id < e["range"]["end"]:
            return e
    return None


def node_name(addr: str | None) -> str:
    if not addr:
        return "-"
    return addr.removeprefix("http://").removeprefix("https://").split(":")[0]


def shard_rows(status: dict[str, Any]) -> list[list[Any]]:
    rows = []
    for sid, s in sorted(status.get("shards", {}).items()):
        lease = (
            f"{s.get('lease_holder')} ({s.get('lease_remaining_s')}s)"
            if s.get("lease_holder")
            else ("none", "red")
        )
        ranges = ", ".join(
            short_range(r["start"], r["end"]) + f" e{r.get('epoch')}" for r in s.get("ranges", [])
        )
        rows.append(
            [
                sid,
                s.get("primary"),
                s.get("follower") or "-",
                s.get("term"),
                (s.get("replica_state"), state_color(s.get("replica_state"))),
                lease,
                ranges,
            ]
        )
    return rows


def render_cluster_status(status: dict[str, Any]) -> None:
    table(
        ["shard", "primary", "follower", "term", "replica", "lease", "ranges (epoch)"],
        shard_rows(status),
        title=f"Cluster status  (map_version {status.get('map_version')})",
    )
    nodes = status.get("nodes") or []
    if nodes:
        click.echo()
        table(
            ["node", "shard", "role", "term", "alive", "last seen"],
            [
                [
                    n.get("node_id"),
                    n.get("shard_id"),
                    (n.get("role"), "green" if n.get("role") == "primary" else None),
                    n.get("term"),
                    ("yes", "green") if n.get("alive") else ("NO", "red"),
                    f"{n.get('last_seen_seconds_ago')}s ago",
                ]
                for n in sorted(nodes, key=lambda n: (n.get("shard_id", ""), n.get("node_id", "")))
            ],
            title="Registered nodes (coordinator view)",
        )
    metrics = status.get("failover_metrics") or []
    if metrics:
        click.echo()
        table(
            ["shard", "term", "detected at", "failover_s", "read_restore_s", "write_restore_s"],
            [
                [
                    m.get("shard_id"),
                    m.get("term", "-"),
                    time.strftime("%H:%M:%S", time.localtime(m["detection_timestamp"]))
                    if m.get("detection_timestamp")
                    else "-",
                    m.get("failover_time_s", "-"),
                    m.get("read_restoration_time_s", "-"),
                    m.get("write_restoration_time_s", "-"),
                ]
                for m in metrics[-5:]
            ],
            title=f"Recent failovers (last {min(5, len(metrics))} of {len(metrics)})",
        )


def render_shard_map(data: dict[str, Any]) -> None:
    rows = [
        [
            e["shard_id"],
            e["range"]["start"],
            e["range"]["end"],
            e.get("primary"),
            e.get("follower") or "-",
            e.get("ownership_epoch"),
        ]
        for e in map_entries(data)
    ]
    table(
        ["shard", "range start (incl)", "range end (excl)", "primary", "follower", "epoch"],
        rows,
        title=f"Shard map  (map_version {data.get('map_version')})",
    )


def shard_distribution(
    client: DocStoreClient,
    entries: list[dict[str, Any]],
    filter_expr: dict[str, Any],
    read_mode: str = "primary",
) -> list[dict[str, Any]]:
    """Count matching documents in every map range with real range-pinned queries."""
    out = []
    for e in entries:
        start, end = e["range"]["start"], e["range"]["end"]
        bounds: dict[str, Any] = {"$gte": start}
        if end <= DOC_ID_MAX:
            bounds["$lt"] = end
        clause = {"doc_id": bounds}
        f = {"$and": [filter_expr, clause]} if filter_expr else clause
        res = client.query(filter=f, limit=1, read_mode=read_mode)
        out.append(
            {
                "shard_id": e["shard_id"],
                "range": {"start": start, "end": end},
                "count": int(res.get("total", 0)),
            }
        )
    return out


def fetch_nodes(client: DocStoreClient) -> list[dict[str, Any]]:
    """Every node (address, shard, expected role) from the coordinator, or the router."""
    try:
        status = client.status()
        shards = status.get("shards", {})
        nodes = []
        for sid, s in sorted(shards.items()):
            nodes.append(
                {
                    "addr": s["primary"],
                    "shard_id": sid,
                    "map_role": "primary",
                    "term": s.get("term"),
                }
            )
            if s.get("follower"):
                nodes.append(
                    {
                        "addr": s["follower"],
                        "shard_id": sid,
                        "map_role": "follower",
                        "term": s.get("term"),
                    }
                )
        return nodes
    except DocStoreClientError:
        data = client.router_status()
        seen: dict[str, dict[str, Any]] = {}
        for e in map_entries(data):
            seen.setdefault(
                e["primary"],
                {
                    "addr": e["primary"],
                    "shard_id": e["shard_id"],
                    "map_role": "primary",
                    "term": None,
                },
            )
            if e.get("follower"):
                seen.setdefault(
                    e["follower"],
                    {
                        "addr": e["follower"],
                        "shard_id": e["shard_id"],
                        "map_role": "follower",
                        "term": None,
                    },
                )
        return list(seen.values())


def probe_node(ctx: click.Context, addr: str) -> dict[str, Any]:
    url = node_url(ctx, addr)
    try:
        st = get_client(ctx).node_status(url)
        return {"addr": addr, "url": url, "reachable": True, **st}
    except DocStoreClientError as exc:
        return {
            "addr": addr,
            "url": url,
            "reachable": False,
            "error": exc.error_code or exc.message,
        }


def watch_migration(
    client: DocStoreClient,
    migration_id: str,
    *,
    interval: float = 0.5,
    timeout: float = 600.0,
    on_change: Callable[[dict[str, Any], float], None] | None = None,
) -> tuple[dict[str, Any], bool]:
    """Poll a migration until DONE/ABORTED. Returns (record, timed_out)."""
    t0 = time.monotonic()
    last_key: tuple[Any, ...] | None = None
    while True:
        rec = client.migration_status(migration_id)
        key = (rec.get("state"), rec.get("docs_copied"), rec.get("catchup_ops_replayed"))
        if key != last_key and on_change is not None:
            on_change(rec, time.monotonic() - t0)
        last_key = key
        if rec.get("state") in MIGRATION_TERMINAL:
            return rec, False
        if time.monotonic() - t0 > timeout:
            return rec, True
        time.sleep(interval)


def migration_progress_line(rec: dict[str, Any], elapsed: float) -> str:
    state = rec.get("state", "?")
    if state in MIGRATION_PIPELINE:
        i = MIGRATION_PIPELINE.index(state) + 1
        bar = "█" * i + "░" * (len(MIGRATION_PIPELINE) - i)
        step = f"{bar} {i}/{len(MIGRATION_PIPELINE)}"
    else:
        step = "aborting" if state == "ABORTING" else ""
    color = "green" if state == "DONE" else ("red" if state.startswith("ABORT") else "cyan")
    return (
        f"[{elapsed:6.1f}s] {click.style(state.ljust(13), fg=color, bold=True)} {step}  "
        f"docs_copied={rec.get('docs_copied', 0)} "
        f"catchup_ops={rec.get('catchup_ops_replayed', 0)}"
    )


def render_migration(rec: dict[str, Any]) -> None:
    kv(
        [
            ("migration_id", rec.get("migration_id")),
            ("state", (rec.get("state"), state_color(rec.get("state")))),
            ("from → to", f"{rec.get('from_shard')} → {rec.get('to_shard')}"),
            ("range", short_range(rec.get("range_start", 0), rec.get("range_end", 0))),
            ("docs_copied", rec.get("docs_copied")),
            ("catchup_ops_replayed", rec.get("catchup_ops_replayed")),
            ("pause_duration_s", rec.get("pause_duration_s")),
            ("final_cutover_epoch", rec.get("final_cutover_epoch")),
            ("error", (rec.get("error") or "-", "red" if rec.get("error") else None)),
        ],
        title="Migration",
    )


def _validate_range(from_shard: str, to_shard: str, start: int, end: int) -> None:
    if start >= end:
        raise CLIUsageError(f"--start ({start}) must be less than --end ({end})")
    if from_shard == to_shard:
        raise CLIUsageError("--from-shard and --to-shard must differ")


def _shard_status(status: dict[str, Any], shard_id: str) -> dict[str, Any]:
    shards = status.get("shards", {})
    if shard_id not in shards:
        raise CLIUsageError(
            f"unknown shard {shard_id!r}; known shards: {', '.join(sorted(shards))}"
        )
    return dict(shards[shard_id])


# ═══════════════════════════════════════════════════════════════════════════
# Commands
# ═══════════════════════════════════════════════════════════════════════════


def _status_impl(ctx: click.Context) -> None:
    try:
        result = get_client(ctx).status()
    except Exception as exc:
        fail(exc)
    emit(ctx, result, render_cluster_status)


def _shardmap_impl(ctx: click.Context, source: str) -> None:
    client = get_client(ctx)
    try:
        result = client.shard_map() if source == "coordinator" else client.router_status()
    except Exception as exc:
        fail(exc)
    emit(ctx, result, render_shard_map)


_SOURCE_OPTION = click.option(
    "--source",
    type=click.Choice(["coordinator", "router"]),
    default="coordinator",
    show_default=True,
    help="coordinator = authoritative map (admin token); router = the router's cached copy "
    "(API key).",
)


@click.command("status")
@click.pass_context
def status_cmd(ctx: click.Context) -> None:
    """Display cluster health, node statuses, and active leases (= cluster status)."""
    _status_impl(ctx)


@click.command("shardmap")
@_SOURCE_OPTION
@click.pass_context
def shardmap_cmd(ctx: click.Context, source: str) -> None:
    """Fetch current shard map topology and ownership epochs (= cluster shardmap)."""
    _shardmap_impl(ctx, source)


@click.group("cluster")
def cluster_grp() -> None:
    """Cluster-wide health, status, shard map and data distribution."""


@cluster_grp.command("status")
@click.pass_context
def cluster_status_cmd(ctx: click.Context) -> None:
    """Shards, primaries, followers, terms, replica state, leases and recent failovers."""
    _status_impl(ctx)


@cluster_grp.command("shardmap")
@_SOURCE_OPTION
@click.pass_context
def cluster_shardmap_cmd(ctx: click.Context, source: str) -> None:
    """Key-range → shard ownership with ownership epochs."""
    _shardmap_impl(ctx, source)


def health_checks(ctx: click.Context) -> list[dict[str, Any]]:
    """Router, coordinator and per-shard checks. Each: {check, status, detail}."""
    client = get_client(ctx)
    checks: list[dict[str, Any]] = []

    def add(check: str, status: str, detail: str, hint: str = "") -> None:
        checks.append({"check": check, "status": status, "detail": detail, "hint": hint})

    router_version = None
    try:
        h = client.router_health()
        router_version = h.get("map_version")
        add("router", "PASS", f"{client.router_url} map_version={router_version}")
    except DocStoreClientError as exc:
        add("router", "FAIL", f"{client.router_url}: {exc.message}", "start the cluster: make up")
    try:
        client.coordinator_health()
        add("coordinator", "PASS", client.coordinator_url)
    except DocStoreClientError as exc:
        add(
            "coordinator",
            "FAIL",
            f"{client.coordinator_url}: {exc.message}",
            "start the cluster: make up",
        )
        return checks
    try:
        status = client.status()
    except DocStoreClientError as exc:
        add("admin status", "FAIL", exc.message, "set ADMIN_TOKEN or pass --env-file .env")
        return checks
    coord_version = status.get("map_version")
    if router_version is not None and router_version != coord_version:
        add(
            "router map",
            "WARN",
            f"router map_version={router_version}, coordinator={coord_version}",
            "the router reloads its map lazily on the next stale-routing response",
        )
    for sid, s in sorted(status.get("shards", {}).items()):
        if not s.get("lease_holder"):
            add(
                f"{sid} primary",
                "FAIL",
                f"no lease holder (map primary {s.get('primary')}): writes are unavailable",
                "check the shard's nodes: docstore node status; docstore doctor",
            )
        else:
            add(
                f"{sid} primary",
                "PASS",
                f"{s['lease_holder']} term={s.get('term')} lease={s.get('lease_remaining_s')}s",
            )
        rs = s.get("replica_state")
        if rs == "SYNCED":
            add(f"{sid} replication", "PASS", f"follower {s.get('follower')} SYNCED")
        else:
            add(
                f"{sid} replication",
                "WARN" if rs == "CATCHING_UP" else "FAIL",
                f"follower {s.get('follower')} is {rs}",
                "writes need a SYNCED follower; restart the follower node if it is down",
            )
    return checks


def render_checks(checks: list[dict[str, Any]], title: str) -> None:
    table(
        ["check", "status", "detail"],
        [[c["check"], (c["status"], state_color(c["status"])), c["detail"]] for c in checks],
        title=title,
    )
    hints = [c for c in checks if c["status"] != "PASS" and c.get("hint")]
    for c in hints:
        click.echo(click.style(f"  → {c['check']}: {c['hint']}", fg="yellow"))


def _finish_checks(ctx: click.Context, checks: list[dict[str, Any]], title: str) -> None:
    healthy = not any(c["status"] == "FAIL" for c in checks)
    emit(ctx, {"healthy": healthy, "checks": checks}, lambda d: render_checks(d["checks"], title))
    if not healthy:
        if not is_json(ctx):
            error("cluster is NOT healthy")
        sys.exit(EXIT_UNHEALTHY)
    if not is_json(ctx):
        n_warn = sum(c["status"] == "WARN" for c in checks)
        success("cluster is healthy" + (f" ({n_warn} warning(s))" if n_warn else ""))


@cluster_grp.command("health")
@click.pass_context
def cluster_health_cmd(ctx: click.Context) -> None:
    """Liveness of router and coordinator, plus primary lease and replication per shard.

    Exits 10 if any check fails.
    """
    _finish_checks(ctx, health_checks(ctx), "Cluster health")


@cluster_grp.command("distribution")
@click.option("--filter", "-q", "filter_expr", default="{}", help="Only count matching docs.")
@click.option(
    "--read-mode", type=click.Choice(["primary", "follower"]), default="primary", show_default=True
)
@click.pass_context
def cluster_distribution_cmd(ctx: click.Context, filter_expr: str, read_mode: str) -> None:
    """Number of documents per shard range (range-pinned queries through the router)."""
    from docstore.client.cli import json_obj

    f = json_obj(filter_expr, "--filter")
    client = get_client(ctx)
    try:
        try:
            entries = map_entries(client.shard_map())
        except DocStoreClientError:
            entries = map_entries(client.router_status())
        dist = shard_distribution(client, entries, f, read_mode)
    except Exception as exc:
        fail(exc)
    total = sum(d["count"] for d in dist)

    def render(d: dict[str, Any]) -> None:
        per_shard: dict[str, int] = {}
        for r in d["ranges"]:
            per_shard[r["shard_id"]] = per_shard.get(r["shard_id"], 0) + r["count"]
        table(
            ["shard", "range", "docs", "share"],
            [
                [
                    r["shard_id"],
                    short_range(r["range"]["start"], r["range"]["end"]),
                    r["count"],
                    f"{100 * r['count'] / total:5.1f}% " + "▇" * round(20 * r["count"] / total)
                    if total
                    else "-",
                ]
                for r in d["ranges"]
            ],
            title="Distribution by range",
        )
        info(
            "per shard: "
            + ", ".join(f"{k}={v}" for k, v in sorted(per_shard.items()))
            + f"  total={total}"
        )

    emit(ctx, {"ranges": dist, "total": total}, render)


def _seq_cell(addr: str | None, seq: int | None, role: str | None) -> str:
    return f"{node_name(addr)} ({seq if seq is not None else role})"


@click.command("replication")
@click.argument("shard_id", required=False)
@click.option("--check", is_flag=True, help="Exit 10 unless every follower is SYNCED with lag 0.")
@click.pass_context
def replication_cmd(ctx: click.Context, shard_id: str | None, check: bool) -> None:
    """Replication state per shard: term, sequence numbers and follower lag.

    Combines the coordinator's view (replica state) with each node's own /status
    (last applied seq, follower acked seq).
    """
    client = get_client(ctx)
    try:
        status = client.status()
    except Exception as exc:
        fail(exc)
    shards = status.get("shards", {})
    if shard_id:
        shards = {shard_id: _shard_status(status, shard_id)}
    rows = []
    for sid, s in sorted(shards.items()):
        p = probe_node(ctx, s["primary"])
        f = probe_node(ctx, s["follower"]) if s.get("follower") else None
        p_seq = p.get("last_applied_seq") if p["reachable"] else None
        f_seq = f.get("last_applied_seq") if f and f["reachable"] else None
        lag = (p_seq - f_seq) if p_seq is not None and f_seq is not None else None
        rows.append(
            {
                "shard_id": sid,
                "term": s.get("term"),
                "replica_state": s.get("replica_state"),
                "degraded": s.get("degraded"),
                "primary": s["primary"],
                "primary_seq": p_seq,
                "primary_role": p.get("role") if p["reachable"] else "UNREACHABLE",
                "follower": s.get("follower"),
                "follower_seq": f_seq,
                "follower_role": (
                    f.get("role") if f and f["reachable"] else ("UNREACHABLE" if f else None)
                ),
                "follower_acked_seq": p.get("follower_acked_seq"),
                "follower_state_at_primary": p.get("follower_state"),
                "lag_ops": lag,
            }
        )

    def render(rs: list[dict[str, Any]]) -> None:
        table(
            ["shard", "term", "replica", "primary (seq)", "follower (seq)", "acked", "lag"],
            [
                [
                    r["shard_id"],
                    r["term"],
                    (r["replica_state"], state_color(r["replica_state"])),
                    _seq_cell(r["primary"], r["primary_seq"], r["primary_role"]),
                    _seq_cell(r["follower"], r["follower_seq"], r["follower_role"]),
                    r["follower_acked_seq"] if r["follower_acked_seq"] is not None else "-",
                    (
                        r["lag_ops"] if r["lag_ops"] is not None else "?",
                        "green" if r["lag_ops"] == 0 else "yellow",
                    ),
                ]
                for r in rs
            ],
            title="Replication",
        )

    emit(ctx, rows, render)
    if check and any(r["replica_state"] != "SYNCED" or r["lag_ops"] not in (0,) for r in rows):
        if not is_json(ctx):
            error("replication check failed")
        sys.exit(EXIT_UNHEALTHY)


@click.command("failover")
@click.argument("shard_id")
@click.option(
    "--force",
    is_flag=True,
    help="Promote even a follower known to be unsynced (MAY LOSE COMMITTED WRITES).",
)
@click.option("--yes", "-y", is_flag=True, help="Do not ask for confirmation.")
@click.option(
    "--wait",
    "wait_s",
    type=click.FloatRange(min=0),
    default=20.0,
    show_default=True,
    help="Seconds to wait for the new primary to hold a lease.",
)
@click.pass_context
def failover_cmd(ctx: click.Context, shard_id: str, force: bool, yes: bool, wait_s: float) -> None:
    """Manually promote SHARD_ID's follower to primary (coordinator /admin/failover).

    The current primary is fenced by a term increment. Shows primary, follower and
    term before and after, then the resulting cluster status.

    \b
    Example:
      docstore failover shard1 --yes
    """
    from docstore.client.cli_support import confirm_or_abort

    client = get_client(ctx)
    try:
        before = _shard_status(client.status(), shard_id)
    except click.ClickException:
        raise
    except Exception as exc:
        fail(exc)
    if not is_json(ctx):
        kv(
            [
                ("primary", before.get("primary")),
                ("follower", before.get("follower")),
                ("term", before.get("term")),
                (
                    "replica",
                    (before.get("replica_state"), state_color(before.get("replica_state"))),
                ),
            ],
            title=f"Before failover: {shard_id}",
        )
    prompt = (
        f"Fail over {shard_id}: demote {before.get('primary')} and promote "
        f"{before.get('follower')}?"
    )
    if force:
        prompt += " (--force: committed writes may be lost)"
    confirm_or_abort(ctx, prompt, yes)

    t0 = time.monotonic()
    try:
        response = client.failover(shard_id, force=force)
    except DocStoreClientError as exc:
        if exc.error_code == "FAILOVER_FAILED":
            error(f"Error: {exc.message} (FAILOVER_FAILED)")
            click.echo(
                click.style(
                    "  hint: the follower may be unsynced or unreachable — see "
                    "`docstore replication`; `--force` overrides the sync check",
                    dim=True,
                ),
                err=True,
            )
            sys.exit(EXIT_OP_FAILED)
        fail(exc)

    after: dict[str, Any] = before
    status: dict[str, Any] = {}
    deadline = t0 + wait_s
    while True:
        try:
            status = client.status()
            after = dict(status["shards"][shard_id])
        except (DocStoreClientError, KeyError):
            pass
        if (
            after.get("term", 0) > before.get("term", 0) and after.get("lease_holder")
        ) or time.monotonic() > deadline:
            break
        time.sleep(0.25)
    elapsed = round(time.monotonic() - t0, 3)
    result = {
        "shard_id": shard_id,
        "response": response,
        "before": before,
        "after": after,
        "elapsed_s": elapsed,
    }

    def render(r: dict[str, Any]) -> None:
        b, a = r["before"], r["after"]
        click.echo()
        table(
            ["", "before", "after"],
            [
                ["primary", b.get("primary"), (a.get("primary"), "green")],
                ["follower", b.get("follower"), a.get("follower")],
                ["term", b.get("term"), (a.get("term"), "green")],
                [
                    "replica",
                    b.get("replica_state"),
                    (a.get("replica_state"), state_color(a.get("replica_state"))),
                ],
                [
                    "lease holder",
                    b.get("lease_holder") or "-",
                    a.get("lease_holder") or ("none", "red"),
                ],
            ],
            title=f"Failover {shard_id}",
        )
        click.echo()
        if status:
            render_cluster_status(status)

    emit(ctx, result, render)
    if after.get("term", 0) <= before.get("term", 0) or not after.get("lease_holder"):
        warn(
            f"promotion requested but {shard_id} has no lease-holding primary with a new term "
            f"after {wait_s}s; check `docstore cluster status`"
        )
        sys.exit(EXIT_TIMEOUT)
    if not is_json(ctx):
        success(
            f"{shard_id}: {before.get('primary')} → {after.get('primary')}, "
            f"term {before.get('term')} → {after.get('term')} in {elapsed}s"
        )


# ── migrate ───────────────────────────────────────────────────────────────────


def _report_failed_migration(
    client: DocStoreClient,
    exc: DocStoreClientError,
    from_shard: str,
    to_shard: str,
    start: int,
    end: int,
) -> None:
    error(f"Error: migration failed: {exc.message} ({exc.error_code or 'ERROR'})")
    try:
        matches = [
            m
            for m in client.list_migrations()
            if m.get("from_shard") == from_shard
            and m.get("to_shard") == to_shard
            and m.get("range_start") == start
            and m.get("range_end") == end
        ]
    except DocStoreClientError:
        matches = []
    if matches:
        rec = max(matches, key=lambda m: m.get("created_at", 0))
        click.echo(
            f"  migration_id: {rec.get('migration_id')}  state: {rec.get('state')}  "
            f"error: {rec.get('error') or '-'}",
            err=True,
        )
        click.echo(
            click.style(
                f"  inspect with: docstore migrate status {rec.get('migration_id')}", dim=True
            ),
            err=True,
        )


def _start_migration(
    ctx: click.Context,
    from_shard: str,
    to_shard: str,
    start: int,
    end: int,
    sync: bool,
) -> dict[str, Any]:
    _validate_range(from_shard, to_shard, start, end)
    client = get_client(ctx)
    try:
        return client.migrate(
            from_shard=from_shard, to_shard=to_shard, start=start, end=end, sync=sync
        )
    except DocStoreClientError as exc:
        if exc.error_code == "MIGRATION_FAILED" or (exc.status_code or 0) >= 500:
            _report_failed_migration(client, exc, from_shard, to_shard, start, end)
            sys.exit(EXIT_OP_FAILED)
        fail(exc)
    except Exception as exc:
        fail(exc)


def _migration_exit(rec: dict[str, Any]) -> None:
    if rec.get("state") != "DONE":
        error(
            f"migration {rec.get('migration_id')} ended in {rec.get('state')}: "
            f"{rec.get('error') or 'no error recorded'}"
        )
        sys.exit(EXIT_OP_FAILED)


def _do_watch(ctx: click.Context, migration_id: str, interval: float, timeout: float) -> None:
    client = get_client(ctx)
    quiet = is_json(ctx)

    def on_change(rec: dict[str, Any], elapsed: float) -> None:
        if not quiet:
            click.echo(migration_progress_line(rec, elapsed), err=True)

    try:
        rec, timed_out = watch_migration(
            client, migration_id, interval=interval, timeout=timeout, on_change=on_change
        )
    except KeyboardInterrupt:
        warn(
            f"stopped watching; migration {migration_id} continues on the coordinator. "
            f"Resume with: docstore migrate watch {migration_id}"
        )
        sys.exit(EXIT_INTERRUPTED)
    except Exception as exc:
        fail(exc)
    emit(ctx, rec, render_migration)
    if timed_out:
        warn(f"timed out after {timeout}s in state {rec.get('state')}; the migration continues")
        sys.exit(EXIT_TIMEOUT)
    _migration_exit(rec)
    if not quiet:
        success(
            f"migration {migration_id} DONE: {rec.get('docs_copied')} doc(s) copied, "
            f"write pause {round(rec.get('pause_duration_s') or 0, 3)}s"
        )


_RANGE_OPTIONS = [
    click.option("--from-shard", type=str, help="Source shard ID"),
    click.option("--to-shard", type=str, help="Destination shard ID"),
    click.option("--start", type=click.IntRange(0, DOC_ID_MAX), help="Key range inclusive start"),
    click.option("--end", type=click.IntRange(1, DOC_ID_MAX + 1), help="Key range exclusive end"),
]


def _range_options(f: Any) -> Any:
    for opt in reversed(_RANGE_OPTIONS):
        f = opt(f)
    return f


@click.group("migrate", invoke_without_command=True)
@_range_options
@click.option(
    "--sync/--no-sync", default=True, help="Legacy form only: wait for migration to complete"
)
@click.pass_context
def migrate_grp(
    ctx: click.Context,
    from_shard: str | None,
    to_shard: str | None,
    start: int | None,
    end: int | None,
    sync: bool,
) -> None:
    """Live key-range migration between shards.

    \b
    Subcommands:
      start   begin a migration (async by default; --watch to follow it)
      status  show one migration
      list    list all migrations
      watch   follow a migration until DONE/ABORTED
    \b
    Legacy form (still supported, synchronous by default):
      docstore migrate --from-shard shard0 --to-shard shard1 --start 0 --end 1000
    """
    legacy = [from_shard, to_shard, start, end]
    if ctx.invoked_subcommand is not None:
        if any(v is not None for v in legacy):
            raise CLIUsageError(
                "put --from-shard/--to-shard/--start/--end after the subcommand, "
                f"e.g. `docstore migrate {ctx.invoked_subcommand} --from-shard ...`"
            )
        return
    if all(v is None for v in legacy):
        click.echo(ctx.get_help())
        return
    missing = [
        n
        for n, v in zip(["--from-shard", "--to-shard", "--start", "--end"], legacy, strict=True)
        if v is None
    ]
    if missing:
        raise CLIUsageError(f"missing option(s): {', '.join(missing)}")
    assert from_shard and to_shard and start is not None and end is not None
    if sync and not is_json(ctx):
        info(f"migrating {short_range(start, end)} {from_shard} → {to_shard} (waiting)…")
    result = _start_migration(ctx, from_shard, to_shard, start, end, sync)
    emit(ctx, result, render_migration)
    if sync and result.get("state") not in (None, "DONE"):
        _migration_exit(result)


@migrate_grp.command("start")
@click.option("--from-shard", required=True, type=str, help="Source shard ID")
@click.option("--to-shard", required=True, type=str, help="Destination shard ID")
@click.option(
    "--start", required=True, type=click.IntRange(0, DOC_ID_MAX), help="Key range inclusive start"
)
@click.option(
    "--end", required=True, type=click.IntRange(1, DOC_ID_MAX + 1), help="Key range exclusive end"
)
@click.option("--watch", "watch_flag", is_flag=True, help="Follow progress until it finishes.")
@click.option("--interval", type=click.FloatRange(min=0.05), default=0.5, show_default=True)
@click.option(
    "--timeout",
    "watch_timeout",
    type=click.FloatRange(min=1),
    default=600.0,
    show_default=True,
    help="Seconds to watch before giving up (with --watch).",
)
@click.pass_context
def migrate_start_cmd(
    ctx: click.Context,
    from_shard: str,
    to_shard: str,
    start: int,
    end: int,
    watch_flag: bool,
    interval: float,
    watch_timeout: float,
) -> None:
    """Start moving [START, END) from one shard to another (returns immediately).

    \b
    Example:
      docstore migrate start --from-shard shard0 --to-shard shard1 --start 0 --end 1000 --watch
    """
    result = _start_migration(ctx, from_shard, to_shard, start, end, sync=False)
    mid = result.get("migration_id")
    if not watch_flag:

        def render(r: dict[str, Any]) -> None:
            success(f"migration {mid} planned: {short_range(start, end)} {from_shard} → {to_shard}")
            info(f"follow it with: docstore migrate watch {mid}")

        emit(ctx, result, render)
        return
    if not is_json(ctx):
        success(f"migration {mid} started")
    _do_watch(ctx, str(mid), interval, watch_timeout)


@migrate_grp.command("status")
@click.argument("migration_id")
@click.pass_context
def migrate_status_cmd(ctx: click.Context, migration_id: str) -> None:
    """Show one migration record (state, docs copied, pause time, error)."""
    try:
        rec = get_client(ctx).migration_status(migration_id)
    except Exception as exc:
        fail(exc)
    emit(ctx, rec, render_migration)


@migrate_grp.command("list")
@click.option("--state", default=None, help="Only show migrations in this state (e.g. DONE).")
@click.pass_context
def migrate_list_cmd(ctx: click.Context, state: str | None) -> None:
    """List every migration known to the coordinator (oldest first)."""
    try:
        recs = get_client(ctx).list_migrations()
    except Exception as exc:
        fail(exc)
    recs = sorted(recs, key=lambda m: m.get("created_at", 0))
    if state:
        recs = [m for m in recs if m.get("state") == state.upper()]

    def render(rs: list[dict[str, Any]]) -> None:
        table(
            ["migration_id", "from → to", "range", "state", "docs", "pause_s", "error"],
            [
                [
                    m.get("migration_id"),
                    f"{m.get('from_shard')} → {m.get('to_shard')}",
                    short_range(m.get("range_start", 0), m.get("range_end", 0)),
                    (m.get("state"), state_color(m.get("state"))),
                    m.get("docs_copied"),
                    round(m.get("pause_duration_s") or 0, 3),
                    m.get("error") or "",
                ]
                for m in rs
            ],
            title="Migrations",
        )

    emit(ctx, recs, render)


@migrate_grp.command("watch")
@click.argument("migration_id")
@click.option(
    "--interval",
    type=click.FloatRange(min=0.05),
    default=0.5,
    show_default=True,
    help="Polling interval in seconds.",
)
@click.option(
    "--timeout",
    "watch_timeout",
    type=click.FloatRange(min=1),
    default=600.0,
    show_default=True,
    help="Give up (exit 124) after this many seconds.",
)
@click.pass_context
def migrate_watch_cmd(
    ctx: click.Context, migration_id: str, interval: float, watch_timeout: float
) -> None:
    """Follow a migration through its states until DONE (exit 0) or ABORTED (exit 9)."""
    _do_watch(ctx, migration_id, interval, watch_timeout)


# ── node ──────────────────────────────────────────────────────────────────────


@click.group("node")
def node_grp() -> None:
    """Inspect individual shard nodes directly."""


@node_grp.command("status")
@click.argument("nodes", nargs=-1)
@click.pass_context
def node_status_cmd(ctx: click.Context, nodes: tuple[str, ...]) -> None:
    """Role, term, applied seq, doc count and lease of shard nodes.

    NODES are host:port addresses or node names from the shard map (e.g.
    shard0-primary). Without NODES every node in the map is shown. Exits 10 if any
    node is unreachable.

    \b
    Examples:
      docstore node status
      docstore node status shard1-follower
      docstore node status 127.0.0.1:8202
    """
    client = get_client(ctx)
    try:
        known = fetch_nodes(client)
    except Exception as exc:
        if not nodes:
            fail(exc)
        known = []
    by_name = {node_name(n["addr"]): n for n in known}
    targets: list[dict[str, Any]] = []
    for n in nodes:
        if n in by_name:
            targets.append(by_name[n])
        elif ":" in n:
            targets.append({"addr": n, "shard_id": None, "map_role": None, "term": None})
        else:
            raise CLIUsageError(f"unknown node {n!r}; known: {', '.join(sorted(by_name)) or '-'}")
    if not nodes:
        targets = known
    results = []
    for t in targets:
        r = probe_node(ctx, t["addr"])
        r["map_role"] = t.get("map_role")
        r["coordinator_term"] = t.get("term")
        results.append(r)

    def render(rs: list[dict[str, Any]]) -> None:
        rows = []
        for r in rs:
            if not r["reachable"]:
                rows.append(
                    [
                        node_name(r["addr"]),
                        r.get("shard_id") or "-",
                        ("UNREACHABLE", "red"),
                        "-",
                        "-",
                        "-",
                        "-",
                        "-",
                        r["url"],
                    ]
                )
                continue
            role_ok = r.get("map_role") in (None, r.get("role"))
            rows.append(
                [
                    r.get("node_id"),
                    r.get("shard_id"),
                    (r.get("role"), "green" if role_ok else "red"),
                    r.get("term"),
                    r.get("last_applied_seq"),
                    r.get("doc_count"),
                    r.get("lease_remaining_s"),
                    r.get("replication_lag")
                    if r.get("replication_lag") is not None
                    else r.get("follower_state", "-"),
                    r["url"],
                ]
            )
        table(
            ["node", "shard", "role", "term", "seq", "docs", "lease_s", "lag/follower", "url"],
            rows,
            title="Nodes",
        )

    emit(ctx, results, render)
    if any(not r["reachable"] for r in results):
        if not is_json(ctx):
            warn(
                "some nodes are unreachable (shard ports must be reachable from this machine; "
                "see --node-host)"
            )
        sys.exit(EXIT_UNHEALTHY)


# ── doctor ────────────────────────────────────────────────────────────────────


def docker_containers(prefix: str = "docstore-") -> list[dict[str, str]] | None:
    """docker ps -a for the cluster's containers, or None when docker is unavailable."""
    docker = shutil.which("docker")
    if not docker:
        return None
    try:
        # fixed argv, no shell (bandit B603)
        out = subprocess.run(  # noqa: S603  # nosec B603
            [
                docker,
                "ps",
                "-a",
                "--filter",
                f"name={prefix}",
                "--format",
                "{{.Names}}\t{{.State}}\t{{.Status}}",
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    rows = []
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) == 3:
            rows.append({"name": parts[0], "state": parts[1], "status": parts[2]})
    return rows


@click.command("doctor")
@click.option(
    "--container-prefix",
    default="docstore-",
    show_default=True,
    help="Docker container name prefix of the cluster.",
)
@click.pass_context
def doctor_cmd(ctx: click.Context, container_prefix: str) -> None:
    """Diagnose configuration, connectivity, auth, leases, replication, nodes,
    migrations and Docker containers, with a fix for every problem found.

    Exits 10 if any check fails.
    """
    client = get_client(ctx)
    checks: list[dict[str, Any]] = []

    def add(check: str, status: str, detail: str, hint: str = "") -> None:
        checks.append({"check": check, "status": status, "detail": detail, "hint": hint})

    add(
        "api key",
        "PASS" if client.api_key else "WARN",
        "set" if client.api_key else "CLIENT_API_KEY not set",
        "" if client.api_key else "export CLIENT_API_KEY or pass --env-file .env",
    )
    add(
        "admin token",
        "PASS" if client.admin_token else "WARN",
        "set" if client.admin_token else "ADMIN_TOKEN not set",
        "" if client.admin_token else "export ADMIN_TOKEN or pass --env-file .env",
    )

    checks.extend(health_checks(ctx))
    router_ok = any(c["check"] == "router" and c["status"] == "PASS" for c in checks)
    if router_ok:
        try:
            client.router_status()
            add("router auth", "PASS", "API key accepted")
        except DocStoreClientError as exc:
            add("router auth", "FAIL", exc.message, "CLIENT_API_KEY must match the cluster's .env")

    containers = docker_containers(container_prefix)
    running = {c["name"] for c in containers or [] if c["state"] == "running"}
    try:
        status = client.status()
    except DocStoreClientError:
        status = None
    if status is not None:
        for n in fetch_nodes(client):
            r = probe_node(ctx, n["addr"])
            label = f"node {node_name(n['addr'])}"
            if not r["reachable"]:
                cname = f"{container_prefix}{node_name(n['addr'])}"
                if cname in running:
                    hint = (
                        f"{cname} is running but its port is not reachable from this host: "
                        "publish the shard ports (docker compose -f docker/docker-compose.yml "
                        "up -d) or pass --node-host"
                    )
                else:
                    hint = f"start it: docker start {cname}"
                add(label, "FAIL", f"{r['url']} unreachable ({r.get('error')})", hint)
                continue
            problems = []
            if not r.get("ready"):
                problems.append("not ready (recovering)")
            if r.get("role") != n["map_role"]:
                problems.append(f"role {r.get('role')} but map says {n['map_role']}")
            if n.get("term") is not None and r.get("term") != n["term"]:
                problems.append(f"term {r.get('term')} != coordinator term {n['term']}")
            if problems:
                add(
                    label,
                    "WARN",
                    "; ".join(problems),
                    "usually transient after a failover; re-run in a few seconds",
                )
            else:
                add(
                    label,
                    "PASS",
                    f"{r.get('role')} term={r.get('term')} "
                    f"seq={r.get('last_applied_seq')} docs={r.get('doc_count')}",
                )
        try:
            migs = client.list_migrations()
            active = [m for m in migs if m.get("state") not in MIGRATION_TERMINAL]
            aborted = [m for m in migs if m.get("state") == "ABORTED"]
            if active:
                add(
                    "migrations",
                    "WARN",
                    f"{len(active)} in progress: "
                    + ", ".join(f"{m['migration_id'][:8]}…={m['state']}" for m in active),
                    "follow with: docstore migrate watch <id>",
                )
            else:
                add(
                    "migrations",
                    "PASS",
                    f"{len(migs)} total, none in progress"
                    + (f", {len(aborted)} aborted" if aborted else ""),
                )
        except DocStoreClientError as exc:
            add("migrations", "WARN", exc.message)

    if containers is None:
        add("docker", "INFO", "docker CLI unavailable; container checks skipped")
    elif not containers:
        add("docker", "INFO", f"no containers named {container_prefix}*")
    else:
        for c in containers:
            if c["state"] == "running":
                ok = "unhealthy" not in c["status"]
                add(
                    f"container {c['name']}",
                    "PASS" if ok else "WARN",
                    c["status"],
                    "" if ok else f"docker logs {c['name']}",
                )
            else:
                add(f"container {c['name']}", "FAIL", c["status"], f"docker start {c['name']}")

    _finish_checks(ctx, checks, "Docstore doctor")


def register(cli: click.Group) -> None:
    for cmd in (
        status_cmd,
        shardmap_cmd,
        cluster_grp,
        replication_cmd,
        failover_cmd,
        migrate_grp,
        node_grp,
        doctor_cmd,
    ):
        cli.add_command(cmd)


__all__ = [
    "EXIT_CONFLICT",
    "EXIT_ERROR",
    "EXIT_NOT_FOUND",
    "EXIT_OK",
    "emit_json",
    "exit_code_for",
    "fetch_nodes",
    "map_entries",
    "owner_of",
    "probe_node",
    "register",
    "render_cluster_status",
    "render_shard_map",
    "shard_distribution",
    "watch_migration",
]
