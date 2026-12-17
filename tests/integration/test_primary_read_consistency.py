"""Regression tests: a primary read is never silently served by a follower.

After a failover the router's cached shard map can still name the demoted node as
primary. The shard must refuse an explicit primary read with NOT_PRIMARY, and the router
must reload its map and retry, so the read is answered by the real primary.

Topology used here (shard0 only matters; shard1/shard2 are plain primaries):
  node A  127.0.0.1:8200  shard0  (primary before failover, follower after)
  node B  127.0.0.1:8210  shard0  (follower before failover, primary after)
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from asgi_lifespan import LifespanManager
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from docstore.common.auth import CLIENT_KEY_HEADER
from docstore.common.config import Settings
from docstore.common.models import NodeRole, ShardMap
from docstore.router.app import build_router_app
from docstore.router.shard_map import (
    _S1,
    _S2,
    KEY_SPACE_END,
    ShardMapManager,
    create_default_3_shard_map,
)
from docstore.shard.app import ShardRangeConfig, build_app

pytestmark = pytest.mark.integration

SECRET = "a" * 32
ADMIN = "b" * 32
CLIENT_KEY = "c" * 16
HEADERS = {CLIENT_KEY_HEADER: CLIENT_KEY}

A_ADDR = "127.0.0.1:8200"
B_ADDR = "127.0.0.1:8210"
DOC_ID = 100  # owned by shard0


def _settings(tmp: Path, name: str) -> Settings:
    d = tmp / name
    d.mkdir(parents=True, exist_ok=True)
    return Settings(
        CLUSTER_SECRET=SECRET,
        ADMIN_TOKEN=ADMIN,
        CLIENT_API_KEY=CLIENT_KEY,
        DATA_DIR=str(d),
        STANDALONE_MODE=True,
    )


def _map(version: int, primary0: str, follower0: str) -> ShardMap:
    return create_default_3_shard_map(
        map_version=version,
        primaries=[primary0, "127.0.0.1:8201", "127.0.0.1:8202"],
        followers=[follower0, None, None],
    )


def _seed(app: FastAPI, doc: dict[str, Any]) -> None:
    app.state.node.engine.apply(
        {
            "seq": 1,
            "term": 1,
            "op": "insert",
            "doc_id": doc["doc_id"],
            "request_id": "seed-1",
            "payload": dict(doc),
        }
    )


def _code(resp: Any) -> str | None:
    data = resp.json()
    detail = data.get("detail")
    return data.get("error_code") or (
        detail.get("error_code") if isinstance(detail, dict) else None
    )


@asynccontextmanager
async def _cluster(
    tmp: Path, *, a_role: NodeRole, b_role: NodeRole
) -> AsyncIterator[tuple[FastAPI, FastAPI, dict[str, ASGITransport]]]:
    r0 = [ShardRangeConfig(start=0, end=_S1, ownership_epoch=1)]
    r1 = [ShardRangeConfig(start=_S1, end=_S2, ownership_epoch=1)]
    r2 = [ShardRangeConfig(start=_S2, end=KEY_SPACE_END, ownership_epoch=1)]
    inf = float("inf")
    app_a = build_app(
        _settings(tmp, "a"), node_id="node-a", shard_id="shard0", ranges=r0,
        role=a_role, lease_expires_at=inf,
    )  # fmt: skip
    app_b = build_app(
        _settings(tmp, "b"), node_id="node-b", shard_id="shard0", ranges=r0,
        role=b_role, lease_expires_at=inf,
    )  # fmt: skip
    app_1 = build_app(
        _settings(tmp, "s1"), node_id="node1", shard_id="shard1", ranges=r1, lease_expires_at=inf
    )
    app_2 = build_app(
        _settings(tmp, "s2"), node_id="node2", shard_id="shard2", ranges=r2, lease_expires_at=inf
    )
    async with (
        LifespanManager(app_a),
        LifespanManager(app_b),
        LifespanManager(app_1),
        LifespanManager(app_2),
    ):
        doc = {"doc_id": DOC_ID, "name": "replicated"}
        _seed(app_a, doc)
        _seed(app_b, doc)
        transports = {
            A_ADDR: ASGITransport(app=app_a),
            B_ADDR: ASGITransport(app=app_b),
            "127.0.0.1:8201": ASGITransport(app=app_1),
            "127.0.0.1:8202": ASGITransport(app=app_2),
        }
        yield app_a, app_b, transports


@asynccontextmanager
async def _router(
    tmp: Path,
    transports: dict[str, ASGITransport],
    *,
    cached: ShardMap,
    on_disk: ShardMap,
) -> AsyncIterator[tuple[AsyncClient, ShardMapManager]]:
    mgr = ShardMapManager(path=tmp / "shard_map.json")
    mgr.save(on_disk)
    app = build_router_app(_settings(tmp, "router"), mgr, shard_transports=transports)
    mgr._shard_map = cached  # what the router believes before any refresh
    async with LifespanManager(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://router") as c:
            yield c, mgr


# ── 1. Normal primary reads ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_normal_primary_read_served_by_primary(tmp_path: Path) -> None:
    async with _cluster(tmp_path, a_role=NodeRole.PRIMARY, b_role=NodeRole.FOLLOWER) as (
        _a,
        _b,
        tr,
    ):
        m = _map(1, A_ADDR, B_ADDR)
        async with _router(tmp_path, tr, cached=m, on_disk=m) as (client, mgr):
            for path in (f"/doc/{DOC_ID}", f"/doc/{DOC_ID}?read_mode=primary"):
                r = await client.get(path, headers=HEADERS)
                assert r.status_code == 200, r.text
                assert r.json()["meta"]["served_by"] == "primary"
            assert mgr.shard_map.map_version == 1  # no refresh needed


# ── 2. Explicit follower reads keep working ───────────────────────────────────


@pytest.mark.asyncio
async def test_explicit_follower_read_still_served_by_follower(tmp_path: Path) -> None:
    async with _cluster(tmp_path, a_role=NodeRole.PRIMARY, b_role=NodeRole.FOLLOWER) as (
        _a,
        _b,
        tr,
    ):
        m = _map(1, A_ADDR, B_ADDR)
        async with _router(tmp_path, tr, cached=m, on_disk=m) as (client, _mgr):
            r = await client.get(f"/doc/{DOC_ID}?read_mode=follower", headers=HEADERS)
            assert r.status_code == 200, r.text
            assert r.json()["meta"]["served_by"] == "follower"

            q = await client.post(
                "/query", json={"filter": {"doc_id": DOC_ID}, "read_mode": "follower"},
                headers=HEADERS,
            )  # fmt: skip
            assert q.status_code == 200, q.text
            assert q.json()["meta"]["served_by"] == "follower"
            assert [d["doc_id"] for d in q.json()["documents"]] == [DOC_ID]


# ── 3 + 5. Primary read immediately after failover: refresh, then retry ──────


@pytest.mark.asyncio
async def test_primary_read_after_failover_refreshes_map_and_retries(tmp_path: Path) -> None:
    # Failover happened: A demoted, B promoted, coordinator map (on disk) says primary=B,
    # but the router still caches the old map (primary=A).
    async with _cluster(tmp_path, a_role=NodeRole.FOLLOWER, b_role=NodeRole.PRIMARY) as (
        _a,
        _b,
        tr,
    ):
        stale, fresh = _map(1, A_ADDR, B_ADDR), _map(2, B_ADDR, A_ADDR)
        async with _router(tmp_path, tr, cached=stale, on_disk=fresh) as (client, mgr):
            r = await client.get(f"/doc/{DOC_ID}", headers=HEADERS)
            assert r.status_code == 200, r.text
            assert r.json()["meta"]["served_by"] == "primary"  # B, never the demoted A
            assert r.json()["document"]["name"] == "replicated"
            assert mgr.shard_map.map_version == 2  # the router refreshed its map

            # Subsequent reads go straight to the new primary.
            r2 = await client.get(f"/doc/{DOC_ID}?read_mode=primary", headers=HEADERS)
            assert r2.json()["meta"]["served_by"] == "primary"


@pytest.mark.asyncio
async def test_primary_query_after_failover_refreshes_map_and_retries(tmp_path: Path) -> None:
    async with _cluster(tmp_path, a_role=NodeRole.FOLLOWER, b_role=NodeRole.PRIMARY) as (
        _a,
        _b,
        tr,
    ):
        stale, fresh = _map(1, A_ADDR, B_ADDR), _map(2, B_ADDR, A_ADDR)
        async with _router(tmp_path, tr, cached=stale, on_disk=fresh) as (client, mgr):
            q = await client.post("/query", json={"filter": {"doc_id": DOC_ID}}, headers=HEADERS)
            assert q.status_code == 200, q.text
            assert q.json()["meta"]["served_by"] == "primary"
            assert [d["doc_id"] for d in q.json()["documents"]] == [DOC_ID]
            assert mgr.shard_map.map_version == 2


# ── 4. Stale map that a refresh cannot fix: refuse, never serve from a follower ─


@pytest.mark.asyncio
async def test_stale_map_without_fresher_map_is_refused_not_served(tmp_path: Path) -> None:
    async with _cluster(tmp_path, a_role=NodeRole.FOLLOWER, b_role=NodeRole.PRIMARY) as (
        _a,
        _b,
        tr,
    ):
        stale = _map(1, A_ADDR, B_ADDR)
        async with _router(tmp_path, tr, cached=stale, on_disk=stale) as (client, _mgr):
            r = await client.get(f"/doc/{DOC_ID}", headers=HEADERS)
            assert r.status_code == 409, r.text
            assert _code(r) == "NOT_PRIMARY"

            q = await client.post("/query", json={"filter": {}}, headers=HEADERS)
            assert q.status_code == 503, q.text  # scatter retried once, then gave up
            assert "served_by" not in q.text

            # An explicit follower read through the same stale map is still fine.
            f = await client.get(f"/doc/{DOC_ID}?read_mode=follower", headers=HEADERS)
            assert f.status_code == 200 and f.json()["meta"]["served_by"] in (
                "follower",
                "primary",
            )


# ── Shard-level contract ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_follower_node_rejects_explicit_primary_read(tmp_path: Path) -> None:
    async with _cluster(tmp_path, a_role=NodeRole.FOLLOWER, b_role=NodeRole.PRIMARY) as (
        _a,
        _b,
        tr,
    ):
        async with AsyncClient(transport=tr[A_ADDR], base_url="http://a") as a:
            r = await a.get(f"/doc/{DOC_ID}?read_mode=primary", headers=HEADERS)
            assert r.status_code == 409 and _code(r) == "NOT_PRIMARY"
            r = await a.get(f"/doc/{DOC_ID}?read_mode=follower", headers=HEADERS)
            assert r.status_code == 200 and r.json()["meta"]["served_by"] == "follower"
            # No read_mode: unchanged legacy behaviour for direct callers.
            r = await a.get(f"/doc/{DOC_ID}", headers=HEADERS)
            assert r.status_code == 200

            q = await a.post("/query", json={"filter": {}, "read_mode": "primary"}, headers=HEADERS)
            assert q.status_code == 409 and _code(q) == "NOT_PRIMARY"
            q = await a.post(
                "/query", json={"filter": {}, "read_mode": "follower"}, headers=HEADERS
            )
            assert q.status_code == 200
            q = await a.post("/query", json={"filter": {}}, headers=HEADERS)
            assert q.status_code == 200

        async with AsyncClient(transport=tr[B_ADDR], base_url="http://b") as b:
            r = await b.get(f"/doc/{DOC_ID}?read_mode=primary", headers=HEADERS)
            assert r.status_code == 200 and r.json()["meta"]["served_by"] == "primary"
