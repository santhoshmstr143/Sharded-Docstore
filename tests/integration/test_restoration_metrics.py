"""Integration tests: read / write restoration metrics after a failover.

* Shard side: only successful reads and freshly committed writes served AS PRIMARY are
  remembered, once per term.
* End to end: primary + follower + coordinator in-process; the primary's heartbeats carry
  the times and the coordinator's status shows ``write_restoration_time_s``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient

from docstore.common.auth import CLIENT_KEY_HEADER
from docstore.common.config import Settings
from docstore.common.models import NodeRole
from docstore.coordinator.app import build_coordinator_app
from docstore.coordinator.coordinator import CoordinatorService
from docstore.router.shard_map import ShardMapManager, create_default_3_shard_map
from docstore.shard.app import ShardRangeConfig, build_app

pytestmark = pytest.mark.integration

CLIENT_KEY = "c" * 16
H = {CLIENT_KEY_HEADER: CLIENT_KEY}
RANGE_END = 3074457345618258602


def _settings(d: Path, **kw: Any) -> Settings:
    d.mkdir(parents=True, exist_ok=True)
    base: dict[str, Any] = {
        "CLUSTER_SECRET": "a" * 32,
        "ADMIN_TOKEN": "b" * 32,
        "CLIENT_API_KEY": CLIENT_KEY,
        "DATA_DIR": str(d),
    }
    base.update(kw)
    return Settings.model_validate(base)


def _ins(c: AsyncClient, rid: str, doc: dict[str, Any]) -> Any:
    return c.post("/doc", json={"request_id": rid, "document": doc}, headers=H)


# ── Shard side ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_primary_records_only_successful_reads_and_fresh_commits(tmp_path: Path) -> None:
    app = build_app(
        _settings(tmp_path, STANDALONE_MODE=True),
        node_id="p",
        shard_id="shard0",
        ranges=[ShardRangeConfig(start=0, end=1000, ownership_epoch=1)],
        lease_expires_at=float("inf"),
    )
    async with LifespanManager(app):
        state = app.state.node
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://p") as c:
            # Failed requests do not count.
            assert (await c.get("/doc/1", headers=H)).status_code == 404
            assert (await _ins(c, "bad", {"doc_id": 5000})).status_code == 400  # not owned
            assert state.first_served_in_current_term("read") is None
            assert state.first_served_in_current_term("write") is None

            t0 = time.time()
            assert (await _ins(c, "w1", {"doc_id": 1})).status_code == 201
            first_write = state.first_served_in_current_term("write")
            assert first_write is not None and t0 <= first_write <= time.time()

            # Later commits and a dedup replay of w1 do not move it.
            assert (await _ins(c, "w2", {"doc_id": 2})).status_code == 201
            assert (await _ins(c, "w1", {"doc_id": 1})).status_code == 201
            assert state.first_served_in_current_term("write") == first_write

            assert (await c.get("/doc/1", headers=H)).status_code == 200
            first_read = state.first_served_in_current_term("read")
            assert first_read is not None and first_read >= first_write
            assert (await c.post("/query", json={"filter": {}}, headers=H)).status_code == 200
            assert state.first_served_in_current_term("read") == first_read

            # A new term (new failover event) starts from scratch.
            state.term += 1
            assert state.first_served_in_current_term("read") is None
            assert state.first_served_in_current_term("write") is None
            assert (await c.post("/query", json={"filter": {}}, headers=H)).status_code == 200
            assert state.first_served_in_current_term("read") is not None


@pytest.mark.asyncio
async def test_follower_reads_are_not_counted(tmp_path: Path) -> None:
    app = build_app(
        _settings(tmp_path, STANDALONE_MODE=True),
        node_id="f",
        shard_id="shard0",
        ranges=[ShardRangeConfig(start=0, end=1000, ownership_epoch=1)],
        role=NodeRole.FOLLOWER,
    )
    async with LifespanManager(app):
        state = app.state.node
        state.engine.apply(
            {
                "seq": 1,
                "term": 1,
                "op": "insert",
                "doc_id": 1,
                "request_id": "s",
                "payload": {"doc_id": 1},
            }
        )
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://f") as c:
            r = await c.get("/doc/1?read_mode=follower", headers=H)
            assert r.status_code == 200
        assert state.first_read_as_primary is None


# ── End to end through the coordinator ────────────────────────────────────────


@pytest.mark.asyncio
async def test_write_restoration_time_reaches_coordinator_status(tmp_path: Path) -> None:
    logging.disable(logging.WARNING)
    try:
        await _end_to_end(tmp_path)
    finally:
        logging.disable(logging.NOTSET)


async def _end_to_end(tmp_path: Path) -> None:
    kw = {
        "HEARTBEAT_INTERVAL_S": 0.2,
        "LEASE_DURATION_S": 3.0,
        "FAILURE_TIMEOUT_S": 5.0,
        "SAFETY_MARGIN_S": 0.5,
        "REPLICATION_TIMEOUT_S": 1.0,
    }
    cdir = tmp_path / "coord"
    cdir.mkdir()
    ShardMapManager(cdir / "shard_map.json").save(
        create_default_3_shard_map(
            primaries=["p:8200", "x:1", "y:1"], followers=["fol:8201", None, None]
        )
    )
    svc = CoordinatorService(_settings(cdir, **kw), shard_map_path=cdir / "shard_map.json")
    capp = build_coordinator_app(_settings(cdir, **kw), svc)
    rng = [ShardRangeConfig(start=0, end=RANGE_END, ownership_epoch=1)]
    pri = build_app(
        _settings(tmp_path / "p", **kw),
        node_id="p",
        shard_id="shard0",
        role=NodeRole.PRIMARY,
        ranges=rng,
        follower_url="fol:8201",
        advertise_addr="p:8200",
        coordinator_url="http://coord",
        coordinator_transport=ASGITransport(app=capp),
        lease_expires_at=time.monotonic() + 3.0,
    )
    fol = build_app(
        _settings(tmp_path / "f", **kw),
        node_id="f",
        shard_id="shard0",
        role=NodeRole.FOLLOWER,
        ranges=rng,
        advertise_addr="fol:8201",
        coordinator_url="http://coord",
        coordinator_transport=ASGITransport(app=capp),
        http_client=httpx.AsyncClient(mounts={"http://p:8200": ASGITransport(app=pri)}),
    )
    async with LifespanManager(capp), LifespanManager(fol), LifespanManager(pri):
        pri.state.node.http_client = httpx.AsyncClient(
            mounts={"http://fol:8201": ASGITransport(app=fol)}, timeout=1.0
        )
        for _ in range(50):  # both nodes registered
            if sorted(svc.nodes) == ["f", "p"]:
                break
            await asyncio.sleep(0.1)
        assert sorted(svc.nodes) == ["f", "p"]

        # The failover that made `p` primary in its current term (the coordinator records
        # exactly this shape in _failover_shard).
        term = pri.state.node.term
        now = time.time()
        crash = now - 2.0
        svc.failover_metrics.append(
            {
                "shard_id": "shard0",
                "term": term,
                "crash_timestamp": crash,
                "detection_timestamp": now - 1.5,
                "promotion_timestamp": now - 1.0,
                "first_read_timestamp": None,
                "rejoin_timestamp": None,
                "synced_timestamp": None,
                "first_write_timestamp": None,
            }
        )

        async with AsyncClient(transport=ASGITransport(app=pri), base_url="http://t") as c:
            assert (await c.get("/doc/7", headers=H)).status_code == 404  # failed: not counted
            await asyncio.sleep(0.5)  # a couple of heartbeats
            m = svc.get_cluster_status()["failover_metrics"][-1]
            assert "write_restoration_time_s" not in m and "read_restoration_time_s" not in m

            t_write = time.time()
            assert (await _ins(c, "e2e-1", {"doc_id": 7})).status_code == 201
            t_read = time.time()
            assert (await c.get("/doc/7", headers=H)).status_code == 200

            for _ in range(30):
                m = svc.get_cluster_status()["failover_metrics"][-1]
                if "write_restoration_time_s" in m and "read_restoration_time_s" in m:
                    break
                await asyncio.sleep(0.1)
            assert m["write_restoration_time_s"] == pytest.approx(t_write - crash, abs=0.3)
            assert m["read_restoration_time_s"] == pytest.approx(t_read - crash, abs=0.3)
            assert m["write_restoration_time_s"] > 1.0  # after promotion, not promotion time

            # Once per failover event: more traffic does not move the recorded values.
            recorded = dict(m)
            assert (await _ins(c, "e2e-2", {"doc_id": 8})).status_code == 201
            await asyncio.sleep(0.5)
            m2 = svc.get_cluster_status()["failover_metrics"][-1]
            assert m2["write_restoration_time_s"] == recorded["write_restoration_time_s"]
            assert m2["read_restoration_time_s"] == recorded["read_restoration_time_s"]

        # The admin API (what `docstore cluster status` renders) exposes the same value.
        async with AsyncClient(transport=ASGITransport(app=capp), base_url="http://c") as admin:
            st = await admin.get("/admin/status", headers={"X-Admin-Token": "b" * 32})
            assert st.status_code == 200
            api_m = st.json()["failover_metrics"][-1]
            assert api_m["write_restoration_time_s"] == recorded["write_restoration_time_s"]
