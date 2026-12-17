"""Regression tests: a stale heartbeat reply never demotes a newly promoted primary.

Followers send heartbeats too. A follower heartbeat sent in term T can get its
``409 STALE_TERM`` reply *after* the node was promoted to primary in term T+1. The
node may only step down when the heartbeat was sent while it was primary AND it is
still primary in the term the heartbeat carried.

Each test runs the real shard heartbeat loop in-process; the coordinator is an
``httpx.MockTransport`` whose handler scripts the race (no Docker, no network).
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from asgi_lifespan import LifespanManager
from fastapi import FastAPI

from docstore.common.config import Settings
from docstore.common.models import NodeRole
from docstore.shard import app as shard_app
from docstore.shard.app import ShardRangeConfig, build_app

pytestmark = pytest.mark.integration

HB = 0.05  # heartbeat interval (s)
LEASE_S = 3.0
SHARD = "shard0"
NODE = "node-x"

Handler = Callable[[FastAPI, dict[str, Any]], Awaitable[httpx.Response]]


def _settings(d: Path) -> Settings:
    return Settings.model_validate(
        {
            "CLUSTER_SECRET": "a" * 32,
            "ADMIN_TOKEN": "b" * 32,
            "CLIENT_API_KEY": "c" * 16,
            "DATA_DIR": str(d),
            "HEARTBEAT_INTERVAL_S": HB,
            "LEASE_DURATION_S": LEASE_S,
        }
    )


def _grant(term: int) -> dict[str, Any]:
    now = time.time()
    return {
        "node_id": NODE,
        "shard_id": SHARD,
        "term": term,
        "granted_at": now,
        "expires_at": now + LEASE_S,
        "map_version": 1,
    }


def _stale_term() -> httpx.Response:
    return httpx.Response(409, json={"error_code": "STALE_TERM", "error_message": "stale term"})


def _app(tmp: Path, role: NodeRole, on_heartbeat: Handler) -> tuple[FastAPI, list[dict[str, Any]]]:
    """Shard node whose coordinator registers it in ``role`` (term 1) and answers every
    heartbeat with ``on_heartbeat(app, body)``. Returns the app and the heartbeat log."""
    beats: list[dict[str, Any]] = []
    holder: dict[str, FastAPI] = {}

    async def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        if req.url.path == "/register":
            reg: dict[str, Any] = {
                "node_id": NODE,
                "shard_id": SHARD,
                "role": role.value,
                "term": 1,
            }
            if role == NodeRole.PRIMARY:
                reg["lease"] = _grant(1)
            return httpx.Response(200, json=reg)
        beats.append(body)
        return await on_heartbeat(holder["app"], body)

    app = build_app(
        _settings(tmp),
        node_id=NODE,
        shard_id=SHARD,
        ranges=[ShardRangeConfig(start=0, end=1000, ownership_epoch=1)],
        role=role,
        term=1,
        coordinator_url="http://coord",
        coordinator_transport=httpx.MockTransport(handler),
    )
    holder["app"] = app
    return app, beats


async def _wait(cond: Callable[[], bool], timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.01)


async def _promote(app: FastAPI, term: int) -> None:
    """What /internal/promote does to the node, applied while a heartbeat is in flight."""
    state = app.state.node
    async with state.write_lock():
        state.term = term
        state.role = NodeRole.PRIMARY
        state.lease_expires_at = time.monotonic() + LEASE_S


# ── The race ──────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stale_reply_to_follower_heartbeat_does_not_demote_promoted_primary(
    tmp_path: Path,
) -> None:
    async def on_heartbeat(app: FastAPI, body: dict[str, Any]) -> httpx.Response:
        if body["role"] == "follower":
            # The coordinator promoted this node while its follower heartbeat (term 1) was
            # in flight; the reply to that old heartbeat is a stale-term rejection.
            await _promote(app, term=2)
            return _stale_term()
        return httpx.Response(200, json=_grant(body["term"]))

    app, beats = _app(tmp_path, NodeRole.FOLLOWER, on_heartbeat)
    async with LifespanManager(app):
        state = app.state.node
        await _wait(lambda: any(b["role"] == "primary" for b in beats))
        assert beats[0] == {**beats[0], "role": "follower", "term": 1}
        assert state.role == NodeRole.PRIMARY
        assert state.term == 2
        assert state.is_lease_valid()
        # Later heartbeats carry the new role/term and keep renewing the lease.
        primary_beats = [b for b in beats if b["role"] == "primary"]
        assert all(b["term"] == 2 for b in primary_beats)


@pytest.mark.asyncio
async def test_stale_reply_after_promotion_while_demotion_waits_for_lock(
    tmp_path: Path,
) -> None:
    """Primary heartbeat (term 1) gets STALE_TERM, but a re-promotion to term 2 holds the
    write lock: the demotion must re-check under the lock and back off."""

    async def on_heartbeat(app: FastAPI, body: dict[str, Any]) -> httpx.Response:
        state = app.state.node
        if body["term"] == 1:
            lock = state.write_lock()
            await lock.acquire()

            async def promote_then_release() -> None:
                await asyncio.sleep(0.05)  # the heartbeat loop is now waiting on the lock
                state.term = 2
                state.role = NodeRole.PRIMARY
                state.lease_expires_at = time.monotonic() + LEASE_S
                lock.release()

            asyncio.get_running_loop().create_task(promote_then_release())
            return _stale_term()
        return httpx.Response(200, json=_grant(body["term"]))

    app, beats = _app(tmp_path, NodeRole.PRIMARY, on_heartbeat)
    async with LifespanManager(app):
        state = app.state.node
        await _wait(lambda: any(b["term"] == 2 for b in beats))
        assert state.role == NodeRole.PRIMARY and state.term == 2
        assert state.is_lease_valid()


# ── Fencing is preserved ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_genuinely_stale_primary_still_steps_down(tmp_path: Path) -> None:
    async def on_heartbeat(app: FastAPI, body: dict[str, Any]) -> httpx.Response:
        return _stale_term()  # the shard moved on to a newer term without this node

    app, beats = _app(tmp_path, NodeRole.PRIMARY, on_heartbeat)
    async with LifespanManager(app):
        state = app.state.node
        await _wait(lambda: state.role == NodeRole.FOLLOWER)
        assert beats[0]["role"] == "primary" and beats[0]["term"] == 1
        assert state.term == 1
        assert not state.is_lease_valid()


@pytest.mark.asyncio
async def test_lagging_follower_stale_term_is_ignored_without_disk_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def on_heartbeat(app: FastAPI, body: dict[str, Any]) -> httpx.Response:
        return _stale_term()  # the follower's term lags the shard's

    app, beats = _app(tmp_path, NodeRole.FOLLOWER, on_heartbeat)
    async with LifespanManager(app):
        await _wait(lambda: len(beats) >= 1)  # registration persisted already
        persists: list[Any] = []
        real = shard_app._persist_node_metadata
        monkeypatch.setattr(
            shard_app,
            "_persist_node_metadata",
            lambda *a, **k: persists.append(k) or real(*a, **k),
        )
        await _wait(lambda: len(beats) >= 5)
        state = app.state.node
        assert state.role == NodeRole.FOLLOWER and state.term == 1
        assert persists == []  # no metadata rewrite per heartbeat


# ── Lease grants follow the same rule ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_late_lease_grant_for_older_term_is_not_applied(tmp_path: Path) -> None:
    sentinel: dict[str, float] = {}

    async def on_heartbeat(app: FastAPI, body: dict[str, Any]) -> httpx.Response:
        state = app.state.node
        if body["term"] == 1 and "lease" not in sentinel:
            # Re-promoted to term 2 (with its own, shorter lease) while the term-1
            # heartbeat was in flight; the old grant must not overwrite that lease.
            async with state.write_lock():
                state.term = 2
                state.lease_expires_at = time.monotonic() + 0.5
                sentinel["lease"] = state.lease_expires_at
            return httpx.Response(200, json=_grant(1))
        await asyncio.sleep(10)  # hold later heartbeats so nothing renews the lease
        return httpx.Response(200, json=_grant(body["term"]))

    app, _beats = _app(tmp_path, NodeRole.PRIMARY, on_heartbeat)
    async with LifespanManager(app):
        await _wait(lambda: "lease" in sentinel)
        await asyncio.sleep(0.05)  # let the loop process the late grant
        assert app.state.node.lease_expires_at == sentinel["lease"]


@pytest.mark.asyncio
async def test_current_primary_lease_grant_is_applied(tmp_path: Path) -> None:
    async def on_heartbeat(app: FastAPI, body: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200, json=_grant(body["term"]))

    app, beats = _app(tmp_path, NodeRole.PRIMARY, on_heartbeat)
    async with LifespanManager(app):
        state = app.state.node
        await _wait(lambda: len(beats) >= 2)
        before = state.lease_expires_at
        await _wait(lambda: len(beats) >= 4)
        assert state.lease_expires_at > before  # renewed by each grant
        assert state.role == NodeRole.PRIMARY and state.is_lease_valid()
