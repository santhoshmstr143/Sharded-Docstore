"""Unit tests: read / write restoration metrics after a failover (coordinator side).

The new primary reports, in its heartbeats, when it first served a read and first
committed a write in its current term. The coordinator credits those times to the
shard's latest failover event, once, and derives the restoration durations.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest

from docstore.common.config import Settings
from docstore.common.models import (
    Heartbeat,
    NodeRegistration,
    NodeRole,
    ReplicaState,
    ShardMap,
    ShardMapEntry,
    ShardRange,
)
from docstore.coordinator.coordinator import CoordinatorService
from docstore.router.shard_map import ShardMapManager

pytestmark = pytest.mark.unit


def _coord(tmp: Path) -> CoordinatorService:
    settings = Settings.model_validate(
        {
            "CLUSTER_SECRET": "a" * 32,
            "ADMIN_TOKEN": "b" * 32,
            "CLIENT_API_KEY": "c" * 16,
            "DATA_DIR": str(tmp),
            "HEARTBEAT_INTERVAL_S": 0.5,
            "LEASE_DURATION_S": 1.5,
            "FAILURE_TIMEOUT_S": 2.5,
            "SAFETY_MARGIN_S": 0.2,
            "REPLICATION_TIMEOUT_S": 0.4,
        }
    )
    path = tmp / "shard_map.json"
    ShardMapManager(path).save(
        ShardMap(
            map_version=1,
            entries=[
                ShardMapEntry(
                    shard_id="shard0",
                    range=ShardRange(start=0, end=2**63),
                    primary="127.0.0.1:8001",
                    follower=None,
                    ownership_epoch=1,
                    map_version=1,
                )
            ],
        )
    )
    coord = CoordinatorService(settings, str(path))
    coord.register_node(NodeRegistration(node_id="n1", shard_id="shard0", address="127.0.0.1:8001"))
    return coord


def _event(
    coord: CoordinatorService, *, term: int, crash: float, promoted: float
) -> dict[str, Any]:
    """A failover event as _failover_shard records it."""
    ev: dict[str, Any] = {
        "shard_id": "shard0",
        "term": term,
        "crash_timestamp": crash,
        "detection_timestamp": crash + 0.5,
        "promotion_timestamp": promoted,
        "first_read_timestamp": None,
        "rejoin_timestamp": None,
        "synced_timestamp": None,
        "first_write_timestamp": None,
    }
    coord.failover_metrics.append(ev)
    return ev


def _hb(term: int = 1, role: NodeRole = NodeRole.PRIMARY, **kw: Any) -> Heartbeat:
    return Heartbeat(
        node_id="n1",
        shard_id="shard0",
        role=role,
        term=term,
        last_applied_seq=1,
        follower_acked_seq=1,
        follower_state=ReplicaState.SYNCED,
        timestamp_monotonic=time.monotonic(),
        **kw,
    )


def _metric(coord: CoordinatorService, i: int = -1) -> dict[str, Any]:
    return coord.get_cluster_status()["failover_metrics"][i]


def test_no_traffic_means_no_restoration_metric_and_promotion_is_not_used(tmp_path: Path) -> None:
    coord = _coord(tmp_path)
    now = time.time()
    _event(coord, term=1, crash=now - 5, promoted=now - 3)
    coord.handle_heartbeat(_hb())
    m = _metric(coord)
    assert "write_restoration_time_s" not in m  # CLI shows '-': no write yet
    assert "read_restoration_time_s" not in m
    assert m["failover_time_s"] == pytest.approx(2.0, abs=0.01)  # crash -> promotion


def test_first_write_and_read_reported_by_heartbeat_are_recorded(tmp_path: Path) -> None:
    coord = _coord(tmp_path)
    now = time.time()
    _event(coord, term=1, crash=now - 5, promoted=now - 3)
    coord.handle_heartbeat(_hb(first_read_at=now - 2.5, first_write_at=now - 1.0))
    m = _metric(coord)
    assert m["write_restoration_time_s"] == pytest.approx(4.0, abs=0.01)
    assert m["read_restoration_time_s"] == pytest.approx(2.5, abs=0.01)
    assert m["failover_time_s"] == pytest.approx(2.5, abs=0.01)  # now crash -> first read


def test_recorded_only_once_per_failover_event(tmp_path: Path) -> None:
    coord = _coord(tmp_path)
    now = time.time()
    ev = _event(coord, term=1, crash=now - 5, promoted=now - 3)
    coord.handle_heartbeat(_hb(first_write_at=now - 2.0))
    coord.handle_heartbeat(_hb(first_write_at=now - 0.1))
    coord.record_first_write("shard0", 1, now)
    assert ev["first_write_timestamp"] == pytest.approx(now - 2.0)


def test_activity_from_another_term_is_not_credited(tmp_path: Path) -> None:
    coord = _coord(tmp_path)
    now = time.time()
    ev = _event(coord, term=2, crash=now - 5, promoted=now - 3)
    coord.record_first_write("shard0", 1, now - 1)  # old primary's term
    coord.record_first_read("shard0", 1, now - 1)
    assert ev["first_write_timestamp"] is None and ev["first_read_timestamp"] is None
    coord.record_first_write("shard0", 2, now - 1)
    assert ev["first_write_timestamp"] == pytest.approx(now - 1)


def test_only_latest_event_of_the_shard_is_filled(tmp_path: Path) -> None:
    coord = _coord(tmp_path)
    now = time.time()
    older = _event(coord, term=1, crash=now - 50, promoted=now - 48)
    latest = _event(coord, term=1, crash=now - 5, promoted=now - 3)
    coord.handle_heartbeat(_hb(first_write_at=now - 1))
    assert latest["first_write_timestamp"] is not None
    assert older["first_write_timestamp"] is None  # never back-filled


def test_timestamps_are_clamped_between_promotion_and_now(tmp_path: Path) -> None:
    coord = _coord(tmp_path)
    now = time.time()
    ev = _event(coord, term=1, crash=now - 5, promoted=now - 3)
    coord.record_first_read("shard0", 1, now - 100)  # skewed clock: before promotion
    coord.record_first_write("shard0", 1, now + 100)  # skewed clock: in the future
    assert ev["first_read_timestamp"] == pytest.approx(now - 3)
    assert now - 0.1 <= ev["first_write_timestamp"] <= time.time()


def test_rejected_heartbeats_record_nothing(tmp_path: Path) -> None:
    coord = _coord(tmp_path)
    now = time.time()
    ev = _event(coord, term=1, crash=now - 5, promoted=now - 3)
    coord.handle_heartbeat(_hb(role=NodeRole.FOLLOWER, first_write_at=now - 1))
    with pytest.raises(Exception, match="stale term"):
        coord.handle_heartbeat(_hb(term=0, first_write_at=now - 1))
    assert ev["first_write_timestamp"] is None
