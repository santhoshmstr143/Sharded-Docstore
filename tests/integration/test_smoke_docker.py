"""Smoke test for the Docker Compose cluster or live router deployment."""

from __future__ import annotations

import os
import time
import uuid

import httpx
import pytest

from docstore.common.auth import CLIENT_KEY_HEADER
from docstore.common.config import get_settings

pytestmark = pytest.mark.integration


def test_docker_cluster_smoke() -> None:
    """Smoke test: insert, get, query and delete against a live cluster router.

    Opt-in: it writes to whatever cluster is running, so plain ``pytest`` / ``make test``
    skip it. Run it with ``docstore test docker`` (or ``DOCSTORE_LIVE_SMOKE=1``).
    """
    if os.environ.get("DOCSTORE_LIVE_SMOKE") != "1":
        pytest.skip("live-cluster smoke test is opt-in: run `docstore test docker`")
    settings = get_settings()
    router_url = os.environ.get("ROUTER_URL", "http://127.0.0.1:8000")
    client_key = settings.CLIENT_API_KEY
    headers = {"Content-Type": "application/json", CLIENT_KEY_HEADER: client_key}

    try:
        with httpx.Client(base_url=router_url, timeout=5.0) as client:
            healthy = False
            for _ in range(10):
                try:
                    resp = client.get("/health")
                    if resp.status_code == 200:
                        healthy = True
                        break
                except (httpx.ConnectError, httpx.ReadError):
                    pass
                time.sleep(0.5)

            if not healthy:
                pytest.skip(f"Live cluster router at {router_url} not healthy")

            # 1. Insert test document
            req_id = f"smoke-{uuid.uuid4()}"
            doc_id = 900_000_000_000 + uuid.uuid4().int % 1_000_000  # unlikely to collide
            insert_payload = {
                "request_id": req_id,
                "document": {
                    "doc_id": doc_id,
                    "title": "Docker Smoke Document",
                    "category": "smoke",
                    "rating": 5,
                },
            }
            ins_res = client.post("/doc", json=insert_payload, headers=headers)
            assert ins_res.status_code in (201, 200), f"Insert failed: {ins_res.text}"

            # 2. Get document
            get_res = client.get(f"/doc/{doc_id}", headers=headers)
            assert get_res.status_code == 200, f"Get failed: {get_res.text}"
            data = get_res.json()
            assert data["document"]["doc_id"] == doc_id
            assert data["document"]["title"] == "Docker Smoke Document"

            # 3. Query document
            q_res = client.post(
                "/query",
                json={"filter": {"doc_id": doc_id}, "limit": 10},
                headers=headers,
            )
            assert q_res.status_code == 200, f"Query failed: {q_res.text}"
            q_data = q_res.json()
            assert any(d["doc_id"] == doc_id for d in q_data["documents"])

            # 4. Clean up: leave the cluster as we found it
            del_res = client.request(
                "DELETE", f"/doc/{doc_id}", json={"request_id": f"{req_id}-del"}, headers=headers
            )
            assert del_res.status_code == 200, f"Delete failed: {del_res.text}"

    except httpx.ConnectError:
        pytest.skip(f"Live cluster router not reachable at {router_url} (skip when docker is down)")
