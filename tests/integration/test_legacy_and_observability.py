"""Integration (live stack): corrected legacy_processor behaviour, readiness, correlation propagation."""
import asyncio
import uuid

import httpx
import pytest
from sqlalchemy import select

from app.config import settings
from app.db import tenant_session
from app.models import Lead
from app.services.legacy_processor import forward_to_crm, process_legacy_lead_forward
from tests.integration.conftest import lead_body

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _legacy(app_sm, tenant_id, payload):
    async with app_sm() as s, s.begin():  # caller owns the transaction now (defect L5)
        return await process_legacy_lead_forward(s, tenant_id, payload, correlation_id="legacy-test")


async def test_legacy_concurrent_calls_create_one_row_without_integrity_errors(make_tenant, app_sm):
    tenant = await make_tenant()
    payload = lead_body()
    results = await asyncio.gather(*(_legacy(app_sm, tenant.id, payload) for _ in range(15)))
    assert sum(r["created"] for r in results) == 1
    assert len({r["lead_id"] for r in results}) == 1
    assert all(r["forwarded"] is False for r in results)  # no synchronous CRM call any more


async def test_legacy_duplicate_does_not_overwrite_and_is_tenant_scoped(make_tenant, app_sm):
    a, b = await make_tenant(), await make_tenant()
    shared_external_id = f"shared-{uuid.uuid4().hex[:8]}"
    rb = await _legacy(app_sm, b.id, lead_body(external_lead_id=shared_external_id, name="B original"))
    ra = await _legacy(app_sm, a.id, lead_body(external_lead_id=shared_external_id, name="A attacker"))
    again = await _legacy(app_sm, b.id, lead_body(external_lead_id=shared_external_id, name="B replay"))
    assert ra["created"] and ra["lead_id"] != rb["lead_id"]  # A got its own lead, not B's (defect L2)
    assert again == {**rb, "created": False}
    async with tenant_session(b.id, app_sm) as s:
        name = (await s.execute(select(Lead.name).where(Lead.id == uuid.UUID(rb["lead_id"])))).scalar_one()
    assert name == "B original"  # duplicates never mutate stored data (defect L4)


async def test_legacy_forward_sends_delivery_id_and_reports_real_outcome(mock):
    delivery_id = uuid.uuid4()
    async with httpx.AsyncClient() as client:
        outcomes = [
            (await forward_to_crm(client, settings.MOCK_CRM_URL, {"lead_id": "legacy"}, delivery_id, "c1", 5)).outcome
            for _ in range(4)
        ]
    # Default mock: 503, 503, 200, then 409 for the repeated id (acknowledged, not re-created).
    assert outcomes == ["retry", "retry", "delivered", "delivered"]
    stats = (await mock.get("/mock-crm/stats", params={"delivery_id": str(delivery_id)})).json()["delivery"]
    assert stats["synced"] is True and stats["attempts"] == 4


async def test_readiness_checks_postgres_redis_and_worker(http):
    resp = await http.get("/health/ready")
    body = resp.json()
    assert resp.status_code == 200, body
    assert body["checks"]["postgres"] == "ok" and body["checks"]["redis"] == "ok"
    assert body["checks"]["celery_worker"].startswith("ok")


async def test_correlation_id_propagates_from_webhook_to_crm(make_tenant, post_webhook, wait_status, mock):
    tenant = await make_tenant(f"{settings.MOCK_CRM_URL}?fail_first=1")
    cid = f"it-{uuid.uuid4().hex[:12]}"
    resp = await post_webhook(tenant, lead_body(), {"X-Correlation-ID": cid})
    assert resp.headers["X-Correlation-ID"] == cid
    row = await wait_status(resp.json()["lead_id"], "DISPATCHED")
    stats = (await mock.get("/mock-crm/stats", params={"delivery_id": str(row["delivery_id"])})).json()["delivery"]
    assert stats["correlation_ids"] == [cid, cid]  # first attempt (503) and the retry both carry it


async def test_unsafe_correlation_id_is_replaced(http):
    resp = await http.get("/health", headers={"X-Correlation-ID": "bad id <script>"})
    assert resp.headers["X-Correlation-ID"] != "bad id <script>"
