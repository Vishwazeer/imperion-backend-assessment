"""Integration (live stack): HMAC edge, concurrent idempotency, single enqueue, edge latency."""
import asyncio
import statistics
import time

import pytest
from sqlalchemy import text

from tests.integration.conftest import lead_body

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _count_leads(admin_engine, tenant_id, external_id) -> int:
    async with admin_engine.connect() as conn:
        return (await conn.execute(
            text("SELECT count(*) FROM leads WHERE tenant_id = :t AND external_lead_id = :e"),
            {"t": tenant_id, "e": external_id},
        )).scalar_one()


async def test_signature_rejection(make_tenant, post_webhook, http, admin_engine):
    tenant = await make_tenant()
    body = lead_body()
    missing = await http.post(f"/v1/webhooks/{tenant.slug}/leads", json=body)
    wrong = await post_webhook(tenant, body, secret="not-the-secret")
    unknown_tenant = await http.post("/v1/webhooks/no-such-tenant/leads", json=body,
                                     headers={"X-Imperion-Signature": "00" * 32})
    assert (missing.status_code, wrong.status_code, unknown_tenant.status_code) == (401, 401, 401)
    assert await _count_leads(admin_engine, tenant.id, body["external_lead_id"]) == 0


async def test_invalid_payload_after_valid_signature_is_422(make_tenant, post_webhook):
    tenant = await make_tenant()
    resp = await post_webhook(tenant, {"external_lead_id": "x", "email": "nope"})
    assert resp.status_code == 422


async def _burst(n, make_tenant, post_webhook, admin_engine, wait_status, mock):
    tenant = await make_tenant()
    body = lead_body()
    started = time.perf_counter()
    responses = await asyncio.gather(*(post_webhook(tenant, body) for _ in range(n)))
    burst_ms = (time.perf_counter() - started) * 1000
    codes = sorted(r.status_code for r in responses)
    lead_ids = {r.json()["lead_id"] for r in responses}
    enqueued = sum(r.json()["enqueued"] for r in responses)
    print(f"\n[burst n={n}] completed in {burst_ms:.0f} ms; codes={dict((c, codes.count(c)) for c in set(codes))}")

    assert codes.count(202) == 1 and codes.count(200) == n - 1  # no 500s, no IntegrityError leaks
    assert len(lead_ids) == 1
    assert enqueued == 1  # exactly one qualification job enqueued
    assert await _count_leads(admin_engine, tenant.id, body["external_lead_id"]) == 1

    lead_id = lead_ids.pop()
    await wait_status(lead_id, "DISPATCHED")
    llm = (await mock.get("/mock-llm/stats", params={"lead_id": lead_id})).json()
    crm = (await mock.get("/mock-crm/stats", params={"lead_id": lead_id})).json()
    assert llm["lead_calls"] == 1  # one LLM call
    assert len(crm["lead"]["delivery_ids"]) == 1 and crm["lead"]["records_created"] == 1  # one CRM dispatch


async def test_concurrency_burst_30(make_tenant, post_webhook, admin_engine, wait_status, mock):
    await _burst(30, make_tenant, post_webhook, admin_engine, wait_status, mock)


async def test_concurrency_burst_50(make_tenant, post_webhook, admin_engine, wait_status, mock):
    await _burst(50, make_tenant, post_webhook, admin_engine, wait_status, mock)


async def test_idempotency_key_dedupes_across_bodies(make_tenant, post_webhook):
    tenant = await make_tenant()
    first = await post_webhook(tenant, lead_body(), {"X-Idempotency-Key": "idem-1"})
    second = await post_webhook(tenant, lead_body(), {"X-Idempotency-Key": "idem-1"})
    assert (first.status_code, second.status_code) == (202, 200)
    assert first.json()["lead_id"] == second.json()["lead_id"]


async def test_edge_latency(make_tenant, post_webhook):
    """Client-measured wall time per request, sequential, against the live uvicorn process."""
    tenant = await make_tenant()
    await post_webhook(tenant, lead_body())  # warm-up
    samples = []
    for _ in range(40):
        t0 = time.perf_counter()
        resp = await post_webhook(tenant, lead_body())
        samples.append((time.perf_counter() - t0) * 1000)
        assert resp.status_code == 202
    samples.sort()
    p50, p95 = statistics.median(samples), samples[int(len(samples) * 0.95) - 1]
    print(f"\n[edge latency] n=40 p50={p50:.1f}ms p95={p95:.1f}ms max={samples[-1]:.1f}ms")
    assert p50 < 50
