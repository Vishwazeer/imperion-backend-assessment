"""Integration (live stack): API scoping + PostgreSQL RLS + worker tenant context."""
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.config import settings
from app.db import set_tenant_context
from app.services.delivery import dispatch_outbox
from app.services.qualification import run_qualification
from tests.integration.conftest import lead_body

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest.fixture(scope="module")
async def two_tenants(make_tenant, post_webhook, wait_status):
    a, b = await make_tenant(), await make_tenant()
    a_lead = (await post_webhook(a, lead_body())).json()["lead_id"]
    b_lead = (await post_webhook(b, lead_body())).json()["lead_id"]
    await wait_status(b_lead, "DISPATCHED")
    return a, b, a_lead, b_lead


def _auth(t):
    return {"X-API-Key": t.api_key}


async def test_tenant_a_cannot_list_tenant_b(http, two_tenants):
    a, b, a_lead, b_lead = two_tenants
    ids = {i["id"] for i in (await http.get("/v1/leads", headers=_auth(a))).json()["items"]}
    assert a_lead in ids and b_lead not in ids


async def test_tenant_a_cannot_fetch_or_replay_tenant_b(http, two_tenants):
    a, b, _, b_lead = two_tenants
    assert (await http.get(f"/v1/leads/{b_lead}", headers=_auth(a))).status_code == 404
    assert (await http.post(f"/v1/leads/{b_lead}/replay", headers=_auth(a))).status_code == 404
    # Same 404 as a random id: existence of B's record is not disclosed.
    assert (await http.get(f"/v1/leads/{uuid.uuid4()}", headers=_auth(a))).status_code == 404
    assert (await http.get(f"/v1/leads/{b_lead}", headers=_auth(b))).status_code == 200


async def test_missing_or_bad_api_key_is_401(http):
    assert (await http.get("/v1/leads")).status_code == 401
    assert (await http.get("/v1/leads", headers={"X-API-Key": "nope"})).status_code == 401


async def test_list_filters_and_pagination(http, two_tenants):
    _, b, _, b_lead = two_tenants
    page = (await http.get("/v1/leads", params={"status": "DISPATCHED", "tier": "HOT", "limit": 1},
                           headers=_auth(b))).json()
    assert page["total"] >= 1 and len(page["items"]) == 1 and page["items"][0]["qualification"]["tier"] == "HOT"
    assert (await http.get("/v1/leads", params={"tier": "LUKEWARM"}, headers=_auth(b))).status_code == 422


async def test_runtime_role_cannot_bypass_rls(app_sm):
    async with app_sm() as s:
        row = (await s.execute(text(
            "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user"))).one()
    assert row == (False, False)


async def test_raw_session_without_tenant_context_sees_nothing(app_sm, two_tenants):
    async with app_sm() as s:
        for table in ("leads", "qualification_results", "outbox_events", "delivery_attempts", "tenants"):
            assert (await s.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one() == 0, table


async def test_raw_insert_without_or_with_wrong_context_is_rejected(app_sm, two_tenants):
    a, b, _, _ = two_tenants
    insert = text("INSERT INTO leads (id, tenant_id, external_lead_id, email) VALUES (:i, :t, 'x', 'x@y.z')")
    async with app_sm() as s:
        with pytest.raises(DBAPIError, match="row-level security"):
            await s.execute(insert, {"i": uuid.uuid4(), "t": b.id})
    async with app_sm() as s, s.begin():
        await set_tenant_context(s, a.id)
        with pytest.raises(DBAPIError, match="row-level security"):
            await s.execute(insert, {"i": uuid.uuid4(), "t": b.id})  # A context, B row


async def test_tenant_context_does_not_leak_across_pooled_connection_reuse(two_tenants):
    a, *_ = two_tenants
    engine = create_async_engine(settings.DATABASE_URL, pool_size=1, max_overflow=0)
    sm = async_sessionmaker(engine)
    try:
        async with sm() as s, s.begin():
            await set_tenant_context(s, a.id)
            pid1 = (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            assert (await s.execute(text("SELECT count(*) FROM leads"))).scalar_one() >= 1
        async with sm() as s, s.begin():
            pid2 = (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            ctx = (await s.execute(text("SELECT current_setting('app.current_tenant_id', true)"))).scalar_one()
            visible = (await s.execute(text("SELECT count(*) FROM leads"))).scalar_one()
        assert pid1 == pid2  # same physical connection was reused...
        assert ctx in (None, "") and visible == 0  # ...but SET LOCAL died with the transaction
    finally:
        await engine.dispose()


async def test_worker_code_with_tenant_a_context_cannot_touch_tenant_b(app_sm, two_tenants, lead_status):
    a, _, _, b_lead = two_tenants
    before = await lead_status(b_lead)
    assert await run_qualification(app_sm, a.id, uuid.UUID(b_lead)) is None
    outcome, _ = await dispatch_outbox(app_sm, a.id, before["outbox_id"])
    assert outcome == "not_claimable"
    assert await lead_status(b_lead) == before
