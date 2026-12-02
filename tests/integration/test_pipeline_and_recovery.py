"""Integration (live stack): LLM qualification chaos, CRM 503 storms, crash recovery,
reconciliation, replay and downstream de-duplication. Uses the mock LLM/CRM containers."""
import asyncio
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, select, text, update

from app.config import settings
from app.db import tenant_session
from app.models import DeliveryAttempt, Lead, LeadStatus, OutboxEvent, OutboxStatus, QualificationResult
from app.services.delivery import dispatch_outbox
from app.services.qualification import EVENT_TYPE, delivery_id_for
from app.workers.tasks import reconcile_task
from tests.integration.conftest import lead_body

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

CRM_OK = f"{settings.MOCK_CRM_URL}?fail_first=0"


def crm(fail_first: int) -> str:
    return f"{settings.MOCK_CRM_URL}?fail_first={fail_first}"


async def _ingest(post_webhook, tenant, message: str) -> str:
    resp = await post_webhook(tenant, lead_body(message=message))
    assert resp.status_code == 202
    return resp.json()["lead_id"]


async def _llm_calls(mock, lead_id) -> int:
    return (await mock.get("/mock-llm/stats", params={"lead_id": lead_id})).json()["lead_calls"]


# --- Qualification --------------------------------------------------------------------

@pytest.mark.parametrize("message,tier", [
    ("Urgent: need pricing and a demo", "HOT"),
    ("Quick question, want to learn more", "WARM"),
    ("hello", "COLD"),
])
async def test_validated_hot_warm_cold(make_tenant, post_webhook, wait_status, message, tier):
    tenant = await make_tenant(CRM_OK)
    row = await wait_status(await _ingest(post_webhook, tenant, message), "DISPATCHED")
    assert row["tier"] == tier and 0 <= row["score"] <= 100 and row["llm_attempts"] == 1


async def test_malformed_json_is_self_corrected(make_tenant, post_webhook, wait_status, mock):
    tenant = await make_tenant(CRM_OK)
    lead = await _ingest(post_webhook, tenant, "pricing TRIGGER_MALFORMED_ONCE")
    row = await wait_status(lead, "DISPATCHED")
    assert row["llm_attempts"] == 2 and await _llm_calls(mock, lead) == 2


async def test_persistently_malformed_json_is_dead_lettered(make_tenant, post_webhook, wait_status, mock):
    tenant = await make_tenant(CRM_OK)
    lead = await _ingest(post_webhook, tenant, "TRIGGER_MALFORMED_JSON")
    row = await wait_status(lead, "FAILED_PERMANENT")
    assert "MalformedLLMOutput" in row["last_error"] and "invalid_json" in row["last_error"]
    assert row["outbox_status"] is None  # nothing dispatched
    assert await _llm_calls(mock, lead) == 2  # bounded: exactly 2 attempts


async def test_schema_violation_is_rejected(make_tenant, post_webhook, wait_status):
    tenant = await make_tenant(CRM_OK)
    row = await wait_status(await _ingest(post_webhook, tenant, "TRIGGER_INVALID_SCHEMA"), "FAILED_PERMANENT")
    assert "schema_violation" in row["last_error"] and row["tier"] is None


async def test_transient_llm_errors_retry_with_backoff(make_tenant, post_webhook, wait_status, mock):
    tenant = await make_tenant(CRM_OK)
    lead = await _ingest(post_webhook, tenant, "demo TRIGGER_LLM_503")  # mock: 503, 503, then OK
    await wait_status(lead, "DISPATCHED", timeout=60)
    assert await _llm_calls(mock, lead) == 3


# --- CRM delivery ---------------------------------------------------------------------

async def _attempt_codes(app_sm, tenant_id, outbox_id) -> list[int | None]:
    async with tenant_session(tenant_id, app_sm) as s:
        rows = await s.execute(select(DeliveryAttempt.status_code).where(DeliveryAttempt.outbox_id == outbox_id)
                               .order_by(DeliveryAttempt.attempt_no))
        return list(rows.scalars())


async def test_crm_503_storm_then_recovery(make_tenant, post_webhook, wait_status, app_sm, mock):
    tenant = await make_tenant(crm(3))
    lead = await _ingest(post_webhook, tenant, "pricing")
    row = await wait_status(lead, "DISPATCHED", timeout=60)
    assert row["attempts"] == 4
    assert await _attempt_codes(app_sm, tenant.id, row["outbox_id"]) == [503, 503, 503, 200]
    crm_stats = (await mock.get("/mock-crm/stats", params={"lead_id": lead})).json()["lead"]
    assert crm_stats == {"delivery_ids": [str(row["delivery_id"])], "records_created": 1}  # one id across retries


async def test_exhausted_delivery_fails_then_replay_recovers(
    make_tenant, set_tenant_crm, post_webhook, wait_status, http, mock
):
    tenant = await make_tenant(crm(1000))
    lead = await _ingest(post_webhook, tenant, "pricing")
    failed = await wait_status(lead, "DISPATCH_FAILED", timeout=90)
    assert failed["attempts"] == settings.DISPATCH_MAX_ATTEMPTS and failed["outbox_status"] == "FAILED"

    await set_tenant_crm(tenant, CRM_OK)  # operator fixes the CRM endpoint
    headers = {"X-API-Key": tenant.api_key}
    assert (await http.post(f"/v1/leads/{lead}/replay", headers=headers)).status_code == 202
    done = await wait_status(lead, "DISPATCHED")
    assert done["delivery_id"] == failed["delivery_id"]  # replay reuses the delivery id
    # Replaying something that is no longer failed is refused, not re-sent.
    assert (await http.post(f"/v1/leads/{lead}/replay", headers=headers)).status_code == 409
    crm_stats = (await mock.get("/mock-crm/stats", params={"lead_id": lead})).json()["lead"]
    assert crm_stats["records_created"] == 1


# --- Crash recovery via reconciliation ------------------------------------------------

async def _scored_lead_with_outbox(app_sm, tenant, status: str, **outbox_values) -> tuple[uuid.UUID, uuid.UUID]:
    """Builds the exact DB state a crash leaves behind, without enqueuing any task."""
    lead_id, outbox_id = uuid.uuid4(), uuid.uuid4()
    async with tenant_session(tenant.id, app_sm) as s:
        s.add(Lead(id=lead_id, tenant_id=tenant.id, external_lead_id=f"crash-{lead_id.hex[:8]}",
                   email="crash@example.com", status=LeadStatus.DISPATCH_PENDING, source={}))
        await s.flush()
        s.add(QualificationResult(id=uuid.uuid4(), tenant_id=tenant.id, lead_id=lead_id, score=80, tier="HOT",
                                  intent_category="demo", reasoning="synthetic"))
        s.add(OutboxEvent(id=outbox_id, tenant_id=tenant.id, lead_id=lead_id, event_type=EVENT_TYPE,
                          delivery_id=delivery_id_for(lead_id), target_url=CRM_OK, payload={"lead_id": str(lead_id)},
                          max_attempts=5, status=status, **outbox_values))
    return lead_id, outbox_id


async def test_crash_after_commit_before_delivery_is_recovered(make_tenant, app_sm, wait_status):
    tenant = await make_tenant(CRM_OK)
    lead_id, _ = await _scored_lead_with_outbox(
        app_sm, tenant, OutboxStatus.PENDING, next_attempt_at=func.now() - timedelta(hours=1))
    reconcile_task.delay()  # runs in the real worker, same code path as Celery Beat
    row = await wait_status(lead_id, "DISPATCHED")
    assert row["attempts"] == 1


async def test_crash_during_delivery_lease_expires_and_is_recovered(make_tenant, app_sm, wait_status, mock):
    tenant = await make_tenant(CRM_OK)
    lead_id, _ = await _scored_lead_with_outbox(
        app_sm, tenant, OutboxStatus.IN_FLIGHT, attempts=1, locked_until=func.now() - timedelta(seconds=5))
    reconcile_task.delay()
    row = await wait_status(lead_id, "DISPATCHED")
    assert row["attempts"] == 2
    stats = (await mock.get("/mock-crm/stats", params={"lead_id": str(lead_id)})).json()["lead"]
    assert stats["records_created"] == 1


async def test_reconciler_ignores_fresh_work(make_tenant, app_sm):
    tenant = await make_tenant(CRM_OK)
    _, outbox_id = await _scored_lead_with_outbox(app_sm, tenant, OutboxStatus.PENDING)  # due now, not stale
    from app.services.delivery import find_stale_work
    stale = await find_stale_work(app_sm, settings.RECONCILE_SLA_SECONDS)
    assert outbox_id not in {item_id for _, _, item_id, _ in stale}


async def test_concurrent_dispatch_of_same_outbox_sends_once(make_tenant, app_sm, mock):
    tenant = await make_tenant(CRM_OK)
    lead_id, outbox_id = await _scored_lead_with_outbox(app_sm, tenant, OutboxStatus.PENDING)
    outcomes = await asyncio.gather(*(dispatch_outbox(app_sm, tenant.id, outbox_id) for _ in range(8)))
    assert sorted(o for o, _ in outcomes) == ["delivered"] + ["not_claimable"] * 7
    stats = (await mock.get("/mock-crm/stats", params={"delivery_id": str(delivery_id_for(lead_id))})).json()
    assert stats["delivery"]["attempts"] == 1


async def test_repeated_delivery_id_does_not_duplicate_downstream(make_tenant, app_sm, mock):
    tenant = await make_tenant(CRM_OK)
    lead_id, outbox_id = await _scored_lead_with_outbox(app_sm, tenant, OutboxStatus.PENDING)
    assert (await dispatch_outbox(app_sm, tenant.id, outbox_id))[0] == "delivered"
    # Simulate an at-least-once redelivery of an already-delivered item.
    async with tenant_session(tenant.id, app_sm) as s:
        await s.execute(update(OutboxEvent).where(OutboxEvent.id == outbox_id).values(status=OutboxStatus.PENDING))
    assert (await dispatch_outbox(app_sm, tenant.id, outbox_id))[0] == "delivered"  # 409 acknowledged
    stats = (await mock.get("/mock-crm/stats", params={"lead_id": str(lead_id)})).json()["lead"]
    assert stats["records_created"] == 1 and len(stats["delivery_ids"]) == 1


async def test_reconcile_is_safe_to_run_repeatedly(make_tenant, app_sm, wait_status, mock):
    tenant = await make_tenant(CRM_OK)
    lead_id, _ = await _scored_lead_with_outbox(
        app_sm, tenant, OutboxStatus.PENDING, next_attempt_at=func.now() - timedelta(hours=1))
    for _ in range(3):
        reconcile_task.delay()
    await wait_status(lead_id, "DISPATCHED")
    await asyncio.sleep(1)
    delivery = (await mock.get("/mock-crm/stats", params={"delivery_id": str(delivery_id_for(lead_id))})).json()
    assert delivery["delivery"]["attempts"] == 1


async def test_tenant_without_crm_stays_scored(make_tenant, post_webhook, wait_status, admin_engine):
    tenant = await make_tenant(None)
    lead = await _ingest(post_webhook, tenant, "pricing")
    await wait_status(lead, "SCORED")
    async with admin_engine.connect() as conn:
        n = (await conn.execute(text("SELECT count(*) FROM outbox_events WHERE lead_id = :l"), {"l": lead})).scalar_one()
    assert n == 0  # never falls back to a shared CRM URL
