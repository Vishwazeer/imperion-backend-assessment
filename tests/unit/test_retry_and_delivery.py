"""Unit: backoff, deterministic delivery id, CRM outcome classification (MockTransport)."""
import uuid

import httpx
import pytest

from app.core.retry import backoff_seconds
from app.services.legacy_processor import forward_to_crm
from app.services.qualification import delivery_id_for


def test_backoff_grows_and_is_capped_with_jitter():
    for attempt, ceiling in [(1, 1), (2, 2), (3, 4), (4, 8), (10, 8)]:
        samples = [backoff_seconds(attempt, 1, 8) for _ in range(200)]
        assert all(ceiling / 2 <= s <= ceiling for s in samples)
        assert len(set(samples)) > 1  # jitter


def test_delivery_id_is_deterministic_per_lead():
    lead = uuid.uuid4()
    assert delivery_id_for(lead) == delivery_id_for(lead)
    assert delivery_id_for(lead) != delivery_id_for(uuid.uuid4())


@pytest.mark.parametrize("status,outcome", [
    (200, "delivered"), (201, "delivered"), (409, "delivered"),
    (429, "retry"), (503, "retry"), (504, "retry"),
    (400, "failed"), (404, "failed"),
])
async def test_crm_outcome_classification(status, outcome):
    seen = {}

    def handler(request):
        seen.update(request.headers)
        return httpx.Response(status, json={})

    did = uuid.uuid4()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await forward_to_crm(client, "http://crm.test/leads", {"a": 1}, did, "cid-1", 1.0)
    assert result.outcome == outcome
    assert seen["x-delivery-id"] == str(did) and seen["x-correlation-id"] == "cid-1"


async def test_crm_transport_error_is_retry_and_hides_url():
    def boom(request):
        raise httpx.ConnectError("conn refused to http://user:pw@crm.test", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(boom)) as client:
        result = await forward_to_crm(client, "http://user:pw@crm.test/x", {}, uuid.uuid4(), None, 1.0)
    assert result.outcome == "retry" and "pw" not in (result.error or "")
