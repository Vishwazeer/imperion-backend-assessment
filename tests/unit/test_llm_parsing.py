"""Unit: strict structured-output validation and LLM retry classification.
Uses httpx.MockTransport (synthetic fixture): proves adapter logic, not provider behaviour."""
import json

import httpx
import pytest

from app.services.llm import (
    MalformedLLMOutput,
    PermanentLLMError,
    TransientLLMError,
    parse_qualification,
    qualify_lead,
)

GOOD = {"score": 85, "tier": "HOT", "intent_category": "demo", "reasoning": "Asked for pricing."}
LEAD = {"lead_id": "l1", "name": "n", "company": "c", "email": "e@x.io", "message": "m", "source": {}}


@pytest.mark.parametrize("tier", ["HOT", "WARM", "COLD"])
def test_valid_tiers(tier):
    assert parse_qualification(json.dumps({**GOOD, "tier": tier})).tier == tier


@pytest.mark.parametrize("raw", [
    '{"score": 82, "tier": "HOT", "intent_category": "enterprise',  # truncated JSON
    "[]",  # not an object
    json.dumps({**GOOD, "score": 101}),
    json.dumps({**GOOD, "score": "85"}),  # string; strict mode refuses coercion
    json.dumps({**GOOD, "score": True}),  # bool is not an int here
    json.dumps({**GOOD, "tier": "LUKEWARM"}),
    json.dumps({**GOOD, "reasoning": "x" * 251}),
    json.dumps({k: v for k, v in GOOD.items() if k != "intent_category"}),
    json.dumps({**GOOD, "extra": 1}),
])
def test_rejects_invalid_output(raw):
    with pytest.raises(MalformedLLMOutput):
        parse_qualification(raw)


def _client(responses):
    calls = []

    def handler(request):
        calls.append(json.loads(request.content))
        status, body = responses[len(calls) - 1]
        return httpx.Response(status, content=body if isinstance(body, str) else json.dumps(body))

    return httpx.AsyncClient(transport=httpx.MockTransport(handler)), calls


async def test_self_correction_succeeds_on_second_attempt():
    client, calls = _client([(200, '{"broken'), (200, GOOD)])
    result, attempts = await qualify_lead(client, LEAD)
    assert result.score == 85 and attempts == 2
    assert calls[1]["correction"].startswith("invalid_json")  # 2nd call carries the error back


async def test_self_correction_is_bounded_to_two_attempts():
    client, calls = _client([(200, "nope"), (200, "still nope"), (200, GOOD)])
    with pytest.raises(MalformedLLMOutput):
        await qualify_lead(client, LEAD)
    assert len(calls) == 2


@pytest.mark.parametrize("status", [429, 502, 503, 504])
async def test_transient_statuses(status):
    client, _ = _client([(status, "{}")])
    with pytest.raises(TransientLLMError):
        await qualify_lead(client, LEAD)


async def test_client_error_is_permanent():
    client, _ = _client([(400, "{}")])
    with pytest.raises(PermanentLLMError):
        await qualify_lead(client, LEAD)


async def test_timeout_is_transient():
    def boom(request):
        raise httpx.ReadTimeout("slow", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(boom)) as client:
        with pytest.raises(TransientLLMError):
            await qualify_lead(client, LEAD)
