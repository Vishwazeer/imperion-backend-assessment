"""Local mock LLM + CRM. Deterministic by default so the Docker test suite runs offline.

Changes from the starter mock (documented in ARCHITECTURE.md §8):
* The global "every 7th LLM call is malformed" rule is now opt-in (MOCK_LLM_MALFORMED_EVERY),
  because a global counter makes per-test assertions order-dependent. Failure modes are
  triggered explicitly by markers in the lead message instead.
* Tier is derived from keywords so HOT/WARM/COLD can all be exercised.
* CRM keeps the starter semantics (503, 503, 200, then 409 for a repeated X-Delivery-ID) but
  the storm length is configurable per tenant URL via `?fail_first=N`, and a delivery id that
  already synced always gets 409 (so a repeated delivery id can never create a 2nd record).
* Per-lead / per-delivery stats endpoints let tests assert exact call counts.
"""
import asyncio
import os
import random
from collections import defaultdict
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel

app = FastAPI(title="Imperion Mock External Services", version="0.2.0")

MALFORMED_EVERY = int(os.environ.get("MOCK_LLM_MALFORMED_EVERY", "0"))
CRM_RANDOM_503_RATE = float(os.environ.get("MOCK_CRM_RANDOM_503_RATE", "0"))

_llm_request_counter = 0
_llm_calls_by_lead: dict[str, int] = defaultdict(int)
_crm_delivery_attempts: dict[str, int] = defaultdict(int)
_crm_synced: dict[str, str] = {}  # delivery_id -> crm_record_id
_crm_correlation: dict[str, list[str | None]] = defaultdict(list)
_crm_deliveries_by_lead: dict[str, set[str]] = defaultdict(set)
_crm_total_attempts = 0
_crm_duplicate_conflicts = 0


class QualifyRequest(BaseModel):
    lead_id: str | int
    name: str
    company: str
    email: str
    message: str


def _tier_for(message: str) -> tuple[int, str, str]:
    m = message.lower()
    if any(k in m for k in ("pricing", "demo", "urgent", "buy")):
        return 85, "HOT", "high_intent_demo"
    if any(k in m for k in ("info", "question", "learn", "compare")):
        return 55, "WARM", "research"
    return 15, "COLD", "low_intent"


@app.post("/mock-llm/qualify")
async def mock_llm_qualify(payload: QualifyRequest) -> Response:
    global _llm_request_counter
    _llm_request_counter += 1
    lead = str(payload.lead_id)
    _llm_calls_by_lead[lead] += 1
    n = _llm_calls_by_lead[lead]
    msg = payload.message

    if "TRIGGER_LLM_503" in msg and n <= 2:
        return JSONResponse(status_code=503, content={"error": "overloaded"})
    if "TRIGGER_LLM_429" in msg and n <= 1:
        return JSONResponse(status_code=429, content={"error": "rate_limited"})
    if (
        "TRIGGER_MALFORMED_JSON" in msg
        or ("TRIGGER_MALFORMED_ONCE" in msg and n == 1)
        or (MALFORMED_EVERY and _llm_request_counter % MALFORMED_EVERY == 0)
    ):
        return Response(content='{"score": 82, "tier": "HOT", "intent_category": "enterprise',
                        media_type="application/json", status_code=200)
    if "TRIGGER_INVALID_SCHEMA" in msg:
        return JSONResponse(status_code=200, content={"score": 150, "tier": "SCORCHING",
                                                      "intent_category": "x", "reasoning": "r" * 400})

    score, tier, intent = _tier_for(msg)
    return JSONResponse(status_code=200, content={
        "score": score, "tier": tier, "intent_category": intent,
        "reasoning": f"Deterministic mock assessment: {tier.lower()} signals in message.",
    })


@app.get("/mock-llm/stats")
async def mock_llm_stats(lead_id: str | None = None) -> dict[str, Any]:
    return {"total_calls": _llm_request_counter, "lead_calls": _llm_calls_by_lead.get(lead_id, 0) if lead_id else None}


@app.post("/mock-crm/leads")
async def mock_crm_leads(
    payload: dict[str, Any],
    fail_first: int = Query(2, ge=0),
    delay_ms: int = Query(0, ge=0, le=10_000),
    x_delivery_id: str | None = Header(default=None, alias="X-Delivery-ID"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> JSONResponse:
    global _crm_total_attempts, _crm_duplicate_conflicts

    if not x_delivery_id:
        raise HTTPException(status_code=400, detail="X-Delivery-ID header is required")

    _crm_total_attempts += 1
    _crm_delivery_attempts[x_delivery_id] += 1
    attempt = _crm_delivery_attempts[x_delivery_id]
    _crm_correlation[x_delivery_id].append(x_correlation_id)
    _crm_deliveries_by_lead[str(payload.get("lead_id"))].add(x_delivery_id)

    if delay_ms:
        await asyncio.sleep(delay_ms / 1000)  # latency spike
    if x_delivery_id in _crm_synced:
        _crm_duplicate_conflicts += 1
        return JSONResponse(status_code=409, content={"error": "duplicate_delivery_detected",
                                                      "crm_record_id": _crm_synced[x_delivery_id]})
    if attempt <= fail_first or (CRM_RANDOM_503_RATE and random.random() < CRM_RANDOM_503_RATE):
        return JSONResponse(status_code=503, content={"error": "service_unavailable", "attempt": attempt,
                                                      "delivery_id": x_delivery_id})
    _crm_synced[x_delivery_id] = f"crm_{uuid4().hex[:12]}"
    return JSONResponse(status_code=200, content={"status": "synced", "crm_record_id": _crm_synced[x_delivery_id]})


@app.get("/mock-crm/stats")
async def mock_crm_stats(delivery_id: str | None = None, lead_id: str | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"total_attempts": _crm_total_attempts, "duplicate_conflicts": _crm_duplicate_conflicts}
    if delivery_id:
        out["delivery"] = {"attempts": _crm_delivery_attempts.get(delivery_id, 0),
                           "synced": delivery_id in _crm_synced,
                           "correlation_ids": _crm_correlation.get(delivery_id, [])}
    if lead_id:
        ids = sorted(_crm_deliveries_by_lead.get(lead_id, set()))
        out["lead"] = {"delivery_ids": ids, "records_created": sum(1 for d in ids if d in _crm_synced)}
    return out
