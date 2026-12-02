"""Unit: legacy payload parsing (moved from legacy_processor) and JSON log shape."""
import json
import logging

import pytest
from pydantic import ValidationError

from app.core.logging import JsonFormatter, correlation_id_var, log_event
from app.services.legacy_processor import parse_lead_payload


def test_payload_normalises():
    p = parse_lead_payload({"external_lead_id": 42, "email": " A@B.Co ", "extra": "ignored"})
    assert p.external_lead_id == "42" and p.email == "a@b.co"


@pytest.mark.parametrize("raw", [
    {},
    {"external_lead_id": "1"},
    {"email": "a@b.co"},
    {"external_lead_id": "", "email": "a@b.co"},
    {"external_lead_id": "1", "email": "not-an-email"},
    {"external_lead_id": True, "email": "a@b.co"},
    {"external_lead_id": "1", "email": "a@b.co", "name": None},  # legacy turned this into "None"
])
def test_payload_rejects(raw):
    with pytest.raises(ValidationError):
        parse_lead_payload(raw)


def test_json_log_has_required_fields_and_redacts_secrets():
    records = []

    class Capture(logging.Handler):
        def emit(self, record):
            records.append(JsonFormatter().format(record))

    log = logging.getLogger("test.json")
    log.addHandler(Capture())
    log.setLevel(logging.INFO)
    correlation_id_var.set("cid-123")
    log_event(log, "unit.event", tenant_id="t1", lead_id="l1", webhook_secret="hunter2")
    out = json.loads(records[0])
    for key in ("timestamp", "level", "correlation_id", "tenant_id", "lead_id", "event"):
        assert key in out
    assert out["event"] == "unit.event" and out["correlation_id"] == "cid-123"
    assert out["tenant_id"] == "t1" and out["webhook_secret"] == "[REDACTED]"
