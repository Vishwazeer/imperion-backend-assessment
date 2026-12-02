"""Unit: HMAC verification (no services)."""
from app.core.security import _DUMMY_SECRET, sign, verify_signature

BODY = b'{"external_lead_id":"1","email":"a@b.co"}'


def test_valid_signature_plain_and_prefixed():
    sig = sign("s3cret", BODY)
    assert verify_signature("s3cret", BODY, sig)
    assert verify_signature("s3cret", BODY, f"sha256={sig}")
    assert verify_signature("s3cret", BODY, sig.upper())


def test_rejects_missing_wrong_and_tampered():
    sig = sign("s3cret", BODY)
    assert not verify_signature("s3cret", BODY, None)
    assert not verify_signature("s3cret", BODY, "")
    assert not verify_signature("other", BODY, sig)
    assert not verify_signature("s3cret", BODY + b" ", sig)  # raw bytes matter, not parsed JSON


def test_unknown_tenant_never_verifies_even_with_dummy_key_signature():
    forged = sign(_DUMMY_SECRET.decode(), BODY)
    assert not verify_signature(None, BODY, forged)


def test_non_ascii_header_is_rejected_not_crashing():
    assert not verify_signature("s3cret", BODY, "é" * 64)
