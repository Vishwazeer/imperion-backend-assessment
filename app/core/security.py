import hashlib
import hmac

# Used when the tenant slug is unknown so the 401 path costs the same HMAC work.
_DUMMY_SECRET = b"imperion-unknown-tenant-dummy-secret"


def sign(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify_signature(secret: str | None, body: bytes, header_value: str | None) -> bool:
    """Constant-time HMAC-SHA256 check over the raw body. Accepts `<hex>` or `sha256=<hex>`."""
    provided = (header_value or "").strip()
    if provided.startswith("sha256="):
        provided = provided[len("sha256="):]
    key = secret.encode() if secret else _DUMMY_SECRET
    expected = hmac.new(key, body, hashlib.sha256).hexdigest()
    # bytes, not str: compare_digest raises TypeError on non-ASCII str input (attacker-controlled header).
    ok = hmac.compare_digest(expected.encode(), provided.lower().encode("utf-8", "replace"))
    return ok and secret is not None and bool(provided)


def hash_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode()).hexdigest()
