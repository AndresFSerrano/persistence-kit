import base64
import hashlib
import hmac
from urllib.parse import quote, urlencode

TOTP_DIGITS = 6
TOTP_STEP_SECONDS = 30
TOTP_SECRET_BYTES = 20
TOTP_DRIFT_STEPS = 1
NEVER_USED = -1


def encode_totp_secret(secret: bytes) -> str:
    return base64.b32encode(secret).decode("ascii").rstrip("=")


def _key(secret: str) -> bytes:
    return base64.b32decode(secret + "=" * (-len(secret) % 8))


def current_step(now: float) -> int:
    return int(now) // TOTP_STEP_SECONDS


def totp_code(secret: str, step: int) -> str:
    digest = hmac.new(_key(secret), step.to_bytes(8, "big"), hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    number = int.from_bytes(digest[offset : offset + 4], "big") & 0x7FFFFFFF
    return str(number % 10**TOTP_DIGITS).zfill(TOTP_DIGITS)


def matching_step(secret: str, code: str, now: float, *, after: int = NEVER_USED) -> int | None:
    middle = current_step(now)
    found = None
    for step in range(middle - TOTP_DRIFT_STEPS, middle + TOTP_DRIFT_STEPS + 1):
        same = hmac.compare_digest(totp_code(secret, step).encode(), code.encode())
        if same and step > after and found is None:
            found = step
    return found


def provisioning_uri(secret: str, *, account: str, issuer: str) -> str:
    label = f"{quote(issuer, safe='')}:{quote(account, safe='@')}"
    terms = {
        "secret": secret,
        "issuer": issuer,
        "algorithm": "SHA1",
        "digits": TOTP_DIGITS,
        "period": TOTP_STEP_SECONDS,
    }
    return f"otpauth://totp/{label}?{urlencode(terms, quote_via=quote)}"
