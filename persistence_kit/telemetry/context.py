"""The context of the current request, shared by the logs, the traces and the REST client.

``RequestContextMiddleware`` opens one ``RequestContext`` per request. The bind
helpers fill it in place, so a value bound inside a dependency that FastAPI runs
in a worker thread is still seen by the logs written later in the same request.
This module only imports the standard library.
"""

import hashlib
import hmac
import re
import secrets
import uuid
from contextvars import ContextVar, Token
from dataclasses import dataclass
from urllib.parse import unquote

REQUEST_ID_HEADER = "x-request-id"
TRACEPARENT_HEADER = "traceparent"
VIEWER_CITY_HEADER = "cloudfront-viewer-city"
VIEWER_COUNTRY_HEADER = "cloudfront-viewer-country"
ACTOR_FINGERPRINT_LENGTH = 16
MAX_CITY_LENGTH = 80
COUNTRY_CODE = re.compile(r"[A-Z]{2}")
TRACEPARENT = re.compile(r"^[0-9a-f]{2}-([0-9a-f]{32})-[0-9a-f]{16}-[0-9a-f]{2}$")


@dataclass(slots=True)
class RequestContext:
    transaction_id: str
    client_ip: str | None = None
    client_city: str | None = None
    client_country: str | None = None
    forwarded_for: str | None = None
    session_id: str | None = None
    username: str | None = None
    document: str | None = None
    business_id: str | None = None
    actor: str | None = None


@dataclass(slots=True)
class ActorKey:
    secret: bytes


_current: ContextVar[RequestContext | None] = ContextVar("persistence_kit_request_context", default=None)
_actor_key = ActorKey(secrets.token_bytes(32))


def open_request_context(context: RequestContext) -> Token:
    return _current.set(context)


def close_request_context(token: Token) -> None:
    _current.reset(token)


def current_context() -> RequestContext | None:
    return _current.get()


def current_transaction_id() -> str | None:
    context = _current.get()
    return context.transaction_id if context else None


def set_actor_key(secret: str) -> None:
    """Key the actor fingerprint with ``LOG_ACTOR_KEY``. Empty keeps a random key of this process."""
    if secret:
        _actor_key.secret = secret.encode("utf-8")


def actor_fingerprint(username: str) -> str:
    """First 16 hex characters of HMAC-SHA256(LOG_ACTOR_KEY, username)."""
    digest = hmac.new(_actor_key.secret, username.encode("utf-8"), hashlib.sha256).hexdigest()
    return digest[:ACTOR_FINGERPRINT_LENGTH]


def bind_user(username: str | None, document: str | None = None) -> None:
    """Log the user of the request in clear (the part before ``@``, lower case) and, if given, its document."""
    context = _current.get()
    if context is None:
        return
    if username:
        context.username = username.split("@", 1)[0].strip().lower()
    if document:
        context.document = str(document)


def bind_session(session_id: object, username: str | None = None, document: str | None = None) -> None:
    context = _current.get()
    if context is None:
        return
    context.session_id = str(session_id)
    bind_user(username, document)


def bind_log_context(*, business_id: object | None = None, actor: str | None = None) -> None:
    """Attach the business and the actor to the logs of the current request.

    ``actor`` is the username in clear: only its HMAC fingerprint is kept, never the name.
    """
    context = _current.get()
    if context is None:
        return
    if business_id is not None:
        context.business_id = str(business_id)
    if actor:
        context.actor = actor_fingerprint(actor)


def client_ip() -> str | None:
    context = _current.get()
    return context.client_ip if context else None


def client_city() -> str | None:
    context = _current.get()
    return context.client_city if context else None


def client_country() -> str | None:
    context = _current.get()
    return context.client_country if context else None


def _utf8_of(value: str) -> str:
    try:
        return value.encode("latin-1").decode("utf-8")
    except UnicodeError:
        return value


def viewer_city_from(value: str | None) -> str | None:
    """The city of ``CloudFront-Viewer-City``, which may arrive URL encoded."""
    city = unquote(_utf8_of(value or "")).strip()
    if not city or len(city) > MAX_CITY_LENGTH or not city.isprintable():
        return None
    return city


def viewer_country_from(value: str | None) -> str | None:
    """The two-letter ISO code of ``CloudFront-Viewer-Country``."""
    code = (value or "").strip().upper()
    return code if COUNTRY_CODE.fullmatch(code) else None


def client_ip_from(forwarded_for: str | None, peer: str | None, trusted_proxy_hops: int) -> str | None:
    chain = [hop.strip() for hop in (forwarded_for or "").split(",") if hop.strip()]
    if 0 < trusted_proxy_hops <= len(chain):
        return chain[-trusted_proxy_hops]
    return peer


def transaction_id_from(headers: dict[str, str]) -> str:
    """The trace id of ``traceparent``, else ``X-Request-ID`` when it is a UUID, else a new one; 32 hex."""
    parent = TRACEPARENT.match(headers.get(TRACEPARENT_HEADER, ""))
    if parent and int(parent.group(1), 16):
        return parent.group(1)
    try:
        requested = uuid.UUID(headers.get(REQUEST_ID_HEADER, ""))
    except ValueError:
        return uuid.uuid4().hex
    return requested.hex if requested.int else uuid.uuid4().hex
