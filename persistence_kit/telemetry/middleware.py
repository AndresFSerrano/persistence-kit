"""Pure ASGI middleware that opens the request context and writes one access line per request."""

import logging
import re
import time
from typing import Any
from urllib.parse import unquote

from persistence_kit.telemetry.context import (
    REQUEST_ID_HEADER,
    VIEWER_CITY_HEADER,
    VIEWER_COUNTRY_HEADER,
    RequestContext,
    client_ip_from,
    close_request_context,
    open_request_context,
    transaction_id_from,
    viewer_city_from,
    viewer_country_from,
)

ACCESS_LOGGER = "app.request"
ACCESS_EVENT = "http_request"
UNMATCHED_ROUTE = "unmatched"
SERVER_ERROR = 500
DEFAULT_UNLOGGED_PATHS = ("/docs", "/redoc", "/openapi.json")
REQUEST_ID_KEY = REQUEST_ID_HEADER.encode("latin-1")
FASTAPI_SCOPE = "fastapi"
EFFECTIVE_ROUTE = "effective_route_context"
PATH_PARAMETER = re.compile(r"\{(\w+)(?::[^}]*)?\}")


def level_for(status_code: int) -> int:
    if status_code >= 500:
        return logging.ERROR
    if status_code >= 400:
        return logging.WARNING
    return logging.INFO


def _path_of(route: Any) -> str | None:
    return getattr(route, "path_format", None) or getattr(route, "path", None)


def _included_path(scope: dict, route: Any) -> str | None:
    """The path FastAPI matched for a route of an included router, with the prefixes of every router above it."""
    fastapi_scope = scope.get(FASTAPI_SCOPE)
    included = fastapi_scope.get(EFFECTIVE_ROUTE) if isinstance(fastapi_scope, dict) else None
    if included is None or getattr(included, "original_route", None) is not route:
        return None
    return _path_of(getattr(included, "starlette_route", None)) or getattr(included, "path_format", None)


def _mount_prefix(scope: dict, path: str) -> str:
    """The prefix of the ``Mount`` the route lives under, with its own parameters back as ``{name}``."""
    root, app_root = scope.get("root_path") or "", scope.get("app_root_path")
    if app_root is None or not root.startswith(app_root):
        return ""
    params = scope.get("path_params") or {}
    named = set(PATH_PARAMETER.findall(path))
    free = {str(value): name for name, value in params.items() if name not in named}
    segments = []
    for segment in root[len(app_root) :].split("/"):
        name = free.pop(unquote(segment), None) if segment else None
        segments.append("{" + name + "}" if name else segment)
    return "/".join(segments).rstrip("/")


def route_template(scope: dict) -> str:
    """The full path template that matched: included router prefixes and mount prefixes included."""
    route = scope.get("route")
    path = _included_path(scope, route) or _path_of(route)
    if not path:
        return UNMATCHED_ROUTE
    return _mount_prefix(scope, path) + path


class ResponseWatch:
    """Adds ``X-Request-ID`` (the transaction id) to the response and keeps its status."""

    __slots__ = ("send", "transaction_id", "status")

    def __init__(self, send: Any, transaction_id: bytes) -> None:
        self.send = send
        self.transaction_id = transaction_id
        self.status = SERVER_ERROR

    async def __call__(self, message: dict) -> None:
        if message["type"] == "http.response.start":
            self.status = message["status"]
            message = {**message, "headers": [*message.get("headers", ()), (REQUEST_ID_KEY, self.transaction_id)]}
        await self.send(message)


class RequestContextMiddleware:
    """Opens the ``RequestContext`` of each HTTP request and logs it when it ends.

    The transaction id comes from ``traceparent``, else from an ``X-Request-ID``
    that is a UUID, else it is new; it goes back in ``X-Request-ID`` and in
    ``request.state.transaction_id``. The client address is the one
    ``trusted_proxy_hops`` proxies saw. ``viewer_location`` reads the CloudFront
    city and country headers; ``simulated_location`` stands in for them locally.
    """

    def __init__(
        self,
        app: Any,
        trusted_proxy_hops: int = 1,
        viewer_location: bool = False,
        simulated_location: tuple[str, str] | None = None,
        unlogged_paths: tuple[str, ...] = DEFAULT_UNLOGGED_PATHS,
    ) -> None:
        self.app = app
        self.trusted_proxy_hops = trusted_proxy_hops
        self.viewer_location = viewer_location
        self.simulated_location = simulated_location
        self.unlogged_paths = tuple(unlogged_paths)
        self.logger = logging.getLogger(ACCESS_LOGGER)

    def _context(self, scope: dict) -> RequestContext:
        headers = {name.decode("latin-1"): value.decode("latin-1") for name, value in scope["headers"]}
        peer = scope["client"][0] if scope.get("client") else None
        forwarded_for = headers.get("x-forwarded-for")
        context = RequestContext(
            transaction_id=transaction_id_from(headers),
            client_ip=client_ip_from(forwarded_for, peer, self.trusted_proxy_hops),
            forwarded_for=forwarded_for,
        )
        if self.viewer_location:
            context.client_city = viewer_city_from(headers.get(VIEWER_CITY_HEADER))
            context.client_country = viewer_country_from(headers.get(VIEWER_COUNTRY_HEADER))
        elif self.simulated_location:
            context.client_city, context.client_country = self.simulated_location
        return context

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        context = self._context(scope)
        scope.setdefault("state", {})["transaction_id"] = context.transaction_id
        token = open_request_context(context)
        watch = ResponseWatch(send, context.transaction_id.encode("ascii"))
        started = time.perf_counter()
        try:
            await self.app(scope, receive, watch)
        except Exception:
            self._log(scope, context, SERVER_ERROR, started)
            raise
        else:
            self._log(scope, context, watch.status, started)
        finally:
            close_request_context(token)

    def _log(self, scope: dict, context: RequestContext, status_code: int, started: float) -> None:
        if scope["path"].startswith(self.unlogged_paths):
            return
        self.logger.log(
            level_for(status_code),
            ACCESS_EVENT,
            extra={
                "method": scope["method"],
                "path": scope["path"],
                "route": route_template(scope),
                "status": status_code,
                "status_code": status_code,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                "forwarded_for": context.forwarded_for,
            },
        )
