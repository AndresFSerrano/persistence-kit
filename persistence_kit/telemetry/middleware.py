"""Pure ASGI middleware that opens the request context and writes one access line per request."""

import logging
import time
from typing import Any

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


def level_for(status_code: int) -> int:
    if status_code >= 500:
        return logging.ERROR
    if status_code >= 400:
        return logging.WARNING
    return logging.INFO


def route_template(scope: dict) -> str:
    return getattr(scope.get("route"), "path", None) or UNMATCHED_ROUTE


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
