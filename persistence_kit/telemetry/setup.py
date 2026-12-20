"""``configure_observability``: logs, traces and the request context of an app in one call."""

import logging
from collections.abc import Iterable
from typing import Any, TextIO

from persistence_kit.telemetry.logs import configure_logging, environment_of
from persistence_kit.telemetry.middleware import DEFAULT_UNLOGGED_PATHS, RequestContextMiddleware
from persistence_kit.telemetry.scrubbing import SecretScrubber
from persistence_kit.telemetry.tracing import configure_tracing


def wrap_with_request_context(app: Any, **options: Any) -> None:
    """Put ``RequestContextMiddleware`` outside every other middleware of ``app``, tracing included.

    Outside the tracing middleware the context exists before the server span
    starts, so the span takes the transaction id as its trace id.
    """
    if getattr(app, "middleware_stack", None) is not None:
        raise RuntimeError("configure_observability must run before the app starts.")
    build = app.build_middleware_stack

    def build_middleware_stack() -> Any:
        return RequestContextMiddleware(build(), **options)

    app.build_middleware_stack = build_middleware_stack


def configure_observability(
    app: Any,
    settings: Any,
    *,
    scrubber: SecretScrubber | None = None,
    filters: Iterable[logging.Filter] = (),
    viewer_location: bool = False,
    simulated_location: tuple[str, str] | None = None,
    request_context: bool = True,
    span_processor: Any = None,
    stream: TextIO | None = None,
) -> None:
    """Logs with context, traces when ``OBSERVABILITY_ENABLED`` and ``OTLP_TRACES_ENDPOINT`` allow, and the request context.

    Call it once, after the routes and before the app starts. With
    ``request_context=False`` the app adds ``RequestContextMiddleware`` itself.
    """
    configure_logging(settings, scrubber=scrubber, filters=filters, stream=stream)
    health = getattr(settings, "healthcheck_path", "") or ""
    unlogged = tuple(path for path in (health, *DEFAULT_UNLOGGED_PATHS) if path)
    if getattr(settings, "observability_enabled", True):
        configure_tracing(
            app,
            settings,
            environment=environment_of(settings),
            span_processor=span_processor,
            excluded_paths=(health,) if health else (),
        )
    if request_context:
        wrap_with_request_context(
            app,
            trusted_proxy_hops=int(getattr(settings, "trusted_proxy_hops", 1)),
            viewer_location=viewer_location,
            simulated_location=simulated_location,
            unlogged_paths=unlogged,
        )
