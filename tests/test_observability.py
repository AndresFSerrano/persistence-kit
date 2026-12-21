import hashlib
import hmac
import io
import json
import logging
import uuid

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("opentelemetry.sdk")

from fastapi import Depends, FastAPI, HTTPException
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from persistence_kit import observability
from persistence_kit.observability import (
    PrivateDataScrubber,
    SecretScrubber,
    bind_log_context,
    bind_session,
    bind_user,
    client_city,
    client_country,
    client_ip,
    client_ip_from,
    configure_logging,
    configure_observability,
    current_transaction_id,
    record_security_event,
    redact,
    transaction_id_from,
    viewer_city_from,
    viewer_country_from,
)
from persistence_kit.restclient import MemoryRestClient
from persistence_kit.settings.app_settings import PersistenceKitSettings
from persistence_kit.telemetry.logs import HANDLER_NAME
from persistence_kit.telemetry.tracing import TracingState, trace_engine

ACTOR_KEY = "actor-key-for-tests-with-32-characters"
EXPORTER = InMemorySpanExporter()
PROCESSOR = SimpleSpanProcessor(EXPORTER)
TRACEPARENT_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
HTTP_CLIENT_LOGGERS = ("httpx", "httpx2")


def settings(**values) -> PersistenceKitSettings:
    base = {
        "service_name": "agenda",
        "service_version": "9.9.9",
        "environment": "test",
        "log_actor_key": ACTOR_KEY,
        "otlp_traces_endpoint": "",
        "healthcheck_path": "/api/v1/health",
        "trusted_proxy_hops": 1,
    }
    return PersistenceKitSettings(**{**base, **values})


@pytest.fixture(autouse=True)
def clean_logging():
    yield
    root = logging.getLogger()
    for handler in [found for found in root.handlers if found.get_name() == HANDLER_NAME]:
        root.removeHandler(handler)
    logging.getLogger("uvicorn.access").disabled = False


def lines(stream: io.StringIO) -> list[dict]:
    found = [json.loads(line) for line in stream.getvalue().splitlines() if line.strip()]
    return [line for line in found if line["logger"] not in HTTP_CLIENT_LOGGERS]


def access_lines(stream: io.StringIO) -> list[dict]:
    return [line for line in lines(stream) if line["event"] == "http_request"]


def fingerprint(username: str) -> str:
    return hmac.new(ACTOR_KEY.encode(), username.encode(), hashlib.sha256).hexdigest()[:16]


def who_acts() -> None:
    bind_log_context(business_id=42, actor="ana.perez@example.org")


def build_app(stream: io.StringIO, *, traced: bool = False, **options) -> FastAPI:
    app = FastAPI()

    @app.get("/api/v1/health")
    def health():
        return {"ok": True}

    @app.get("/api/v1/clients/{client_id}", dependencies=[Depends(who_acts)])
    def client(client_id: int):
        logging.getLogger("app.clients").info("client_read", extra={"client_id": client_id})
        return {"transaction_id": current_transaction_id()}

    @app.get("/api/v1/session")
    async def session():
        bind_session("session-1", "Luis.Gomez@example.org", "1234567890")
        logging.getLogger("app.session").info("session_read")
        return {"ip": client_ip(), "city": client_city(), "country": client_country()}

    @app.get("/api/v1/forbidden")
    def forbidden():
        record_security_event("forbidden", route="/api/v1/forbidden")
        raise HTTPException(status_code=403)

    @app.get("/api/v1/broken")
    def broken():
        raise RuntimeError("the row 'ana' broke")

    @app.get("/api/v1/outbound")
    async def outbound():
        rest = MemoryRestClient(name="market")
        rest.stub("GET", "/catalog", json={})
        await rest.get("/catalog")
        return dict(rest.calls[0].headers)

    configure_observability(
        app,
        settings(otlp_traces_endpoint="http://collector.test:4318/v1/traces" if traced else ""),
        stream=stream,
        span_processor=PROCESSOR if traced else None,
        **options,
    )
    return app


def test_each_request_gets_a_transaction_id_echoed_in_the_response_and_in_its_logs():
    stream = io.StringIO()
    client = TestClient(build_app(stream))

    response = client.get("/api/v1/clients/7")

    transaction_id = response.headers["x-request-id"]
    assert len(transaction_id) == 32 and response.json() == {"transaction_id": transaction_id}
    read, access = lines(stream)
    assert read["event"] == "client_read" and read["client_id"] == 7
    assert read["transaction_id"] == access["transaction_id"] == transaction_id
    assert read["service"] == "agenda" and read["version"] == "9.9.9" and read["environment"] == "test"
    assert {"timestamp", "level", "logger"} <= set(read)


def test_the_access_line_has_the_route_template_status_and_duration():
    stream = io.StringIO()
    client = TestClient(build_app(stream))

    client.get("/api/v1/clients/7")
    client.get("/nowhere/123")
    client.get("/api/v1/health")
    client.get("/openapi.json")

    found, missing = access_lines(stream)
    assert found["method"] == "GET" and found["route"] == "/api/v1/clients/{client_id}"
    assert found["status"] == found["status_code"] == 200 and found["level"] == "INFO"
    assert isinstance(found["duration_ms"], float)
    assert missing["route"] == "unmatched" and missing["status"] == 404 and missing["level"] == "WARNING"


def test_the_transaction_id_follows_traceparent_then_a_uuid_request_id():
    stream = io.StringIO()
    client = TestClient(build_app(stream))
    requested = uuid.uuid4()

    from_parent = client.get(
        "/api/v1/clients/1",
        headers={"traceparent": f"00-{TRACEPARENT_ID}-00f067aa0ba902b7-01", "X-Request-ID": str(requested)},
    )
    from_request = client.get("/api/v1/clients/1", headers={"X-Request-ID": str(requested)})
    refused = client.get("/api/v1/clients/1", headers={"X-Request-ID": "not-a-uuid<script>"})

    assert from_parent.headers["x-request-id"] == TRACEPARENT_ID
    assert from_request.headers["x-request-id"] == requested.hex
    assert len(refused.headers["x-request-id"]) == 32 and "script" not in refused.headers["x-request-id"]


def test_business_and_actor_bound_in_a_threaded_dependency_reach_every_line_without_the_username():
    stream = io.StringIO()
    client = TestClient(build_app(stream))

    client.get("/api/v1/clients/7")

    read, access = lines(stream)
    assert read["business_id"] == access["business_id"] == "42"
    assert read["actor"] == access["actor"] == fingerprint("ana.perez@example.org")
    assert "ana.perez" not in stream.getvalue()


def test_bind_session_keeps_user_session_and_document_and_location_is_simulated():
    stream = io.StringIO()
    client = TestClient(build_app(stream, simulated_location=("Medellín", "CO")))

    response = client.get("/api/v1/session", headers={"X-Forwarded-For": "203.0.113.9"})

    assert response.json() == {"ip": "203.0.113.9", "city": "Medellín", "country": "CO"}
    [line] = [found for found in lines(stream) if found["event"] == "session_read"]
    assert line["session_id"] == "session-1" and line["username"] == "luis.gomez"
    assert line["document"] == "1234567890" and line["client_ip"] == "203.0.113.9"


def test_viewer_location_comes_from_cloudfront_headers():
    stream = io.StringIO()
    client = TestClient(build_app(stream, viewer_location=True))

    response = client.get(
        "/api/v1/session",
        headers={"CloudFront-Viewer-City": "Bogot%C3%A1", "CloudFront-Viewer-Country": "co"},
    )

    assert response.json()["city"] == "Bogotá" and response.json()["country"] == "CO"


def test_a_security_event_is_a_warning_line_with_its_field():
    stream = io.StringIO()
    client = TestClient(build_app(stream))

    client.get("/api/v1/forbidden")

    [event] = [line for line in lines(stream) if line.get("security_event")]
    assert event["security_event"] == "forbidden" and event["level"] == "WARNING"
    assert event["logger"] == "security" and event["route"] == "/api/v1/forbidden"
    assert event["transaction_id"] == access_lines(stream)[0]["transaction_id"]


def test_a_failing_route_is_logged_as_a_server_error():
    stream = io.StringIO()
    client = TestClient(build_app(stream), raise_server_exceptions=False)

    response = client.get("/api/v1/broken")

    assert response.status_code == 500
    [access] = access_lines(stream)
    assert access["status"] == 500 and access["level"] == "ERROR" and access["route"] == "/api/v1/broken"


def test_traces_take_the_transaction_id_as_their_trace_id_and_the_rest_client_propagates_it():
    EXPORTER.clear()
    stream = io.StringIO()
    client = TestClient(build_app(stream, traced=True))

    response = client.get("/api/v1/outbound")
    client.get("/api/v1/health")

    transaction_id = response.headers["x-request-id"]
    sent = response.json()
    assert sent["X-Request-ID"] == transaction_id
    assert sent["traceparent"].split("-")[1] == transaction_id
    traced = {f"{span.context.trace_id:032x}" for span in EXPORTER.get_finished_spans()}
    assert traced == {transaction_id}
    assert all(span.attributes.get("http.route") != "/api/v1/health" for span in EXPORTER.get_finished_spans())


def test_an_incoming_traceparent_is_the_parent_of_the_server_span():
    EXPORTER.clear()
    client = TestClient(build_app(io.StringIO(), traced=True))

    client.get("/api/v1/clients/3", headers={"traceparent": f"00-{TRACEPARENT_ID}-00f067aa0ba902b7-01"})

    spans = EXPORTER.get_finished_spans()
    assert spans and all(f"{span.context.trace_id:032x}" == TRACEPARENT_ID for span in spans)


def test_tracing_stays_off_without_an_endpoint():
    from persistence_kit.observability import configure_tracing

    assert configure_tracing(FastAPI(), settings(otlp_traces_endpoint="")) is False


def test_a_traced_engine_is_instrumented_once_tracing_is_on():
    pytest.importorskip("aiosqlite")
    from sqlalchemy.ext.asyncio import create_async_engine

    build_app(io.StringIO(), traced=True)
    engine = trace_engine(create_async_engine("sqlite+aiosqlite:///:memory:"))

    assert engine in TracingState.traced_engines


def test_configure_observability_refuses_an_app_that_already_started():
    app = FastAPI()
    app.middleware_stack = app.build_middleware_stack()

    with pytest.raises(RuntimeError):
        configure_observability(app, settings(), stream=io.StringIO())


def test_the_text_format_is_one_readable_line():
    stream = io.StringIO()
    configure_logging(settings(log_format="text"), stream=stream)

    logging.getLogger("app.text").warning("saved password=hunter2", extra={"token": "abc"})

    line = stream.getvalue().strip()
    assert " WARNING app.text saved password=*** " in line and "token=***" in line and "hunter2" not in line


def test_configuring_twice_keeps_one_handler_and_app_filters_run():
    class DropNoise(logging.Filter):
        def filter(self, record: logging.LogRecord) -> bool:
            return record.getMessage() != "noise"

    stream = io.StringIO()
    configure_logging(settings(), stream=io.StringIO())
    configure_logging(settings(), stream=stream, filters=[DropNoise()])

    logging.getLogger("app.filters").warning("noise")
    logging.getLogger("app.filters").warning("signal")

    assert [line["event"] for line in lines(stream)] == ["signal"]
    assert [found.get_name() for found in logging.getLogger().handlers].count(HANDLER_NAME) == 1


def test_the_secret_scrubber_hides_tokens_passwords_secret_fields_and_documents():
    stream = io.StringIO()
    configure_logging(settings(), stream=stream)
    jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbmEifQ.c2lnbmF0dXJl"

    logging.getLogger("app.secrets").warning(
        f"login with {jwt} and clave: s3creta",
        extra={"authorization": "Bearer x", "documento": "1234567890", "body": {"password": "p", "note": jwt}},
    )

    [line] = lines(stream)
    assert line["event"] == "login with [token] and clave: ***"
    assert line["authorization"] == "***" and line["documento"] == "***7890"
    assert line["body"] == {"password": "***", "note": "[token]"}


def test_the_secret_scrubber_redacts_tracebacks():
    stream = io.StringIO()
    configure_logging(settings(), stream=stream)

    try:
        raise ValueError("password=hunter2")
    except ValueError:
        logging.getLogger("app.errors").exception("failed")

    [line] = lines(stream)
    assert "ValueError: password=***" in line["exception"] and "hunter2" not in stream.getvalue()


class FakeDriverError(Exception):
    sqlstate = "23505"
    constraint_name = "clients_phone_key"


FakeDriverError.__module__ = "asyncpg.exceptions"


def test_the_private_data_scrubber_hides_values_from_errors_and_quoted_text():
    stream = io.StringIO()
    configure_logging(settings(), stream=stream, scrubber=PrivateDataScrubber())

    duplicate = FakeDriverError("duplicate key DETAIL: Key (phone)=(3001234567) already exists.")
    typed = ValueError("client 'Ana Pérez' with id 30012345678")
    try:
        raise duplicate
    except FakeDriverError as error:
        logging.getLogger("app.db").error("insert failed: %s", error, exc_info=True)
    logging.getLogger("app.db").warning("refused: %s", typed, extra={"detail": "x [SQL: select 1]"})

    failed, quoted = lines(stream)
    assert "3001234567" not in stream.getvalue() and "Ana Pérez" not in stream.getvalue()
    assert "constraint_name=clients_phone_key" in failed["event"]
    assert "FakeDriverError" in failed["exception"]
    assert quoted["event"] == "refused: ValueError: client <oculto> with id <oculto>"
    assert quoted["detail"] == "x <oculto>"


def test_the_private_data_scrubber_keeps_only_field_names_of_validation_errors():
    from pydantic import BaseModel, ValidationError

    class Client(BaseModel):
        phone: int

    stream = io.StringIO()
    configure_logging(settings(), stream=stream, scrubber=PrivateDataScrubber())
    try:
        Client(phone="ana-3001234567")
    except ValidationError as error:
        logging.getLogger("app.validation").warning("refused: %s", error)

    [line] = lines(stream)
    assert line["event"] == "refused: ValidationError: phone (int_parsing)"


def test_a_secret_scrubber_subclass_can_hide_more():
    class HidePhones(SecretScrubber):
        def value(self, key, value):
            return "***" if key == "phone" else super().value(key, value)

    stream = io.StringIO()
    configure_logging(settings(), stream=stream, scrubber=HidePhones())
    logging.getLogger("app.custom").info("saved", extra={"phone": "3001234567"})

    assert lines(stream)[0]["phone"] == "***"


def test_outside_a_request_binding_does_nothing_and_there_is_no_transaction():
    bind_log_context(business_id=1, actor="ana")
    bind_user("ana")
    bind_session("s")

    assert current_transaction_id() is None and client_ip() is None


@pytest.mark.parametrize(
    ("forwarded", "peer", "hops", "expected"),
    [
        ("203.0.113.9, 10.0.0.2", "10.0.0.1", 1, "10.0.0.2"),
        ("203.0.113.9, 10.0.0.2", "10.0.0.1", 2, "203.0.113.9"),
        ("203.0.113.9", "10.0.0.1", 2, "10.0.0.1"),
        (None, "10.0.0.1", 1, "10.0.0.1"),
        ("203.0.113.9", "10.0.0.1", 0, "10.0.0.1"),
    ],
)
def test_the_client_address_is_the_one_the_trusted_proxies_saw(forwarded, peer, hops, expected):
    assert client_ip_from(forwarded, peer, hops) == expected


def test_viewer_headers_are_validated():
    assert viewer_city_from("Medell%C3%ADn") == "Medellín"
    assert viewer_city_from("x" * 81) is None and viewer_city_from("") is None
    assert viewer_country_from(" co ") == "CO" and viewer_country_from("COL") is None


def test_a_zero_trace_id_or_a_nil_uuid_never_becomes_the_transaction_id():
    zero = transaction_id_from({"traceparent": f"00-{'0' * 32}-00f067aa0ba902b7-01"})
    nil = transaction_id_from({"x-request-id": str(uuid.UUID(int=0))})

    assert zero != "0" * 32 and nil != "0" * 32 and len(zero) == len(nil) == 32


def test_redact_leaves_plain_text_alone():
    assert redact("nothing to hide here") == "nothing to hide here"


def test_the_root_package_exports_the_observability_helpers():
    import persistence_kit

    assert persistence_kit.configure_observability is observability.configure_observability
    assert persistence_kit.record_security_event is record_security_event
    with pytest.raises(AttributeError):
        observability.missing_helper


def test_the_rest_client_keeps_headers_the_caller_set_and_adds_nothing_outside_a_request():
    from persistence_kit.restclient.tracing import propagate_context
    from persistence_kit.telemetry.context import RequestContext, close_request_context, open_request_context

    outside: dict[str, str] = {}
    propagate_context(outside)
    token = open_request_context(RequestContext(transaction_id=TRACEPARENT_ID))
    try:
        chosen = {"x-request-id": "chosen-by-caller"}
        propagate_context(chosen)
        fresh: dict[str, str] = {}
        propagate_context(fresh)
    finally:
        close_request_context(token)

    assert "X-Request-ID" not in outside
    assert chosen == {"x-request-id": "chosen-by-caller"}
    assert fresh["X-Request-ID"] == TRACEPARENT_ID


def test_extra_fields_named_like_the_context_do_not_collide_and_the_explicit_value_wins():
    stream = io.StringIO()
    app = build_app(stream)

    @app.get("/api/v1/explicit", dependencies=[Depends(who_acts)])
    def explicit():
        logging.getLogger("app.explicit").info(
            "explicit_fields",
            extra={"business_id": "b-77", "username": "other", "actor": "job", "session_id": "s-9", "document": "99887766"},
        )
        return {}

    response = TestClient(app).get("/api/v1/explicit", headers={"X-Forwarded-For": "203.0.113.9"})

    assert response.status_code == 200
    explicit_line, access = lines(stream)
    assert explicit_line["business_id"] == "b-77" and explicit_line["username"] == "other"
    assert explicit_line["actor"] == "job" and explicit_line["session_id"] == "s-9"
    assert explicit_line["document"] == "***7766" and "99887766" not in stream.getvalue()
    assert explicit_line["client_ip"] == "203.0.113.9"
    assert explicit_line["transaction_id"] == access["transaction_id"] == response.headers["x-request-id"]
    assert access["business_id"] == "42" and access["actor"] == fingerprint("ana.perez@example.org")


def test_extra_context_fields_outside_a_request_are_written_as_given():
    stream = io.StringIO()
    configure_logging(settings(), stream=stream)

    logging.getLogger("app.jobs").info("job_done", extra={"business_id": 5, "transaction_id": "job-1"})

    [line] = lines(stream)
    assert line["business_id"] == 5 and line["transaction_id"] == "job-1"


def test_a_security_event_may_carry_context_named_fields():
    stream = io.StringIO()
    app = build_app(stream)

    @app.post("/api/v1/login")
    def login():
        record_security_event("login_failed", username="intruder", business_id="b-1", client_ip="198.51.100.4")
        raise HTTPException(status_code=401)

    response = TestClient(app).post("/api/v1/login")

    [event] = [line for line in lines(stream) if line.get("security_event")]
    assert event["security_event"] == "login_failed" and event["level"] == "WARNING"
    assert event["username"] == "intruder" and event["business_id"] == "b-1" and event["client_ip"] == "198.51.100.4"
    assert event["transaction_id"] == response.headers["x-request-id"]


def test_an_audit_line_keeps_its_own_business_and_actor_over_the_request_context():
    stream = io.StringIO()
    app = build_app(stream)
    audit = logging.getLogger("audit")

    @app.post("/api/v1/audited", dependencies=[Depends(who_acts)])
    def audited():
        audit.info("operator_audit", extra={"audit": True, "business_id": "b-9", "actor": "operator", "action": "suspend"})
        record = audit.makeRecord(audit.name, logging.INFO, __file__, 0, "operator_audit", (), None)
        for field, value in {"audit": True, "business_id": "b-10", "entry_hash": "abc"}.items():
            setattr(record, field, value)
        audit.handle(record)
        return {}

    response = TestClient(app).post("/api/v1/audited")

    by_extra, by_record = [line for line in lines(stream) if line.get("audit")]
    assert by_extra["audit"] is True and by_extra["business_id"] == "b-9" and by_extra["actor"] == "operator"
    assert by_extra["action"] == "suspend" and by_extra["transaction_id"] == response.headers["x-request-id"]
    assert by_record["business_id"] == "b-10" and by_record["entry_hash"] == "abc"
    assert by_record["actor"] == fingerprint("ana.perez@example.org")
    assert by_record["transaction_id"] == response.headers["x-request-id"]


def test_app_filters_see_the_request_context_on_the_record():
    seen: list[tuple] = []

    class Spy(logging.Filter):
        def filter(self, record: logging.LogRecord) -> bool:
            seen.append((record.getMessage(), record.business_id, record.transaction_id))
            return True

    stream = io.StringIO()
    app = build_app(stream, filters=[Spy()])

    response = TestClient(app).get("/api/v1/clients/7")

    assert ("client_read", "42", response.headers["x-request-id"]) in seen


def test_a_formatter_of_the_kit_on_another_handler_still_writes_the_context():
    from persistence_kit.observability import JsonLogFormatter

    stream, side = io.StringIO(), io.StringIO()
    app = build_app(stream)
    handler = logging.StreamHandler(side)
    handler.setFormatter(JsonLogFormatter(service="side"))
    logger = logging.getLogger("app.side")
    logger.addHandler(handler)
    logger.propagate = False

    @app.get("/api/v1/side", dependencies=[Depends(who_acts)])
    def side_route():
        logger.info("side_line", extra={"username": "explicit"})
        return {}

    try:
        response = TestClient(app).get("/api/v1/side")
    finally:
        logger.removeHandler(handler)
        logger.propagate = True

    line = json.loads(side.getvalue())
    assert line["transaction_id"] == response.headers["x-request-id"]
    assert line["business_id"] == "42" and line["username"] == "explicit"


def nested_app(stream: io.StringIO) -> FastAPI:
    from fastapi import APIRouter

    orders = APIRouter(prefix="/businesses/{business_id}")

    @orders.get("/orders/{order_id}")
    def order(business_id: str, order_id: int):
        return {}

    service = APIRouter(prefix="/v1")
    service.include_router(orders)
    api = APIRouter(prefix="/api/market")
    api.include_router(service)

    tenant_app = FastAPI()
    tenant_routes = APIRouter(prefix="/things")

    @tenant_routes.get("/{thing}")
    def thing(thing: str):
        return {}

    tenant_app.include_router(tenant_routes)

    app = FastAPI()
    app.include_router(api)
    app.mount("/tenants/{tenant}", tenant_app)
    app.mount("/admin", tenant_app)
    configure_observability(app, settings(), stream=stream)
    return app


def test_the_route_of_nested_routers_carries_every_prefix():
    stream = io.StringIO()
    client = TestClient(nested_app(stream))

    response = client.get("/api/market/v1/businesses/b1/orders/7")

    assert response.status_code == 200
    [access] = access_lines(stream)
    assert access["route"] == "/api/market/v1/businesses/{business_id}/orders/{order_id}"
    assert access["path"] == "/api/market/v1/businesses/b1/orders/7"


def test_the_route_under_a_mount_carries_the_mount_prefix_as_a_template():
    stream = io.StringIO()
    client = TestClient(nested_app(stream))

    with_parameter = client.get("/tenants/acme/things/lamp")
    plain = client.get("/admin/things/lamp")

    assert with_parameter.status_code == plain.status_code == 200
    first, second = access_lines(stream)
    assert first["route"] == "/tenants/{tenant}/things/{thing}"
    assert second["route"] == "/admin/things/{thing}"


class EchoHeaders:
    """A real HTTP server on localhost that answers with the headers it received."""

    def __enter__(self) -> str:
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                body = json.dumps(dict(self.headers.items())).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                return None

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def __exit__(self, *exc) -> None:
        self.server.shutdown()
        self.server.server_close()


def test_httpx2_calls_are_traced_and_carry_the_transaction_id():
    httpx2 = pytest.importorskip("httpx2")
    EXPORTER.clear()
    with EchoHeaders() as base_url:
        app = build_app(io.StringIO(), traced=True)

        @app.get("/api/v1/outbound-httpx2")
        async def outbound_httpx2():
            async with httpx2.AsyncClient() as client:
                sent_async = (await client.get(f"{base_url}/async")).json()
            with httpx2.Client() as client:
                sent_sync = client.get(f"{base_url}/sync", headers={"X-Request-ID": "chosen"}).json()
            return {"async": sent_async, "sync": sent_sync}

        response = TestClient(app).get("/api/v1/outbound-httpx2")

    transaction_id = response.headers["x-request-id"]
    sent = {name: {key.lower(): value for key, value in headers.items()} for name, headers in response.json().items()}
    assert sent["async"]["x-request-id"] == transaction_id
    assert sent["sync"]["x-request-id"] == "chosen"
    assert sent["async"]["traceparent"].split("-")[1] == transaction_id
    assert sent["sync"]["traceparent"].split("-")[1] == transaction_id
    clients = [span for span in EXPORTER.get_finished_spans() if span.kind.name == "CLIENT"]
    assert len(clients) == 2 and {f"{span.context.trace_id:032x}" for span in clients} == {transaction_id}
    assert {f"{span.context.span_id:016x}" for span in clients} == {
        sent["async"]["traceparent"].split("-")[2],
        sent["sync"]["traceparent"].split("-")[2],
    }


def test_each_http_client_module_is_instrumented_once():
    httpx2 = pytest.importorskip("httpx2")
    build_app(io.StringIO(), traced=True)
    build_app(io.StringIO(), traced=True)

    assert [module for module in TracingState.http_clients if module is httpx2] == [httpx2]
