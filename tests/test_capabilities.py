import subprocess
import sys


def test_root_import_does_not_eagerly_load_optional_capabilities():
    code = (
        "import sys; "
        "import persistence_kit; "
        "print('fastapi' in sys.modules, 'jwt' in sys.modules, 'boto3' in sys.modules, "
        "'jinja2' in sys.modules)"
    )

    result = subprocess.run(
        [sys.executable, "-c", code],
        check=True,
        capture_output=True,
        text=True,
    )

    assert result.stdout.strip() == "False False False False"


def test_repository_factory_does_not_load_boto3_until_dynamodb_is_used():
    code = (
        "import sys; "
        "from persistence_kit.repository_factory.factory.repository_factory import get_repo; "
        "print('boto3' in sys.modules)"
    )

    result = subprocess.run(
        [sys.executable, "-c", code],
        check=True,
        capture_output=True,
        text=True,
    )

    assert result.stdout.strip() == "False"


def test_observability_does_not_load_opentelemetry_or_fastapi_until_used():
    code = (
        "import sys; "
        "import persistence_kit; "
        "from persistence_kit import observability; "
        "from persistence_kit.observability import bind_log_context, configure_logging, record_security_event; "
        "from persistence_kit.repository.sqlalchemy_repo.sqlalchemy_engine import get_engine; "
        "print(any(name.startswith('opentelemetry.sdk') for name in sys.modules), "
        "'opentelemetry.instrumentation' in sys.modules, 'fastapi' in sys.modules, "
        "'prometheus_client' in sys.modules)"
    )

    result = subprocess.run(
        [sys.executable, "-c", code],
        check=True,
        capture_output=True,
        text=True,
    )

    assert result.stdout.strip() == "False False False False"
