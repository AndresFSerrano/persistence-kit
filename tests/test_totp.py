from urllib.parse import parse_qs, unquote, urlsplit

import pytest

from persistence_kit.security.totp import (
    current_step,
    encode_totp_secret,
    matching_step,
    provisioning_uri,
    totp_code,
)

RFC_SECRET = encode_totp_secret(b"12345678901234567890")
NOW = 1_800_000_015.0


@pytest.mark.parametrize(
    ("moment", "code"),
    [
        (59, "287082"),
        (1_111_111_109, "081804"),
        (1_111_111_111, "050471"),
        (1_234_567_890, "005924"),
        (2_000_000_000, "279037"),
        (20_000_000_000, "353130"),
    ],
)
def test_codes_match_the_vectors_of_rfc_6238(moment, code):
    assert totp_code(RFC_SECRET, current_step(moment)) == code


def test_the_previous_and_the_next_code_are_accepted_and_the_farther_ones_are_not():
    middle = current_step(NOW)
    found = {drift: matching_step(RFC_SECRET, totp_code(RFC_SECRET, middle + drift), NOW) for drift in range(-2, 3)}

    assert found == {-2: None, -1: middle - 1, 0: middle, 1: middle + 1, 2: None}


def test_a_code_of_a_step_already_used_is_refused():
    middle = current_step(NOW)

    assert matching_step(RFC_SECRET, totp_code(RFC_SECRET, middle), NOW, after=middle) is None
    assert matching_step(RFC_SECRET, totp_code(RFC_SECRET, middle + 1), NOW, after=middle) == middle + 1


def test_the_uri_names_the_issuer_and_the_account():
    uri = urlsplit(provisioning_uri(RFC_SECRET, account="ana+1@example.org", issuer="Mi Marca"))
    terms = {name: values[0] for name, values in parse_qs(uri.query).items()}

    assert (uri.scheme, uri.netloc) == ("otpauth", "totp")
    assert unquote(uri.path) == "/Mi Marca:ana+1@example.org"
    assert terms == {"secret": RFC_SECRET, "issuer": "Mi Marca", "algorithm": "SHA1", "digits": "6", "period": "30"}
    assert "+" not in uri.query and "=" not in RFC_SECRET
