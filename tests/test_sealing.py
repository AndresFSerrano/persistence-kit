import pytest

from persistence_kit.security.sealing import SealedSecretError, SecretSealer

SECRET = "sealing-secret-with-at-least-32-characters"


def test_a_sealed_secret_opens_only_with_its_key_and_its_context():
    sealer = SecretSealer(SECRET)
    sealed = sealer.seal("JBSWY3DP", context="ana@example.org")

    assert "JBSWY3DP" not in sealed and sealed != sealer.seal("JBSWY3DP", context="ana@example.org")
    assert sealer.open(sealed, context="ana@example.org") == "JBSWY3DP"
    with pytest.raises(SealedSecretError):
        sealer.open(sealed, context="luis@example.org")
    with pytest.raises(SealedSecretError):
        SecretSealer(SECRET[::-1]).open(sealed, context="ana@example.org")


@pytest.mark.parametrize("broken", ["", "v1.", "v1.AAAA", "v2.AAAA", "v1.***", "no-version"])
def test_a_broken_sealed_secret_is_refused(broken):
    with pytest.raises(SealedSecretError):
        SecretSealer(SECRET).open(broken, context="ana@example.org")


def test_a_short_key_is_refused_and_digests_depend_on_every_part():
    with pytest.raises(ValueError):
        SecretSealer("short")
    sealer = SecretSealer(SECRET)

    assert sealer.digest("device", "ana", "x") == sealer.digest("device", "ana", "x")
    assert len({sealer.digest("device", "ana", "x"), sealer.digest("device", "anax"), sealer.digest("code", "ana", "x")}) == 3
    assert len(sealer.derive("enrollment", "ana", size=20)) == 20
