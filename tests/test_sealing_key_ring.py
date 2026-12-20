import json

import pytest

from persistence_kit.security import SealedKeyVault
from persistence_kit.security.encrypted import encrypt
from persistence_kit.security.sealing import SealedSecretError, SecretSealer, parse_key_ring

LEGACY = "legacy-sealing-secret-with-32-characters-or-more"
FIRST = "first-ring-secret-with-at-least-32-characters"
SECOND = "second-ring-secret-with-at-least-32-characters"
CONTEXT = "clients:notes:business-7"


def test_a_sealer_without_ring_keeps_the_v1_format_and_needs_no_reseal():
    sealer = SecretSealer(LEGACY)
    sealed = sealer.seal("nota", context=CONTEXT)

    assert sealed.startswith("v1.") and sealer.current_key_id is None
    assert not sealer.needs_reseal(sealed)
    assert sealer.reseal(sealed, context=CONTEXT) == sealed


def test_a_ring_seals_with_its_first_key_and_opens_v1_with_the_legacy_secret():
    old = SecretSealer(LEGACY).seal("3001234567", context=CONTEXT)
    sealer = SecretSealer(LEGACY, keys=f"k1:{FIRST}")
    sealed = sealer.seal("3001234567", context=CONTEXT)

    assert sealed.startswith("v2.k1.")
    assert sealer.open(sealed, context=CONTEXT) == "3001234567"
    assert sealer.open(old, context=CONTEXT) == "3001234567"
    assert sealer.needs_reseal(old) and not sealer.needs_reseal(sealed)


def test_rotation_keeps_old_values_open_and_reseals_them_with_the_new_key():
    before = SecretSealer(LEGACY, keys=f"k1:{FIRST}")
    sealed = before.seal("clave del canal", context=CONTEXT)
    after = SecretSealer(LEGACY, keys=f"k2:{SECOND},k1:{FIRST}")

    assert after.open(sealed, context=CONTEXT) == "clave del canal"
    assert after.needs_reseal(sealed)
    moved = after.reseal(sealed, context=CONTEXT)
    assert moved.startswith("v2.k2.") and after.open(moved, context=CONTEXT) == "clave del canal"
    assert after.reseal(moved, context=CONTEXT) == moved
    with pytest.raises(SealedSecretError):
        SecretSealer(LEGACY, keys=f"k2:{SECOND}").open(sealed, context=CONTEXT)


def test_a_value_sealed_with_one_context_does_not_open_with_another_after_rotation():
    sealer = SecretSealer(LEGACY, keys=f"k2:{SECOND},k1:{FIRST}")
    sealed = sealer.seal("x", context=CONTEXT)

    with pytest.raises(SealedSecretError):
        sealer.open(sealed, context="clients:notes:business-8")
    with pytest.raises(SealedSecretError):
        sealer.reseal(sealed.replace("v2.k2.", "v2.k1."), context=CONTEXT)


def test_digests_and_derived_keys_do_not_change_when_the_ring_rotates():
    plain = SecretSealer(LEGACY)
    first = SecretSealer(LEGACY, keys=f"k1:{FIRST}")
    second = SecretSealer(LEGACY, keys=f"k2:{SECOND},k1:{FIRST}")

    assert plain.digest("phone", "3001234567") == first.digest("phone", "3001234567") == second.digest("phone", "3001234567")
    assert plain.derive("enrollment", "ana", size=20) == second.derive("enrollment", "ana", size=20)


@pytest.mark.parametrize(
    "keys",
    [
        "k1",
        f"k.1:{FIRST}",
        f":{FIRST}",
        "k1:short",
        f"k1:{FIRST},k1:{SECOND}",
        f"{'k' * 33}:{FIRST}",
    ],
)
def test_a_malformed_ring_is_refused(keys):
    with pytest.raises(ValueError):
        SecretSealer(LEGACY, keys=keys)


def test_a_ring_ignores_blank_entries_and_keeps_its_order():
    ring = parse_key_ring(f" k2:{SECOND} ,, k1:{FIRST},")

    assert list(ring) == ["k2", "k1"]


@pytest.mark.parametrize("broken", ["v2.k1.", "v2.k1.AAAA", "v2.unknown.AAAA", "v2.k1.***", "v3.k1.AAAA"])
def test_a_broken_ring_value_is_refused(broken):
    with pytest.raises(SealedSecretError):
        SecretSealer(LEGACY, keys=f"k1:{FIRST}").open(broken, context=CONTEXT)


LEGACY_AES_KEY = bytes(range(32))


def legacy_envelope(plaintext: str) -> str:
    return json.dumps(encrypt(plaintext.encode(), LEGACY_AES_KEY), separators=(",", ":"))


def test_the_vault_opens_old_json_envelopes_and_seals_new_values_in_the_ring():
    vault = SealedKeyVault(SecretSealer(LEGACY, keys=f"k1:{FIRST}"), legacy_key=LEGACY_AES_KEY, context="channels")
    old = legacy_envelope("whatsapp-token-de-prueba")
    new = vault.seal("whatsapp-token-de-prueba")

    assert vault.open(old) == "whatsapp-token-de-prueba"
    assert new.startswith("v2.k1.") and vault.open(new) == "whatsapp-token-de-prueba"
    assert vault.needs_reseal(old) and not vault.needs_reseal(new)
    moved = vault.reseal(old)
    assert moved.startswith("v2.k1.") and vault.open(moved) == "whatsapp-token-de-prueba"
    assert vault.reseal(moved) == moved


def test_the_vault_opens_envelopes_of_any_age(monkeypatch):
    old = legacy_envelope("token")
    monkeypatch.setattr("time.time", far_future)
    vault = SealedKeyVault(SecretSealer(LEGACY), legacy_key=LEGACY_AES_KEY)

    assert vault.open(old) == "token"


def far_future() -> float:
    return 4_000_000_000.0


def test_the_vault_rotates_between_ring_keys():
    before = SealedKeyVault(SecretSealer(LEGACY, keys=f"k1:{FIRST}"))
    sealed = before.seal("api-key")
    after = SealedKeyVault(SecretSealer(LEGACY, keys=f"k2:{SECOND},k1:{FIRST}"))

    assert after.needs_reseal(sealed)
    assert after.reseal(sealed).startswith("v2.k2.")


@pytest.mark.parametrize(
    "broken",
    [
        "{not json",
        '{"v":2,"nonce":"AAAAAAAAAAAAAAAA","ciphertext":"AAAA","ts":1}',
        '{"v":1,"nonce":"AAAA","ciphertext":"AAAA","ts":1}',
        '{"v":1,"nonce":"***","ciphertext":"AAAA","ts":1}',
        '{"v":1,"ciphertext":"AAAA","ts":1}',
        '{"v":1,"nonce":"AAAAAAAAAAAAAAAA","ciphertext":"AAAAAAAAAAAAAAAAAAAAAAAA","ts":"x"}',
        '{"v":1,"nonce":"AAAAAAAAAAAAAAAA","ciphertext":"AAAAAAAAAAAAAAAAAAAAAAAA","ts":1}',
    ],
)
def test_the_vault_refuses_broken_envelopes(broken):
    vault = SealedKeyVault(SecretSealer(LEGACY), legacy_key=LEGACY_AES_KEY)

    with pytest.raises(SealedSecretError):
        vault.open(broken)


def test_the_vault_without_legacy_key_refuses_json_envelopes_and_contexts_separate_vaults():
    sealer = SecretSealer(LEGACY, keys=f"k1:{FIRST}")
    with pytest.raises(SealedSecretError):
        SealedKeyVault(sealer).open(legacy_envelope("x"))
    sealed = SealedKeyVault(sealer, context="channels").seal("x")
    with pytest.raises(SealedSecretError):
        SealedKeyVault(sealer, context="payments").open(sealed)
