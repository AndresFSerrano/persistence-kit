import base64
import hashlib
import hmac
import os
from dataclasses import dataclass

SCRYPT_SCHEME = "scrypt"
SALT_BYTES = 16
KEY_BYTES = 32


@dataclass(frozen=True, slots=True)
class ScryptCost:
    log2_n: int = 15
    r: int = 8
    p: int = 1

    @property
    def n(self) -> int:
        return 1 << self.log2_n

    @property
    def max_memory(self) -> int:
        return 256 * self.n * self.r * self.p


DEFAULT_SCRYPT_COST = ScryptCost()


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def _unb64(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"), validate=True)


def _derive(password: str, salt: bytes, cost: ScryptCost) -> bytes:
    return hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=cost.n,
        r=cost.r,
        p=cost.p,
        maxmem=cost.max_memory,
        dklen=KEY_BYTES,
    )


def hash_password(password: str, cost: ScryptCost = DEFAULT_SCRYPT_COST) -> str:
    salt = os.urandom(SALT_BYTES)
    digest = _derive(password, salt, cost)
    return "$".join((SCRYPT_SCHEME, str(cost.log2_n), str(cost.r), str(cost.p), _b64(salt), _b64(digest)))


def _parse(encoded: str) -> tuple[ScryptCost, bytes, bytes] | None:
    parts = encoded.split("$")
    if len(parts) != 6 or parts[0] != SCRYPT_SCHEME:
        return None
    try:
        cost = ScryptCost(log2_n=int(parts[1]), r=int(parts[2]), p=int(parts[3]))
        return cost, _unb64(parts[4]), _unb64(parts[5])
    except ValueError:
        return None


def verify_password(password: str, encoded: str) -> bool:
    parsed = _parse(encoded)
    if parsed is None:
        return False
    cost, salt, expected = parsed
    return hmac.compare_digest(_derive(password, salt, cost), expected)


def needs_rehash(encoded: str, cost: ScryptCost = DEFAULT_SCRYPT_COST) -> bool:
    parsed = _parse(encoded)
    return parsed is None or parsed[0] != cost
