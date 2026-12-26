from os import urandom
from threading import Lock
from time import time_ns
from uuid import UUID

NANOSECONDS_PER_MILLISECOND = 1_000_000
COUNTER_LIMIT = 1 << 12
TIMESTAMP_SHIFT = 80
COUNTER_SHIFT = 64
VERSION_BITS = 7 << 76
VARIANT_BITS = 2 << 62
RANDOM_BYTES = 8
RANDOM_SPARE_BITS = 2

_lock = Lock()
_latest = [0, 0]


def _moment() -> tuple[int, int]:
    millisecond = time_ns() // NANOSECONDS_PER_MILLISECOND
    with _lock:
        if millisecond > _latest[0]:
            _latest[0], _latest[1] = millisecond, 0
        elif _latest[1] + 1 < COUNTER_LIMIT:
            _latest[1] += 1
        else:
            _latest[0], _latest[1] = _latest[0] + 1, 0
        return _latest[0], _latest[1]


def ordered_id() -> UUID:
    """A version 7 UUID: inside one process each one sorts after the previous one."""
    millisecond, counter = _moment()
    tail = int.from_bytes(urandom(RANDOM_BYTES), "big") >> RANDOM_SPARE_BITS
    return UUID(int=(millisecond << TIMESTAMP_SHIFT) | VERSION_BITS | (counter << COUNTER_SHIFT) | VARIANT_BITS | tail)
