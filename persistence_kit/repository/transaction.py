from collections.abc import AsyncIterator, Awaitable, Callable, Hashable
from contextlib import asynccontextmanager

from persistence_kit.repository.idempotency import claim_key
from persistence_kit.repository.transaction_context import (
    Transaction,
    bound,
    current_transaction,
    defer_until_commit,
)


@asynccontextmanager
async def transaction(*, idempotency_key: str | None = None) -> AsyncIterator[None]:
    outer = current_transaction()
    if outer is not None:
        if idempotency_key is not None:
            await claim_key(outer, idempotency_key)
        yield
        return
    tx = Transaction()
    try:
        with bound(tx):
            if idempotency_key is not None:
                await claim_key(tx, idempotency_key)
            yield
        await tx.commit()
    except BaseException:
        await tx.rollback()
        raise
    finally:
        await tx.close()
    await tx.run_after_commit()


async def after_commit(name: Hashable, action: Callable[[], Awaitable[None]]) -> None:
    """Runs an action once the open transaction commits, never if it fails, or at once when none is open.

    Inside one transaction the last action of each ``name`` replaces the previous one. What an action raises after
    the commit is logged, not raised: the writes are already saved.
    """
    if not defer_until_commit(name, action):
        await action()
