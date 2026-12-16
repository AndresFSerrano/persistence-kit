from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Generic, Hashable, Mapping, Optional, Sequence, TypeVar

T = TypeVar("T")
TId = TypeVar("TId", bound=Hashable)


class Repository(ABC, Generic[T, TId]):
    """Storage-agnostic repository of one entity.

    A sorted listing orders by `sort_by` and then by the primary key, both in the `sort_desc`
    direction, so rows that tie on `sort_by` keep one order across pages.

    `sum_by_fields` adds up `sums` over the rows that match `criteria`, one dict per combination
    of the `group_by` values: those values, each sum and `row_count`, the number of rows. Empty
    criteria take every row and a null adds zero. Without `group_by` it returns one total row,
    also when nothing matches. Groups are ordered by `sort_by` (a grouped field, a summed field
    or `row_count`) and then by the `group_by` fields, all in the `sort_desc` direction and
    with nulls as the smallest value. `count_groups` is the number of groups before paging.

    `add_many`, `update_many` and `delete_many` write a batch. The relational repositories send
    each batch as a whole; the others write one row at a time.
    """

    @abstractmethod
    async def add(self, entity: T) -> None: ...

    @abstractmethod
    async def get(self, entity_id: TId, *, for_update: bool = False) -> Optional[T]: ...

    @abstractmethod
    async def list(
        self,
        *,
        offset: int = 0,
        limit: int = 50,
        sort_by: str | None = None,
        sort_desc: bool = False,
    ) -> Sequence[T]: ...

    @abstractmethod
    async def update(self, entity: T) -> None: ...

    @abstractmethod
    async def delete(self, entity_id: TId) -> None: ...

    async def add_many(self, entities: Sequence[T]) -> None:
        for entity in entities:
            await self.add(entity)

    async def update_many(self, entities: Sequence[T]) -> None:
        for entity in entities:
            await self.update(entity)

    async def delete_many(self, entity_ids: Sequence[TId]) -> None:
        for entity_id in entity_ids:
            await self.delete(entity_id)

    @abstractmethod
    async def get_by_index(self, index: str, value: Hashable) -> Optional[T]: ...

    @abstractmethod
    async def count(self) -> int: ...

    @abstractmethod
    async def count_by_fields(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
    ) -> int: ...

    @abstractmethod
    async def list_by_fields(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
        *,
        offset: int = 0,
        limit: Optional[int] = 50,
        sort_by: str | None = None,
        sort_desc: bool = False,
    ) -> Sequence[T]: ...

    @abstractmethod
    async def distinct_values(
        self,
        field: str,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]] | None = None,
    ) -> Sequence[Any]: ...

    @abstractmethod
    async def sum_by_fields(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
        *,
        sums: Sequence[str],
        group_by: Sequence[str] = (),
        offset: int = 0,
        limit: Optional[int] = 50,
        sort_by: str | None = None,
        sort_desc: bool = False,
    ) -> Sequence[dict[str, Any]]: ...

    @abstractmethod
    async def count_groups(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
        *,
        group_by: Sequence[str],
    ) -> int: ...
