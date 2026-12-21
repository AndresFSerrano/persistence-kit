from __future__ import annotations

from typing import Optional, Sequence, TypeVar, Generic, Hashable, Mapping, Protocol, Any, Awaitable, Callable
try:
    from typing import override
except ImportError:
    from typing_extensions import override

import asyncio
import re
from motor.motor_asyncio import AsyncIOMotorDatabase, AsyncIOMotorCollection
from persistence_kit.contracts.repository import Repository
from persistence_kit.repository.errors import TransactionNotSupportedError
from persistence_kit.repository.transaction_context import reject_transaction
from persistence_kit.repository.filter_ops import (
    is_logical_key,
    iter_criteria_groups,
    is_multi_value,
    is_range_dict,
    iter_range_ops,
    normalize_search_text,
    tokenize_search_text,
)
from persistence_kit.repository.grouped_sums import (
    ROW_COUNT,
    SumPlan,
    build_row,
    empty_result,
    group_fields,
    order_fields,
    page_rows,
    plan_grouped_sums,
)

T = TypeVar("T")
TId = TypeVar("TId", bound=Hashable)
_ACCENT_CLASSES = {
    "a": "[aáàäâã]",
    "e": "[eéèëê]",
    "i": "[iíìïî]",
    "o": "[oóòöôõ]",
    "u": "[uúùüû]",
    "n": "[nñ]",
    "c": "[cç]",
}

class EntityMapper(Protocol[T, TId]):
    def collection(self) -> str: ...
    def id_of(self, entity: T) -> TId: ...
    def to_document(self, entity: T) -> dict: ...
    def from_document(self, doc: Mapping) -> T: ...
    def id_field(self) -> str: ...
    def unique_fields(self) -> dict[str, str]: ...
    def entity_type(self) -> type[T]: ...
    def has_attr(self, name: str) -> bool: ...
    def attr_to_storage(self, name: str) -> str: ...

def _normalize_field(mapper: EntityMapper[T, TId], field: str) -> str:
    return mapper.attr_to_storage(field)


def _token_to_regex(token: str) -> str:
    parts: list[str] = []
    for ch in token:
        parts.append(_ACCENT_CLASSES.get(ch, re.escape(ch)))
    return "".join(parts)


def _build_icontains_pattern(value: Any) -> str | None:
    terms = tokenize_search_text(value)
    if not terms:
        return None
    return "".join(f"(?=.*{_token_to_regex(term)})" for term in terms)


def _build_ordered_pattern(value: Any, *, anchor_start: bool = False, anchor_end: bool = False) -> str | None:
    normalized = normalize_search_text(value)
    if not normalized:
        return None
    terms = tokenize_search_text(normalized)
    if not terms:
        return None
    core = ".*".join(_token_to_regex(term) for term in terms)
    if anchor_start:
        core = f"^{core}"
    if anchor_end:
        core = f"{core}$"
    return core


def _range_to_mongo(value: Mapping[str, Any]) -> Mapping[str, Any]:
    query: dict[str, Any] = {}
    for op, v in iter_range_ops(value):
        if op == "between":
            query["$gte"] = v[0]
            query["$lte"] = v[1]
        elif op == "gte":
            query["$gte"] = v
        elif op == "gt":
            query["$gt"] = v
        elif op == "lte":
            query["$lte"] = v
        elif op == "lt":
            query["$lt"] = v
        elif op == "in":
            query["$in"] = v
        elif op == "eq":
            query["$eq"] = v
        elif op == "ne":
            query["$ne"] = v
        elif op == "contains":
            query["$regex"] = re.escape(str(v))
        elif op == "icontains":
            pattern = _build_icontains_pattern(v)
            if pattern is None:
                continue
            query["$regex"] = pattern
            query["$options"] = "i"
        elif op == "startswith":
            query["$regex"] = f"^{re.escape(str(v))}"
        elif op == "istartswith":
            pattern = _build_ordered_pattern(v, anchor_start=True)
            if pattern is None:
                continue
            query["$regex"] = pattern
            query["$options"] = "i"
        elif op == "endswith":
            query["$regex"] = f"{re.escape(str(v))}$"
        elif op == "iendswith":
            pattern = _build_ordered_pattern(v, anchor_end=True)
            if pattern is None:
                continue
            query["$regex"] = pattern
            query["$options"] = "i"
    return query


def _build_query(
    mapper: EntityMapper[T, TId],
    criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
) -> dict[str, Any] | None:
    if not criteria:
        return {}
    for v in criteria.values():
        if is_multi_value(v) and not v:
            return None
        if is_range_dict(v) and v.get("in") == []:
            return None

    query: dict[str, Any] = {}
    for k, v in criteria.items():
        if is_logical_key(k):
            rendered_groups: list[dict[str, Any]] = []
            for group in iter_criteria_groups(v):
                rendered = _build_query(mapper, group)
                if rendered is None:
                    if k == "and":
                        return None
                    continue
                rendered_groups.append(rendered)
            if not rendered_groups:
                return None
            query[f"${k}"] = rendered_groups
            continue
        f = _normalize_field(mapper, k)
        if v is None:
            query[f] = {"$eq": None}
        elif is_multi_value(v):
            query[f] = {"$in": list(v)}
        elif is_range_dict(v):
            mongo_range = _range_to_mongo(v)
            if not mongo_range:
                return None
            query[f] = mongo_range
        else:
            query[f] = v
    return query


def _sort_spec(
    mapper: EntityMapper[T, TId],
    sort_by: str | None,
    sort_desc: bool,
    *,
    paged: bool = True,
) -> list[tuple[str, int]]:
    """Requested field first and `_id` last, both in one direction; `_id` alone for an unsorted page."""
    direction = -1 if sort_desc else 1
    id_field = mapper.id_field()
    if sort_by is None:
        return [(id_field, direction)] if paged else []
    if not mapper.has_attr(sort_by):
        raise ValueError(f"Invalid sort attribute: {sort_by}")
    field = _normalize_field(mapper, sort_by)
    if field == id_field:
        return [(field, direction)]
    return [(field, direction), (id_field, direction)]


async def _find_by_fields(
    col: AsyncIOMotorCollection,
    mapper: EntityMapper[T, TId],
    criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
    *,
    offset: int = 0,
    limit: Optional[int] = 50,
    sort_by: str | None = None,
    sort_desc: bool = False,
) -> Sequence[T]:
    if not criteria:
        return []
    query = _build_query(mapper, criteria)
    if query is None:
        return []

    sort_spec = _sort_spec(mapper, sort_by, sort_desc, paged=bool(offset) or limit is not None)
    cursor = col.find(query)
    if sort_spec:
        cursor = cursor.sort(sort_spec)

    if offset:
        cursor = cursor.skip(offset)
    if limit is not None:
        cursor = cursor.limit(limit)

    docs = await cursor.to_list(length=0 if limit is None else limit)
    return [mapper.from_document(d) for d in docs]


def _group_id(mapper: EntityMapper[T, TId], group_by: Sequence[str]) -> dict[str, Any] | None:
    if not group_by:
        return None
    return {
        f"group_{position}": {"$ifNull": [f"${_normalize_field(mapper, name)}", None]}
        for position, name in enumerate(group_by)
    }


def _sum_pipeline(
    mapper: EntityMapper[T, TId],
    query: Mapping[str, Any],
    plan: SumPlan,
) -> list[dict[str, Any]]:
    keys = {name: f"_id.group_{position}" for position, name in enumerate(plan.group_by)}
    group: dict[str, Any] = {"_id": _group_id(mapper, plan.group_by)}
    for position, name in enumerate(plan.sums):
        keys[name] = f"sum_{position}"
        group[keys[name]] = {"$sum": f"${_normalize_field(mapper, name)}"}
    keys[ROW_COUNT] = ROW_COUNT
    group[ROW_COUNT] = {"$sum": 1}

    pipeline: list[dict[str, Any]] = [{"$match": query}] if query else []
    pipeline.append({"$group": group})
    if not plan.group_by:
        return pipeline
    direction = -1 if plan.sort_desc else 1
    pipeline.append({"$sort": {keys[name]: direction for name in order_fields(plan)}})
    if plan.offset:
        pipeline.append({"$skip": plan.offset})
    if plan.limit is not None:
        pipeline.append({"$limit": plan.limit})
    return pipeline


def _sum_row(plan: SumPlan, doc: Mapping[str, Any]) -> dict[str, Any]:
    group = doc.get("_id") or {}
    return build_row(
        plan,
        [group.get(f"group_{position}") for position in range(len(plan.group_by))],
        [doc.get(f"sum_{position}") for position in range(len(plan.sums))],
        doc.get(ROW_COUNT),
    )


class MongoRepository(Repository[T, TId], Generic[T, TId]):
    def __init__(
        self,
        db: AsyncIOMotorDatabase,
        mapper: EntityMapper[T, TId],
        *,
        indexes: Mapping[str, Sequence[str]] | None = None,
        before_delete: Callable[[Sequence[TId]], Awaitable[None]] | None = None,
    ) -> None:
        self._db = db
        self._before_delete = before_delete
        self._mapper = mapper
        self._col: AsyncIOMotorCollection = db[mapper.collection()]
        self._indexes = {name: tuple(attrs) for name, attrs in (indexes or {}).items()}
        self._inited = False
        self._init_lock = asyncio.Lock()

    async def init_indexes(self) -> None:
        for name, field in self._mapper.unique_fields().items():
            await self._col.create_index([(field, 1)], name=f"uniq_{name}", unique=True)
        for name, attrs in self._indexes.items():
            keys = [(self._mapper.attr_to_storage(attr), 1) for attr in attrs]
            await self._col.create_index(keys, name=f"ix_{name}", unique=False)

    async def _ensure_indexes(self) -> None:
        if self._inited:
            return
        async with self._init_lock:
            if not self._inited:
                await self.init_indexes()
                self._inited = True

    @override
    async def add(self, entity: T) -> None:
        reject_transaction("MongoDB")
        await self._ensure_indexes()
        eid = self._mapper.id_of(entity)
        doc = self._mapper.to_document(entity)
        doc[self._mapper.id_field()] = eid
        await self._col.insert_one(doc)

    @override
    async def get(self, entity_id: TId, *, for_update: bool = False) -> Optional[T]:
        if for_update:
            raise TransactionNotSupportedError("MongoDB repositories cannot lock a row: for_update=True needs Postgres or memory.")
        await self._ensure_indexes()
        doc = await self._col.find_one({self._mapper.id_field(): entity_id})
        return self._mapper.from_document(doc) if doc else None

    @override
    async def list(
        self,
        *,
        offset: int = 0,
        limit: int = 50,
        sort_by: str | None = None,
        sort_desc: bool = False,
    ) -> Sequence[T]:
        await self._ensure_indexes()

        sort_spec = _sort_spec(self._mapper, sort_by, sort_desc)
        cursor = self._col.find({}).sort(sort_spec).skip(offset).limit(limit)
        docs = await cursor.to_list(length=limit)
        return [self._mapper.from_document(d) for d in docs]

    @override
    async def update(self, entity: T) -> None:
        reject_transaction("MongoDB")
        await self._ensure_indexes()
        eid = self._mapper.id_of(entity)
        doc = self._mapper.to_document(entity)
        doc[self._mapper.id_field()] = eid
        await self._col.replace_one({self._mapper.id_field(): eid}, doc, upsert=False)

    @override
    async def delete(self, entity_id: TId) -> None:
        reject_transaction("MongoDB")
        before_delete = getattr(self, "_before_delete", None)
        if before_delete is not None:
            await before_delete([entity_id])
        await self._ensure_indexes()
        await self._col.delete_one({self._mapper.id_field(): entity_id})

    @override
    async def get_by_index(self, index: str, value: Hashable) -> Optional[T]:
        await self._ensure_indexes()
        field = self._mapper.unique_fields().get(index)
        if not field:
            return None
        doc = await self._col.find_one({field: value})
        return self._mapper.from_document(doc) if doc else None

    @override
    async def count(self) -> int:
        await self._ensure_indexes()
        return int(await self._col.count_documents({}))

    @override
    async def count_by_fields(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
    ) -> int:
        await self._ensure_indexes()
        if not criteria:
            return await self.count()
        query = _build_query(self._mapper, criteria)
        if query is None:
            return 0
        return int(await self._col.count_documents(query))

    @override
    async def list_by_fields(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
        *,
        offset: int = 0,
        limit: Optional[int] = 50,
        sort_by: str | None = None,
        sort_desc: bool = False,
    ) -> Sequence[T]:
        await self._ensure_indexes()
        return await _find_by_fields(
            self._col,
            self._mapper,
            criteria,
            offset=offset,
            limit=limit,
            sort_by=sort_by,
            sort_desc=sort_desc,
        )

    @override
    async def distinct_values(
        self,
        field: str,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]] | None = None,
    ) -> Sequence[Any]:
        await self._ensure_indexes()
        if not self._mapper.has_attr(field):
            raise ValueError(f"Invalid distinct attribute: {field}")
        normalized_field = _normalize_field(self._mapper, field)
        query = _build_query(self._mapper, criteria or {})
        if query is None:
            return []
        return await self._col.distinct(normalized_field, query)

    @override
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
    ) -> Sequence[dict[str, Any]]:
        plan = plan_grouped_sums(
            self._mapper.entity_type(),
            sums=sums,
            group_by=group_by,
            offset=offset,
            limit=limit,
            sort_by=sort_by,
            sort_desc=sort_desc,
        )
        await self._ensure_indexes()
        query = _build_query(self._mapper, criteria or {})
        if query is None or plan.limit == 0:
            return empty_result(plan)
        docs = await self._col.aggregate(_sum_pipeline(self._mapper, query, plan)).to_list(length=None)
        rows = [_sum_row(plan, doc) for doc in docs]
        if plan.group_by:
            return rows
        return page_rows(rows, plan) if rows else empty_result(plan)

    @override
    async def count_groups(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
        *,
        group_by: Sequence[str],
    ) -> int:
        grouped = group_fields(self._mapper.entity_type(), group_by)
        await self._ensure_indexes()
        if not grouped:
            return 1
        query = _build_query(self._mapper, criteria or {})
        if query is None:
            return 0
        pipeline: list[dict[str, Any]] = [{"$match": query}] if query else []
        pipeline.append({"$group": {"_id": _group_id(self._mapper, grouped)}})
        pipeline.append({"$count": ROW_COUNT})
        docs = await self._col.aggregate(pipeline).to_list(length=None)
        return int(docs[0][ROW_COUNT]) if docs else 0
