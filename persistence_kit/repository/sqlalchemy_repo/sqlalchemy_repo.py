from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Awaitable, Callable, Optional, Sequence, TypeVar, Generic, Hashable, Mapping, Protocol
try:
    from typing import override
except ImportError:
    from typing_extensions import override

from sqlalchemy import Table, select, insert, update as sql_update, delete as sql_delete, Index, and_, or_, func, distinct, String, cast, literal_column, bindparam
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from persistence_kit.contracts.repository import Repository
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
    plan_grouped_sums,
)
from persistence_kit.repository.sqlalchemy_repo.schema_evolve import (
    _safe_identifier,
    ensure_missing_columns,
    ensure_foreign_keys,
)
from persistence_kit.repository.transaction import transaction
from persistence_kit.repository.transaction_context import current_transaction, require_transaction
from persistence_kit.repository_factory.registry.entity_registry import build_fk_map_from_registry

T = TypeVar("T")
TId = TypeVar("TId", bound=Hashable)
_ACCENTED_CHARS = "ÁÀÄÂÃáàäâãÉÈËÊéèëêÍÌÏÎíìïîÓÒÖÔÕóòöôõÚÙÜÛúùüûÑñÇç"
_PLAIN_CHARS = "AAAAAaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuNnCc"
_DELETE_BATCH = 1000
_ROW_ID = "batch_row_id"


class SqlAlchemyEntityMapper(Protocol[T, TId]):
    def table(self) -> Table: ...
    def id_of(self, entity: T) -> TId: ...
    def to_row(self, entity: T) -> Mapping[str, Any]: ...
    def from_row(self, row: Mapping[str, Any]) -> T: ...
    def id_column(self) -> str: ...
    def unique_columns(self) -> dict[str, str]: ...
    def entity_type(self) -> type[T]: ...
    def has_attr(self, name: str) -> bool: ...
    def attr_to_storage(self, name: str) -> str: ...


@asynccontextmanager
async def _connect(engine: AsyncEngine) -> AsyncIterator[AsyncConnection]:
    tx = current_transaction()
    if tx is None:
        async with engine.begin() as conn:
            yield conn
        return
    yield await tx.connection(engine)


async def _prepare(before_delete: Any) -> None:
    prepare = getattr(before_delete, "prepare", None)
    if prepare is not None:
        await prepare()


def _normalized_text_expr(col: Any) -> Any:
    text_col = cast(func.coalesce(col, ""), String)
    lowered = func.lower(func.translate(text_col, _ACCENTED_CHARS, _PLAIN_CHARS))
    return func.regexp_replace(lowered, r"[^a-z0-9]+", " ", "g")


def _build_where_clauses(
    table: Table,
    mapper: SqlAlchemyEntityMapper[T, TId],
    criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
) -> list[Any] | None:
    if not criteria:
        return []
    for v in criteria.values():
        if is_multi_value(v) and not v:
            return None
        if is_range_dict(v) and v.get("in") == []:
            return None

    clauses: list[Any] = []
    for field, value in criteria.items():
        if is_logical_key(field):
            groups: list[Any] = []
            for group in iter_criteria_groups(value):
                nested = _build_where_clauses(table, mapper, group)
                if nested is None:
                    if field == "and":
                        return None
                    continue
                if not nested:
                    continue
                groups.append(and_(*nested))
            if not groups:
                return None
            clauses.append(or_(*groups) if field == "or" else and_(*groups))
            continue
        if not mapper.has_attr(field):
            raise ValueError(
                f"Field '{field}' is not a valid attribute for {mapper.entity_type().__name__}"
            )
        col_name = mapper.attr_to_storage(field)
        try:
            col = table.c[col_name]
        except KeyError as e:
            raise ValueError(f"Column '{col_name}' does not exist on table '{table.name}'") from e
        if value is None:
            clauses.append(col.is_(None))
        elif is_multi_value(value):
            clauses.append(col.in_(list(value)))
        elif is_range_dict(value):
            ops = list(iter_range_ops(value))
            if not ops:
                return None
            for op, v in ops:
                if op == "between":
                    clauses.append(col.between(v[0], v[1]))
                elif op == "gte":
                    clauses.append(col >= v)
                elif op == "gt":
                    clauses.append(col > v)
                elif op == "lte":
                    clauses.append(col <= v)
                elif op == "lt":
                    clauses.append(col < v)
                elif op == "in":
                    clauses.append(col.in_(v))
                elif op == "eq":
                    clauses.append(col == v)
                elif op == "ne":
                    clauses.append(col != v)
                elif op == "contains":
                    clauses.append(col.contains(str(v)))
                elif op == "icontains":
                    normalized_terms = tokenize_search_text(v)
                    if not normalized_terms:
                        return None
                    normalized_col = _normalized_text_expr(col)
                    for term in normalized_terms:
                        clauses.append(normalized_col.like(f"%{term}%"))
                elif op == "startswith":
                    clauses.append(col.startswith(str(v)))
                elif op == "istartswith":
                    normalized_value = normalize_search_text(v)
                    if not normalized_value:
                        return None
                    clauses.append(_normalized_text_expr(col).like(f"{normalized_value}%"))
                elif op == "endswith":
                    clauses.append(col.endswith(str(v)))
                elif op == "iendswith":
                    normalized_value = normalize_search_text(v)
                    if not normalized_value:
                        return None
                    clauses.append(_normalized_text_expr(col).like(f"%{normalized_value}"))
        else:
            clauses.append(col == value)
    return clauses


def _order_by(
    table: Table,
    mapper: SqlAlchemyEntityMapper[T, TId],
    sort_by: str | None,
    sort_desc: bool,
) -> list[Any]:
    """Requested column first and primary key last, both in one direction, so tied rows keep one order."""
    columns = [mapper.id_column()]
    if sort_by is not None:
        if not mapper.has_attr(sort_by):
            raise ValueError(f"Invalid sort attribute: {sort_by}")
        sort_column = mapper.attr_to_storage(sort_by)
        if sort_column != columns[0]:
            columns.insert(0, sort_column)
    return [table.c[name].desc() if sort_desc else table.c[name].asc() for name in columns]


async def _select_by_fields(
    engine: AsyncEngine,
    mapper: SqlAlchemyEntityMapper[T, TId],
    criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
    *,
    offset: int = 0,
    limit: Optional[int] = 50,
    sort_by: str | None = None,
    sort_desc: bool = False,
) -> Sequence[T]:
    table = mapper.table()
    clauses = _build_where_clauses(table, mapper, criteria)
    if clauses is None:
        return []
    if not criteria:
        return []

    stmt = select(table).where(and_(*clauses))
    stmt = stmt.order_by(*_order_by(table, mapper, sort_by, sort_desc)).offset(offset)

    if limit is not None:
        stmt = stmt.limit(limit)

    async with _connect(engine) as conn:
        res = await conn.execute(stmt)
        rows = res.mappings().all()

    return [mapper.from_row(dict(r)) for r in rows]


async def _count_by_fields(
    engine: AsyncEngine,
    mapper: SqlAlchemyEntityMapper[T, TId],
    criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
) -> int:
    table = mapper.table()
    clauses = _build_where_clauses(table, mapper, criteria)
    if clauses is None:
        return 0
    stmt = select(func.count()).select_from(table)
    if clauses:
        stmt = stmt.where(and_(*clauses))
    async with _connect(engine) as conn:
        res = await conn.execute(stmt)
        value = res.scalar_one()
    return int(value)


def _nulls_smallest(column: Any, descending: bool) -> list[Any]:
    if descending:
        return [column.is_(None).asc(), column.desc()]
    return [column.is_(None).desc(), column.asc()]


def _group_order_by(plan: SumPlan, columns: Mapping[str, Any]) -> list[Any]:
    ordering: list[Any] = []
    for name in order_fields(plan):
        column = columns[name]
        if name in plan.group_by:
            ordering.extend(_nulls_smallest(column, plan.sort_desc))
        else:
            ordering.append(column.desc() if plan.sort_desc else column.asc())
    return ordering


async def _sum_by_fields(
    engine: AsyncEngine,
    mapper: SqlAlchemyEntityMapper[T, TId],
    criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
    plan: SumPlan,
) -> Sequence[dict[str, Any]]:
    table = mapper.table()
    clauses = _build_where_clauses(table, mapper, criteria or {})
    if clauses is None:
        return empty_result(plan)

    columns: dict[str, Any] = {name: table.c[mapper.attr_to_storage(name)] for name in plan.group_by}
    group_columns = list(columns.values())
    for name in plan.sums:
        columns[name] = func.coalesce(func.sum(table.c[mapper.attr_to_storage(name)]), literal_column("0"))
    columns[ROW_COUNT] = func.count()

    stmt = select(*columns.values()).select_from(table)
    if clauses:
        stmt = stmt.where(and_(*clauses))
    if group_columns:
        stmt = stmt.group_by(*group_columns).order_by(*_group_order_by(plan, columns))
    stmt = stmt.offset(plan.offset)
    if plan.limit is not None:
        stmt = stmt.limit(plan.limit)

    async with _connect(engine) as conn:
        res = await conn.execute(stmt)
        rows = res.all()

    grouped = len(group_columns)
    return [build_row(plan, row[:grouped], row[grouped:-1], row[-1]) for row in rows]


async def _count_groups(
    engine: AsyncEngine,
    mapper: SqlAlchemyEntityMapper[T, TId],
    criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
    group_by: Sequence[str],
) -> int:
    if not group_by:
        return 1
    table = mapper.table()
    clauses = _build_where_clauses(table, mapper, criteria or {})
    if clauses is None:
        return 0
    groups = select(*(table.c[mapper.attr_to_storage(name)] for name in group_by)).distinct()
    if clauses:
        groups = groups.where(and_(*clauses))
    stmt = select(func.count()).select_from(groups.subquery())
    async with _connect(engine) as conn:
        res = await conn.execute(stmt)
        value = res.scalar_one()
    return int(value)


class SqlAlchemyRepository(Repository[T, TId], Generic[T, TId]):
    def __init__(
        self,
        engine: AsyncEngine,
        mapper: SqlAlchemyEntityMapper[T, TId],
        entity_key: str,
        *,
        indexes: Mapping[str, Sequence[str]] | None = None,
        before_delete: Callable[[Sequence[TId]], Awaitable[None]] | None = None,
    ) -> None:
        self._engine = engine
        self._before_delete = before_delete
        self._mapper = mapper
        self._entity_key = entity_key
        self._indexes = {name: tuple(attrs) for name, attrs in (indexes or {}).items()}
        self._inited = False

    async def init_indexes(self) -> None:
        table = self._mapper.table()
        uniques = list(self._mapper.unique_columns().items())
        composites = [
            (name, [self._mapper.attr_to_storage(attr) for attr in attrs])
            for name, attrs in self._indexes.items()
        ]
        fk_map = build_fk_map_from_registry(self._entity_key)

        def _create_table_and_indexes(sync_conn):
            table.metadata.create_all(sync_conn, tables=[table], checkfirst=True)
            ensure_missing_columns(sync_conn, table, self._mapper.entity_type())
            for name, col in uniques:
                idx_name = f"uniq_{name}_{table.name}"
                idx = Index(idx_name, table.c[col], unique=True)
                idx.create(bind=sync_conn, checkfirst=True)
            for name, cols in composites:
                idx_name = _safe_identifier(f"ix_{name}_{table.name}")
                idx = Index(idx_name, *(table.c[col] for col in cols))
                idx.create(bind=sync_conn, checkfirst=True)
            ensure_foreign_keys(sync_conn, table, fk_map)

        async with self._engine.begin() as conn:
            await conn.run_sync(_create_table_and_indexes)
        self._inited = True

    async def _ensure_indexes(self) -> None:
        if not self._inited:
            await self.init_indexes()

    @override
    async def add(self, entity: T) -> None:
        await self._ensure_indexes()
        table = self._mapper.table()
        row = dict(self._mapper.to_row(entity))
        row[self._mapper.id_column()] = self._mapper.id_of(entity)
        async with _connect(self._engine) as conn:
            await conn.execute(insert(table).values(row))

    @override
    async def add_many(self, entities: Sequence[T]) -> None:
        if not entities:
            return
        await self._ensure_indexes()
        id_column = self._mapper.id_column()
        rows = [{**self._mapper.to_row(entity), id_column: self._mapper.id_of(entity)} for entity in entities]
        async with _connect(self._engine) as conn:
            await conn.execute(insert(self._mapper.table()), rows)

    @override
    async def get(self, entity_id: TId, *, for_update: bool = False) -> Optional[T]:
        if for_update:
            require_transaction()
        await self._ensure_indexes()
        table = self._mapper.table()
        id_col = table.c[self._mapper.id_column()]
        stmt = select(table).where(id_col == entity_id).limit(1)
        if for_update:
            stmt = stmt.with_for_update()
        async with _connect(self._engine) as conn:
            res = await conn.execute(stmt)
            row = res.mappings().first()
        return self._mapper.from_row(dict(row)) if row else None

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
        table = self._mapper.table()
        stmt = (
            select(table)
            .order_by(*_order_by(table, self._mapper, sort_by, sort_desc))
            .offset(offset)
            .limit(limit)
        )

        async with _connect(self._engine) as conn:
            res = await conn.execute(stmt)
            rows = res.mappings().all()

        return [self._mapper.from_row(dict(r)) for r in rows]

    @override
    async def update(self, entity: T) -> None:
        await self._ensure_indexes()
        table = self._mapper.table()
        eid = self._mapper.id_of(entity)
        row = dict(self._mapper.to_row(entity))
        row.pop(self._mapper.id_column(), None)
        if not row:
            return
        id_col = table.c[self._mapper.id_column()]
        stmt = sql_update(table).where(id_col == eid).values(**row)
        async with _connect(self._engine) as conn:
            await conn.execute(stmt)

    @override
    async def update_many(self, entities: Sequence[T]) -> None:
        if not entities:
            return
        await self._ensure_indexes()
        table = self._mapper.table()
        id_column = self._mapper.id_column()
        names = [name for name in self._mapper.to_row(entities[0]) if name != id_column]
        if not names:
            return
        stmt = (
            sql_update(table)
            .where(table.c[id_column] == bindparam(_ROW_ID))
            .values({name: bindparam(f"batch_{name}") for name in names})
        )
        rows = []
        for entity in entities:
            row = self._mapper.to_row(entity)
            rows.append({_ROW_ID: self._mapper.id_of(entity), **{f"batch_{name}": row[name] for name in names}})
        async with _connect(self._engine) as conn:
            await conn.execute(stmt, rows)

    @override
    async def delete(self, entity_id: TId) -> None:
        await self._ensure_indexes()
        before_delete = getattr(self, "_before_delete", None)
        if before_delete is None:
            await self._delete_one(entity_id)
            return
        await _prepare(before_delete)
        async with transaction():
            await before_delete([entity_id])
            await self._delete_one(entity_id)

    async def _delete_one(self, entity_id: TId) -> None:
        table = self._mapper.table()
        id_col = table.c[self._mapper.id_column()]
        stmt = sql_delete(table).where(id_col == entity_id)
        async with _connect(self._engine) as conn:
            await conn.execute(stmt)

    @override
    async def delete_many(self, entity_ids: Sequence[TId]) -> None:
        if not entity_ids:
            return
        await self._ensure_indexes()
        before_delete = getattr(self, "_before_delete", None)
        if before_delete is None:
            await self._delete_batches(entity_ids)
            return
        await _prepare(before_delete)
        async with transaction():
            await before_delete(entity_ids)
            await self._delete_batches(entity_ids)

    async def _delete_batches(self, entity_ids: Sequence[TId]) -> None:
        table = self._mapper.table()
        id_col = table.c[self._mapper.id_column()]
        async with _connect(self._engine) as conn:
            for start in range(0, len(entity_ids), _DELETE_BATCH):
                batch = list(entity_ids[start : start + _DELETE_BATCH])
                await conn.execute(sql_delete(table).where(id_col.in_(batch)))

    @override
    async def get_by_index(self, index: str, value: Hashable) -> Optional[T]:
        await self._ensure_indexes()
        col_name = self._mapper.unique_columns().get(index)
        if not col_name:
            return None
        table = self._mapper.table()
        col = table.c[col_name]
        stmt = select(table).where(col == value).limit(1)
        async with _connect(self._engine) as conn:
            res = await conn.execute(stmt)
            row = res.mappings().first()
        return self._mapper.from_row(dict(row)) if row else None

    @override
    async def count(self) -> int:
        await self._ensure_indexes()
        table = self._mapper.table()
        stmt = select(func.count()).select_from(table)
        async with _connect(self._engine) as conn:
            res = await conn.execute(stmt)
            value = res.scalar_one()
        return int(value)

    @override
    async def count_by_fields(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
    ) -> int:
        await self._ensure_indexes()
        if not criteria:
            return await self.count()
        return await _count_by_fields(self._engine, self._mapper, criteria)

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
        return await _select_by_fields(
            self._engine,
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
        table = self._mapper.table()
        col_name = self._mapper.attr_to_storage(field)
        col = table.c[col_name]
        stmt = select(distinct(col))
        if criteria:
            clauses = _build_where_clauses(table, self._mapper, criteria)
            if clauses is None:
                return []
            if clauses:
                stmt = stmt.where(and_(*clauses))
        async with _connect(self._engine) as conn:
            res = await conn.execute(stmt)
            values = res.scalars().all()
        return [value for value in values if value is not None]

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
        return await _sum_by_fields(self._engine, self._mapper, criteria, plan)

    @override
    async def count_groups(
        self,
        criteria: Mapping[str, Hashable | list[Hashable] | Mapping[str, Any]],
        *,
        group_by: Sequence[str],
    ) -> int:
        grouped = group_fields(self._mapper.entity_type(), group_by)
        await self._ensure_indexes()
        return await _count_groups(self._engine, self._mapper, criteria, grouped)
