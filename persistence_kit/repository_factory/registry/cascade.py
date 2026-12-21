from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable, Hashable, Sequence

from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG, Relation

CASCADE = "cascade"
RESTRICT = "restrict"
ON_DELETE_RULES = (CASCADE, RESTRICT)
_PAGE = 500

RepoResolver = Callable[[str], Any]

_deleting: ContextVar[frozenset[tuple[str, Hashable]]] = ContextVar("deleting", default=frozenset())


@dataclass(frozen=True, slots=True)
class CascadeChild:
    entity_key: str
    local_field: str
    parent_field: str


def on_delete_of(relation: Relation) -> str:
    return relation.get("on_delete") or RESTRICT


def check_on_delete(owner_key: str, name: str, relation: Relation) -> None:
    rule = on_delete_of(relation)
    if rule not in ON_DELETE_RULES:
        raise ValueError(
            f"Relation '{name}' of '{owner_key}' has on_delete '{rule}'; use "
            f"'{CASCADE}' or '{RESTRICT}'."
        )
    if rule != CASCADE:
        return
    if relation.get("through") or relation.get("target_field") or not relation.get("local_field"):
        raise ValueError(
            f"Relation '{name}' of '{owner_key}' cannot cascade: only a relation that keeps "
            "the parent in its own local_field can."
        )
    if relation.get("many"):
        raise ValueError(
            f"Relation '{name}' of '{owner_key}' cannot cascade: it holds many parents."
        )


def cascade_children_of(entity_key: str) -> list[CascadeChild]:
    children: list[CascadeChild] = []
    for owner_key, config in ENTITY_CONFIG.items():
        for name, relation in (config.get("relations") or {}).items():
            check_on_delete(owner_key, name, relation)
            if on_delete_of(relation) != CASCADE or relation.get("target") != entity_key:
                continue
            children.append(
                CascadeChild(
                    entity_key=owner_key,
                    local_field=relation["local_field"],
                    parent_field=relation.get("by", "id"),
                )
            )
    return children


@dataclass(frozen=True, slots=True)
class CascadeHook:
    entity_key: str
    children: tuple[CascadeChild, ...]
    resolve_repo: RepoResolver

    async def __call__(self, entity_ids: Sequence[Hashable]) -> None:
        await _delete_children(self.entity_key, self.children, entity_ids, self.resolve_repo)

    async def prepare(self) -> None:
        await _prepare_children(self.entity_key, self.resolve_repo, set())


def cascade_hook(entity_key: str, resolve_repo: RepoResolver) -> CascadeHook | None:
    children = cascade_children_of(entity_key)
    if not children:
        return None
    return CascadeHook(entity_key, tuple(children), resolve_repo)


async def _prepare_children(entity_key: str, resolve_repo: RepoResolver, seen: set[str]) -> None:
    for child in cascade_children_of(entity_key):
        if child.entity_key in seen:
            continue
        seen.add(child.entity_key)
        ensure = getattr(resolve_repo(child.entity_key), "_ensure_indexes", None)
        if ensure is not None:
            await ensure()
        await _prepare_children(child.entity_key, resolve_repo, seen)


async def _delete_children(
    entity_key: str,
    children: Sequence[CascadeChild],
    entity_ids: Sequence[Hashable],
    resolve_repo: RepoResolver,
) -> None:
    deleting = _deleting.get()
    fresh = [entity_id for entity_id in dict.fromkeys(entity_ids) if (entity_key, entity_id) not in deleting]
    if not fresh:
        return

    token = _deleting.set(deleting | {(entity_key, entity_id) for entity_id in fresh})
    try:
        parents: list[Any] | None = None
        for child in children:
            if child.parent_field == "id":
                values = list(fresh)
            else:
                if parents is None:
                    parents = await _parents_of(entity_key, fresh, resolve_repo)
                values = _values_of(parents, child.parent_field)
            if values:
                await _delete_rows_pointing_to(child, values, resolve_repo)
    finally:
        _deleting.reset(token)


async def _parents_of(
    entity_key: str, entity_ids: Sequence[Hashable], resolve_repo: RepoResolver
) -> list[Any]:
    repo = resolve_repo(entity_key)
    found = [await repo.get(entity_id) for entity_id in entity_ids]
    return [parent for parent in found if parent is not None]


def _values_of(parents: Sequence[Any], field: str) -> list[Hashable]:
    values = [getattr(parent, field, None) for parent in parents]
    return list(dict.fromkeys(value for value in values if value is not None))


async def _delete_rows_pointing_to(
    child: CascadeChild, values: Sequence[Hashable], resolve_repo: RepoResolver
) -> None:
    repo = resolve_repo(child.entity_key)
    deleting = _deleting.get()
    ids: list[Hashable] = []
    for start in range(0, len(values), _PAGE):
        ids.extend(await _ids_pointing_to(repo, child, values[start : start + _PAGE]))
    pending = [row_id for row_id in ids if (child.entity_key, row_id) not in deleting]
    if pending:
        await repo.delete_many(pending)


async def _ids_pointing_to(repo: Any, child: CascadeChild, values: Sequence[Hashable]) -> list[Hashable]:
    ids: list[Hashable] = []
    while True:
        rows = await repo.list_by_fields(
            {child.local_field: list(values)}, offset=len(ids), limit=_PAGE, sort_by="id"
        )
        ids.extend(row.id for row in rows)
        if len(rows) < _PAGE:
            return ids
