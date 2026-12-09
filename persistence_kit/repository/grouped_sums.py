from __future__ import annotations

import types
from dataclasses import dataclass, fields
from enum import Enum
from functools import partial
from typing import Any, Callable, Iterable, Optional, Sequence, Union, get_args, get_origin, get_type_hints

from persistence_kit.repository.errors import NonNumericFieldError, QueryError, UnknownFieldError
from persistence_kit.repository.ordering import order_rows

ROW_COUNT = "row_count"

_UNION_ORIGINS = (Union, types.UnionType)
_CONTAINER_TYPES = (list, dict, set, frozenset, tuple)
_NAMED_NUMERIC_TYPES = {"int": int, "float": float}
_UNNAMED_ENTITY = "the entity"


@dataclass(frozen=True)
class SumPlan:
    entity: str
    group_by: tuple[str, ...]
    sums: tuple[str, ...]
    sum_types: tuple[Optional[type], ...]
    sort_by: Optional[str]
    sort_desc: bool
    offset: int
    limit: Optional[int]


def _entity_name(entity_type: Optional[type]) -> str:
    return _UNNAMED_ENTITY if entity_type is None else entity_type.__name__


def _field_annotations(entity_type: type) -> dict[str, Any]:
    declared = {field.name: field.type for field in fields(entity_type)}
    try:
        resolved = get_type_hints(entity_type)
    except Exception:
        return declared
    return {name: resolved.get(name, annotation) for name, annotation in declared.items()}


def _without_optional(annotation: Any) -> Any:
    if isinstance(annotation, str):
        text = annotation.replace(" ", "")
        if text.startswith("Optional[") and text.endswith("]"):
            return text[len("Optional["):-1]
        if text.endswith("|None"):
            return text[: -len("|None")]
        if text.startswith("None|"):
            return text[len("None|"):]
        return text
    if get_origin(annotation) in _UNION_ORIGINS:
        members = [member for member in get_args(annotation) if member is not type(None)]
        if len(members) == 1:
            return members[0]
    return annotation


def _numeric_type(annotation: Any) -> Optional[type]:
    plain = _without_optional(annotation)
    if isinstance(plain, str):
        return _NAMED_NUMERIC_TYPES.get(plain)
    if plain is int or plain is float:
        return plain
    return None


def _holds_a_container(annotation: Any) -> bool:
    plain = _without_optional(annotation)
    if isinstance(plain, str):
        return plain.split("[", 1)[0].lower() in {container.__name__ for container in _CONTAINER_TYPES}
    return plain in _CONTAINER_TYPES or get_origin(plain) in _CONTAINER_TYPES


def _field_names(names: Any, option: str) -> tuple[str, ...]:
    if isinstance(names, str) or not isinstance(names, Iterable):
        raise QueryError(f"{option} expects a list of field names")
    listed = tuple(names)
    for name in listed:
        if not isinstance(name, str):
            raise QueryError(f"{option} expects a list of field names")
    if len(set(listed)) != len(listed):
        raise QueryError(f"{option} names a field more than once")
    if ROW_COUNT in listed:
        raise QueryError(f"'{ROW_COUNT}' is the key of the number of rows, so it cannot be used in {option}")
    return listed


def _known_fields(entity_type: Optional[type], names: Sequence[str]) -> dict[str, Any]:
    if entity_type is None:
        return {}
    annotations = _field_annotations(entity_type)
    for name in names:
        if name not in annotations:
            raise UnknownFieldError(name, _entity_name(entity_type))
    return annotations


def group_fields(entity_type: Optional[type], group_by: Sequence[str]) -> tuple[str, ...]:
    names = _field_names(group_by, "group_by")
    annotations = _known_fields(entity_type, names)
    for name in names:
        if name in annotations and _holds_a_container(annotations[name]):
            raise QueryError(
                f"Field '{name}' of {_entity_name(entity_type)} holds several values, so it cannot be grouped"
            )
    return names


def plan_grouped_sums(
    entity_type: Optional[type],
    *,
    sums: Sequence[str],
    group_by: Sequence[str] = (),
    offset: int = 0,
    limit: Optional[int] = 50,
    sort_by: Optional[str] = None,
    sort_desc: bool = False,
) -> SumPlan:
    entity = _entity_name(entity_type)
    grouped = group_fields(entity_type, group_by)
    summed = _field_names(sums, "sums")
    if not summed:
        raise QueryError("sums needs at least one field")
    repeated = [name for name in summed if name in grouped]
    if repeated:
        raise QueryError(f"Field '{repeated[0]}' cannot be grouped and summed in one query")
    annotations = _known_fields(entity_type, summed)
    sum_types: list[Optional[type]] = []
    for name in summed:
        numeric = _numeric_type(annotations[name]) if name in annotations else None
        if entity_type is not None and numeric is None:
            raise NonNumericFieldError(name, entity)
        sum_types.append(numeric)
    if sort_by is not None and sort_by != ROW_COUNT and sort_by not in grouped and sort_by not in summed:
        _known_fields(entity_type, [sort_by] if isinstance(sort_by, str) else [])
        raise QueryError(f"sort_by takes a grouped field, a summed field or '{ROW_COUNT}', not '{sort_by}'")
    if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
        raise QueryError("offset must be zero or a positive integer")
    if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool) or limit < 0):
        raise QueryError("limit must be None, zero or a positive integer")
    return SumPlan(
        entity=entity,
        group_by=grouped,
        sums=summed,
        sum_types=tuple(sum_types),
        sort_by=sort_by,
        sort_desc=bool(sort_desc),
        offset=offset,
        limit=limit,
    )


def order_fields(plan: SumPlan) -> tuple[str, ...]:
    if plan.sort_by is None:
        return plan.group_by
    return (plan.sort_by, *(name for name in plan.group_by if name != plan.sort_by))


def _typed_sum(value: Any, sum_type: Optional[type]) -> int | float:
    if value is None:
        return 0.0 if sum_type is float else 0
    if isinstance(value, int) and sum_type is not float:
        return int(value)
    if sum_type is int and int(value) == value:
        return int(value)
    return float(value)


def build_row(plan: SumPlan, group_values: Sequence[Any], sum_values: Sequence[Any], row_count: Any) -> dict[str, Any]:
    row: dict[str, Any] = dict(zip(plan.group_by, group_values))
    for name, sum_type, value in zip(plan.sums, plan.sum_types, sum_values):
        row[name] = _typed_sum(value, sum_type)
    row[ROW_COUNT] = int(row_count or 0)
    return row


def page_rows(rows: Sequence[dict[str, Any]], plan: SumPlan) -> list[dict[str, Any]]:
    end = None if plan.limit is None else plan.offset + plan.limit
    return list(rows[plan.offset:end])


def empty_result(plan: SumPlan) -> list[dict[str, Any]]:
    if plan.group_by:
        return []
    return page_rows([build_row(plan, (), [None] * len(plan.sums), 0)], plan)


def _sort_token(value: Any) -> tuple:
    if value is None:
        return (0,)
    if isinstance(value, Enum):
        return (1, value.value)
    return (1, value)


def _sort_tokens(row: dict[str, Any], *, names: Sequence[str]) -> tuple:
    return tuple(_sort_token(row[name]) for name in names)


def _ordered(rows: list[dict[str, Any]], plan: SumPlan) -> list[dict[str, Any]]:
    sort_value = None if plan.sort_by is None else partial(_sort_tokens, names=(plan.sort_by,))
    return order_rows(
        rows,
        primary_key=partial(_sort_tokens, names=plan.group_by),
        sort_value=sort_value,
        descending=plan.sort_desc,
    )


def _group_key(row: Any, names: Sequence[str], read: Callable[[Any, str], Any]) -> tuple:
    return tuple(read(row, name) for name in names)


def aggregate_rows(rows: Iterable[Any], plan: SumPlan, read: Callable[[Any, str], Any]) -> list[dict[str, Any]]:
    totals: dict[tuple, list[Any]] = {}
    for row in rows:
        key = _group_key(row, plan.group_by, read)
        bucket = totals.get(key)
        if bucket is None:
            bucket = [0] * (len(plan.sums) + 1)
            totals[key] = bucket
        for position, name in enumerate(plan.sums):
            value = read(row, name)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise NonNumericFieldError(name, plan.entity)
            bucket[position] += value
        bucket[-1] += 1
    if not totals:
        return empty_result(plan)
    groups = [build_row(plan, key, bucket[:-1], bucket[-1]) for key, bucket in totals.items()]
    return page_rows(_ordered(groups, plan), plan)


def count_row_groups(rows: Iterable[Any], group_by: Sequence[str], read: Callable[[Any, str], Any]) -> int:
    if not group_by:
        return 1
    return len({_group_key(row, group_by, read) for row in rows})
