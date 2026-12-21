# Repositories And Entity Relations

## Purpose

This document describes the reusable repository stack provided by `persistence_kit`:

- repository contracts
- concrete repositories by backend
- entity registry and relations
- repository factory by backend
- populated view repository
- recommended host application integration

## Current Internal Layout

- `persistence_kit/contracts/`
- `persistence_kit/repository/`
- `persistence_kit/repository_factory/registry/`
- `persistence_kit/repository_factory/factory/`
- `persistence_kit/repository_factory/view/`

The relevant modules are:

- `persistence_kit/contracts/repository.py`
- `persistence_kit/contracts/view_repository.py`
- `persistence_kit/repository_factory/registry/entity_registry.py`
- `persistence_kit/repository_factory/factory/repository_factory.py`
- `persistence_kit/repository_factory/view/populating_repository.py`

## Base Repository (`Repository`)

File: `persistence_kit/contracts/repository.py`

Available methods:

- `add(entity)`
- `get(entity_id, for_update=False)`
- `list(offset=0, limit=50, sort_by=None, sort_desc=False)`
- `update(entity)`
- `delete(entity_id)`
- `get_by_index(index, value)`
- `count()`
- `count_by_fields(criteria)`
- `list_by_fields(criteria, offset=0, limit=50|None, sort_by=None, sort_desc=False)`
- `distinct_values(field_name, criteria=None)`
- `sum_by_fields(criteria, sums, group_by=(), offset=0, limit=50|None, sort_by=None, sort_desc=False)`
- `count_groups(criteria, group_by)`

Implementations:

- `MemoryRepository` in `persistence_kit/repository/memory_repo/`
- `MongoRepository` in `persistence_kit/repository/mongo_repo/`
- `SqlAlchemyRepository` in `persistence_kit/repository/sqlalchemy_repo/`
- `DynamoRepository` in `persistence_kit/repository/dynamodb_repo/`

### Ordering And Pagination

`list` and `list_by_fields` return rows in a total order, so two pages of the
same listing never share a row and never leave one out. The one case without
that guarantee, on DynamoDB, is described below.

With `sort_by`:

- the rows are ordered by that field and then by the primary key
- both keys follow `sort_desc`: `sort_by="created_at", sort_desc=True` is
  `ORDER BY created_at DESC, id DESC`, the exact reverse of the ascending list
- sorting by the primary key itself adds no second key

Without `sort_by`:

- `SqlAlchemyRepository` (Postgres and SQLite) orders by primary key, in the
  `sort_desc` direction
- `MongoRepository` orders by `_id`, in the `sort_desc` direction, whenever
  `offset` or `limit` is used, which is always the case for `list`.
  `list_by_fields(criteria, limit=None)` without `offset` is not sorted
- `MemoryRepository` keeps insertion order and ignores `sort_desc`
- `DynamoRepository` orders by `id`, in the `sort_desc` direction, in `list` and
  in `list_by_fields(criteria, limit=None)`

How each backend applies it:

- `SqlAlchemyRepository` adds the primary key column to `ORDER BY`
- `MongoRepository` sends `[(field, direction), ("_id", direction)]` as the sort
- `MemoryRepository` and `DynamoRepository` sort in Python
  (`persistence_kit/repository/ordering.py`). In memory, primary keys that
  cannot be compared with `<` leave tied rows in insertion order
- `PopulatingRepository` does the same in Python when it sorts by a field of a
  relation or filters by one

What is not guaranteed:

- `DynamoRepository.list_by_fields` with a `limit` and no `sort_by` stops
  scanning as soon as `offset + limit` rows match and returns them in the
  table's scan order. DynamoDB does not document that order as stable between
  scans, so two pages may overlap there. With `sort_by` (for example
  `sort_by="id"`) the whole table is scanned and the order above applies
- the order is deterministic for a given set of rows. A row inserted or deleted
  between two page requests still shifts the rows after it

Indexes:

- one index on `(sort field, id)` serves both directions:
  `"indexes": {"by_created": ["created_at", "id"]}`
- Postgres and SQLite work without it; Mongo then sorts in memory, also when the
  sort field alone has an index

### Grouped Sums

File: `persistence_kit/repository/grouped_sums.py`

`sum_by_fields` adds up the `sums` fields over the rows that match `criteria` and
returns one dict per combination of the `group_by` values. `count_groups` returns
how many of those combinations there are, before `offset` and `limit`.

Arguments:

- `criteria`: the grammar of `list_by_fields`. Empty criteria take every row, as
  in `count_by_fields`
- `sums`: one or more fields declared as `int` or `float`, optional or not
- `group_by`: zero or more fields of the entity. A field cannot be in both lists,
  nor twice in one
- `sort_by`: a field of `group_by`, a field of `sums` or `"row_count"`
- `offset`, `limit`: applied to groups. `limit=None` returns every group

Each row:

- the `group_by` values, under the field names and in that order
- one key per field of `sums`. A null adds zero and a group with only nulls sums
  zero. The value is an `int` for an `int` field and a `float` for a `float`
  field, also when the database hands back a `Decimal`
- `row_count`, the number of rows in the group. A field with that name cannot be
  grouped or summed

Group values are the ones the backend puts into an entity when it loads it:
`UUID` values are `UUID`, dates stored as text stay text, and an enum is the
value that was stored (`MemoryRepository` holds the entities themselves, so there
it is the enum member).

No matching rows:

- with `group_by`: no rows, and `count_groups` is `0`
- without `group_by`: one row with every sum and `row_count` at zero, and
  `count_groups` is `1`. That total row is paged like any group, so `offset=1`
  or `limit=0` leaves nothing
- criteria that can let nothing through, such as an `and` group with an empty
  list, give the same result without querying the store

Order:

- by `sort_by` and then by the `group_by` fields in the order given, all in the
  `sort_desc` direction, so the descending list is the ascending one reversed
- without `sort_by`, by the `group_by` fields
- a null group value is smaller than any other value in every backend: first
  when ascending, last when descending

How each backend applies it:

- `SqlAlchemyRepository` (Postgres and SQLite) runs one statement with
  `COALESCE(SUM(...), 0)`, `COUNT(*)`, `GROUP BY`, `ORDER BY`, `LIMIT` and
  `OFFSET`. Each grouped column is ordered as `column IS NULL` and then the
  column, which places nulls the same way on both databases. `count_groups` is a
  `COUNT(*)` over the `SELECT DISTINCT` of the grouped columns
- `MongoRepository` runs one pipeline: `$match` with the query `list_by_fields`
  builds, `$group` with `$sum`, `$sort`, `$skip` and `$limit`. A missing field
  and a null fall in the same group. `count_groups` ends the pipeline with
  `$count`
- `MemoryRepository` filters with the criteria matcher and adds up in Python.
  Built by the factory it knows its entity and checks the fields. Built by hand
  without `entity_type=` it takes the field names as given, types each sum by
  the values it finds and refuses a value that is not a number
- `DynamoRepository` scans the table with the filter, loads the entities and
  adds up in Python

Errors, all in `persistence_kit.repository` and all `ValueError`:

- `UnknownFieldError`: a field of `group_by`, `sums` or `sort_by` is not on the
  entity. Its `field` attribute names it
- `NonNumericFieldError`: a field of `sums` is not an `int` or a `float`
  (`bool` does not count). Its `field` attribute names it
- `QueryError`, the base of both: a field grouped and summed at once, a repeated
  field, a `group_by` field that holds a list or a dict, no `sums`, a `sort_by`
  that is not part of the result, or a negative `offset` or `limit`

Indexes:

- the filter is what an index helps: declare one that starts with the fields of
  the criteria, `"indexes": {"by_day": ["day"]}`
- the order is computed over the groups, after adding up, so no index serves it

### Transactions

File: `persistence_kit/repository/transaction.py`

`async with transaction():` groups several calls into one unit: they share a
connection, commit together when the block ends and roll back together if it
raises. `get(entity_id, for_update=True)` locks that row until the block ends;
outside a transaction it raises `TransactionRequiredError`.

- `SqlAlchemyRepository` runs every call inside the block on the transaction's
  connection and adds `FOR UPDATE` to the locking `get`.
- `MemoryRepository` locks rows per transaction, keeps a copy of each row it
  touches to undo it on failure, and returns copies inside the block.
- `MongoRepository` and `DynamoRepository` raise `TransactionNotSupportedError`
  on `add`, `update`, `delete` or a locking `get` inside the block.
- A nested `transaction()` joins the outer one.

`transaction(idempotency_key="...")` also marks the action as done, so it runs
only once (file: `persistence_kit/repository/idempotency.py`):

- Postgres inserts the key into `idempotency_keys` with `ON CONFLICT DO
  NOTHING` on the transaction's connection. A concurrent insert of the same key
  waits for the first transaction; no row inserted means the action was done.
- Memory locks the key like a row and forgets it if the block fails.
- A key already done raises `RepeatedActionError`. Any other default database
  raises `TransactionNotSupportedError`.

## View Repository (`ViewRepository`)

File: `persistence_kit/contracts/view_repository.py`

Available methods:

- `get_with(entity_id, include)`
- `get_by_index_with(index, value, include)`
- `count()`
- `count_by_fields(criteria)`
- `list_with(offset=0, limit=50, include=(), sort_by=None, sort_desc=False)`
- `list_by_fields(criteria, offset=0, limit=50|None, include=(), sort_by=None, sort_desc=False)`

Response shape:

- returns `dict` / `list[dict]` with populated relations according to `include`

## `PopulatingRepository`

File: `persistence_kit/repository_factory/view/populating_repository.py`

`PopulatingRepository` wraps a base `Repository` and:

- resolves relations through `entity_registry`
- supports nested includes like `"room.academic_unit"`
- supports nested sorting like `sort_by="room.block_number"`, with ties broken by primary key
- supports reverse relations through `target_field`
- supports join-like relations through `through`
- delegates `count`, `count_by_fields` and `distinct_values` to the inner repository
- delegates `sum_by_fields` and `count_groups` too, and raises `QueryError` when their criteria name a field of a relation such as `"room.block_number"`, because those sums run in the store

Important notes:

- `include` explicitly defines which relations are populated
- `many=True` returns a populated list
- lookup results are cached within the same query to reduce repeated reads

## Entity Registry And Relations

Files:

- `persistence_kit/repository_factory/registry/entity_registry.py`
- host application bootstrap such as `register_defaults.py`

Each registered entity can define:

- `entity`: domain dataclass
- `collection`: logical collection or table name
- `unique`: logical unique indexes
- `indexes` (optional): non-unique composite indexes, `{"name": ["field", ...]}`
- `database` (optional): backend override per entity
- `relations` (optional): relation map

Composite indexes:

- the field order is the index order: put equality filters first and the range field (a date, for example) last
- Postgres creates `ix_<name>_<table>` and Mongo creates `ix_<name>` the first time the repository initializes; an index that already exists is left as is
- the memory backend accepts the declaration and ignores it
- DynamoDB raises `ValueError` when the repository is built, because its repository only scans; declare the entity on Postgres or Mongo instead
- every field must exist on the dataclass (or be `id`), otherwise building the repository raises `ValueError`
- creating an index on a large existing table blocks writes on it while it builds

Relation fields:

- `local_field`: local field containing the reference
- `target`: target entity key in the registry
- `by`: target field to resolve by, defaults to `id`
- `many`: `True` for one-to-many or many-valued lookup
- `target_field`: reverse field on the target side, or join field pointing to the target when `through` is used
- `through`: join entity key for many-to-many style resolution
- `source_field`: field in the join entity pointing to the source
- `source_by`: lookup field for the source side when `through` is used
- `target_by`: lookup field for the target side when `through` is used
- `on_delete` (optional): what happens to this entity when the row it points to is deleted, `"cascade"` or `"restrict"` (the default)

### Deleting With `on_delete`

File: `persistence_kit/repository_factory/registry/cascade.py`

With `"on_delete": "cascade"` on a child's relation, deleting the parent through
its repository deletes those children first, and their own cascading children, on
every backend:

```python
register_entity("panel", {
    "entity": Panel,
    "collection": "panels",
    "relations": {
        "board": {"local_field": "board_id", "target": "board", "by": "id", "on_delete": "cascade"},
    },
})

await get_repo("board").delete(board_id)   # also deletes its panels
```

- Without `on_delete` nothing changes: deleting the parent leaves the children, and Postgres refuses it while they exist (`ON DELETE RESTRICT`). That guard stays for every relation, cascading or not.
- Postgres and SQLite delete the parent and its children in one `transaction()`: if the parent cannot go, the children stay. A child stored in Mongo or DynamoDB cannot join it and raises `TransactionNotSupportedError`.
- Memory, Mongo and DynamoDB delete the children first and then the parent, without a transaction.
- Only a relation that keeps its parent in its own `local_field`, one parent per row, can cascade. Anything else, or a value other than `"cascade"` and `"restrict"`, raises `ValueError` when a repository is built.
- `delete_many` cascades too.

## Repository Factory

File: `persistence_kit/repository_factory/factory/repository_factory.py`

Main functions:

- `set_registry_initializer(fn)`
- `get_repo(entity_key)`
- `get_repo_view(entity_key)`
- `provide_repo(entity_key)` for FastAPI DI
- `provide_view_repo(entity_key)` for FastAPI DI

Behaviour:

- initializes the registry once through the configured initializer
- selects backend using `RepoSettings.repo_database`
- respects entity-level `database` override
- initializes indexes for Mongo and SQL repositories through the DI provider

## Recommended Host App Boundary

Inside a consumer app such as `api_store_manager_v1`, the reusable part stays in `persistence_kit`.

The host app should keep only:

- entity declarations
- local `register_defaults`
- local seeders and their registration
- application/use-case logic

The host app should not reimplement:

- repository contracts
- memory/mongo/postgres repositories
- seed runner infrastructure
- config registry infrastructure
- populated repository logic

## Recommended Imports

Preferred imports for host applications:

```python
from persistence_kit import Repository, ViewRepository, Database
from persistence_kit.repository_factory import (
    register_entity,
    get_repo,
    get_repo_view,
    provide_repo,
    provide_view_repo,
    set_registry_initializer,
)
from persistence_kit.repository import RepeatedActionError, transaction
```

Only use internal paths when you are extending or testing internals of the library itself.

## Filter Operators

File: `persistence_kit/repository/filter_ops.py`

Supported criteria operators:

- `between`
- `in`
- `gte`, `gt`, `lte`, `lt`, `eq`, `ne`

Also supported:

- scalar value: equality
- list value: multi-value filter

## Examples

Simple field query:

```python
rows = await repo.list_by_fields(
    {"academic_unit_id": unit_id, "year": 2026},
    sort_by="year",
    sort_desc=True,
    offset=0,
    limit=100,
)
```

Query with populated relations:

```python
rows = await repo_view.list_by_fields(
    {"calendar_id": calendar_id},
    include=["course", "professor", "room.academic_unit"],
    sort_by="room.block_number",
    sort_desc=False,
    offset=0,
    limit=100,
)
```

Sums by group, one page and the number of groups:

```python
criteria = {"day": {"gte": "2026-11-01", "lte": "2026-11-30"}, "model": ["turbo", "basic"]}

rows = await repo.sum_by_fields(
    criteria,
    group_by=["rule_id", "model"],
    sums=["messages", "tokens", "cost"],
    sort_by="cost",
    sort_desc=True,
    offset=0,
    limit=20,
)
groups = await repo.count_groups(criteria, group_by=["rule_id", "model"])
total = (await repo.sum_by_fields(criteria, sums=["messages", "tokens", "cost"]))[0]
```

## Recommendations

- use `Repository` when you do not need relations
- use `ViewRepository` only when you need populated data
- keep `include` minimal
- prefer paginated and filtered queries over post-filtering in memory
- prefer `sum_by_fields` over listing rows to add them up in the application
