# persistence-kit

The plumbing every one of our services rewrites: repositories, settings, object
storage, authentication, an HTTP client and a cache. You describe your entities
once and the kit gives you an async repository for them, backed by memory,
MongoDB, PostgreSQL or DynamoDB, without your domain code knowing which one.

Nothing here knows about your business. Roles, permissions, and domain rules stay
in your application.

- Python 3.11+ · async everywhere · type hints shipped (`py.typed`)
- Optional dependencies stay out of the graph until you ask for them

## Five minutes

```bash
pip install persistence-kit
```

```python
from dataclasses import dataclass, field
from uuid import UUID, uuid4

from persistence_kit import Database
from persistence_kit.repository_factory import get_repo, register_entity


@dataclass
class User:
    email: str
    name: str
    id: UUID = field(default_factory=uuid4)


register_entity("user", {
    "entity": User,
    "collection": "users",
    "database": Database.MEMORY,
    "unique": {"email": "email"},
})

repo = get_repo("user")
await repo.add(User(email="ada@example.org", name="Ada"))
ada = await repo.get_by_index("email", "ada@example.org")
```

The repository protocol is small and the same for every backend: `add`, `get`,
`update`, `delete`, `get_by_index`, `list`, `list_by_fields`, `count`,
`count_by_fields`, `sum_by_fields` and `count_groups`.

Switch `database` to `Database.POSTGRES` and the same code talks to PostgreSQL.
That is the whole point of the kit.

## The one idea: the entity registry

Everything else hangs off a single dictionary. You register each entity once,
usually in a `register_defaults()` function in your app, and from then on you ask
for repositories by key.

```python
from persistence_kit.repository_factory import set_registry_initializer

set_registry_initializer(register_defaults)   # called during startup
```

What goes in a registration:

| Key | Meaning |
| --- | --- |
| `entity` | The dataclass this key maps to |
| `collection` | Table or collection name in the backing store |
| `database` | `Database.MEMORY`, `MONGO`, `POSTGRES`, `SQLITE` or `DYNAMODB`. Defaults to `REPO_DATABASE` |
| `unique` | Indexed lookups, `{"index_name": "field"}`, used by `get_by_index` |
| `indexes` | Composite, non-unique indexes for filters and counts, `{"index_name": ["field", ...]}`. Postgres, SQLite and Mongo create them; memory ignores them; DynamoDB rejects them |
| `relations` | How this entity joins to others, including many-to-many through a pivot. With `"on_delete": "cascade"`, deleting the parent deletes this entity's rows too |

Relations are what `get_repo_view(...)` reads to return an entity with its
related rows already populated, so you do not write joins by hand. The shapes and
the traps are in [`docs/repositories_and_relations.md`](docs/repositories_and_relations.md).

Four ways to reach a repository, all equivalent:

```python
get_repo("user")                    # plain repository
get_repo_view("user")               # repository that populates relations
provide_repo("user")                # FastAPI dependency
provide_view_repo("user")           # FastAPI dependency, populated
```

### SQLite

For an app that runs on one machine and does not need a database server, set
`REPO_DATABASE=sqlite` and `SQLITE_PATH` to the file, and install the `sqlite`
extra. It uses the same SQL repository as Postgres, accent-insensitive search
included. What differs:

- Relations get their index but no foreign key constraint, because SQLite cannot
  add one to an existing table.
- A field added to an entity later becomes a nullable column, even if the field
  is required, because SQLite cannot add a `NOT NULL` column without a default.
- Table names cannot start with `sqlite_`; SQLite keeps that prefix for itself.
- One process at a time. Inside `transaction()`, `for_update=True` does not lock
  a single row: SQLite locks the whole file while it writes.
- Idempotency keys (`transaction(idempotency_key=...)`) are not available.

## Listing in pages

`list` and `list_by_fields` take `offset`, `limit`, `sort_by` and `sort_desc`.
Rows that share the same `sort_by` value come back ordered by primary key, so
walking the pages never repeats a row and never skips one:

```python
page = await orders.list_by_fields(
    {"status": "open"},
    sort_by="created_at",
    sort_desc=True,
    offset=40,
    limit=20,
)                                   # ORDER BY created_at DESC, id DESC
```

- The primary key follows `sort_desc`, so the descending list is the ascending
  one reversed and a single index serves both. On a large table declare it:
  `"indexes": {"by_created": ["created_at", "id"]}`. Mongo sorts in memory
  without it, even when `created_at` alone is indexed.
- Without `sort_by`, Postgres and SQLite order by primary key. Mongo does the
  same as soon as `offset` or `limit` is used. Memory keeps insertion order.
- `get_repo_view(...)` breaks ties the same way when it sorts by a field of a
  relation, such as `sort_by="room.block_number"`.
- DynamoDB sorts after scanning the whole table, so `list`, and `list_by_fields`
  with `sort_by` or with `limit=None`, follow the same order. `list_by_fields`
  with a `limit` and no `sort_by` stops scanning once it has enough rows and
  returns them in DynamoDB's scan order, which DynamoDB does not promise to
  repeat: pass `sort_by="id"` there when the pages must not overlap.
- The order is fixed, the data is not: a row added or deleted between two
  requests still shifts the rows after it, as with any `offset`.

## Sums by group

`sum_by_fields` adds up numeric fields where the rows live and returns one row
per group, so a report neither pulls every row into Python nor keeps a summary
table that drifts:

```python
november = {"day": {"gte": "2026-11-01", "lte": "2026-11-30"}}

page = await usage.sum_by_fields(
    november,
    group_by=["rule_id", "model"],
    sums=["messages", "tokens", "cost"],
    sort_by="cost",
    sort_desc=True,
    offset=0,
    limit=20,
)                                   # GROUP BY rule_id, model ORDER BY SUM(cost) DESC, ...
groups = await usage.count_groups(november, group_by=["rule_id", "model"])

page[0]
# {"rule_id": UUID("..."), "model": "turbo", "messages": 5, "tokens": 100, "cost": 0.75, "row_count": 2}
```

- `criteria` is what `list_by_fields` takes: values, lists, ranges, text and
  `and`/`or` groups. Empty criteria take every row, as in `count_by_fields`.
- Each row is a dict with the `group_by` values, one key per summed field and
  `row_count`, the number of rows in the group. A null adds zero. The sum of an
  `int` field is an `int` and the sum of a `float` field is a `float`.
- Group values come back as the backend loads them into an entity: a `UUID` is a
  `UUID`, a date kept as text stays text, and an enum is its stored value (the
  member itself in memory).
- Without `group_by` there is exactly one row, the total, also when nothing
  matches: its sums and its `row_count` are zero. With `group_by`, nothing
  matching means no rows.
- `sort_by` takes a grouped field, a summed field or `"row_count"`. Groups that
  tie follow the `group_by` fields, in the `sort_desc` direction too, so walking
  the pages never repeats a group and never skips one. Nulls are the smallest
  value in every backend. Without `sort_by` the groups follow the `group_by`
  fields.
- `offset` and `limit` cut groups, not rows, and `limit=None` returns them all.
  `count_groups` gives the number of groups before paging. It is its own call so
  a page that shows no total does not pay for one.
- Postgres and SQLite run one `GROUP BY` statement and Mongo one aggregation
  pipeline. Memory adds up in Python. DynamoDB scans the table with the filter
  and adds up in Python, as it does for every query.
- A field the entity does not have raises `UnknownFieldError` and a sum over a
  field that is not an `int` or a `float` raises `NonNumericFieldError`. Anything
  else that cannot be run as asked, such as a field both grouped and summed or a
  `sort_by` outside the result, raises `QueryError`, their base and a
  `ValueError`. The three are in `persistence_kit.repository`.
- `get_repo_view(...)` hands the call to the repository it wraps and refuses
  criteria on a field of a relation, such as `"rule.owner_id"`: filter by the
  ids of the related rows instead.

## Writing many rows

`add_many(entities)`, `update_many(entities)` and `delete_many(ids)` write a
batch in one call:

```python
await clients.add_many(new_clients)
await clients.update_many(changed_clients)
await clients.delete_many([client.id for client in removed_clients])
```

- Postgres and SQLite receive the batch whole, in one connection: either every
  row is written or none is. `delete_many` goes in groups of 1,000 ids.
- Memory, MongoDB and DynamoDB write one row at a time, so a failure halfway
  leaves the rows already written (memory undoes them inside `transaction()`).
- An empty list does nothing. `update_many` writes every column of each entity,
  like `update`.
- A repository of your own that extends `Repository` gets the three without
  writing them: they call `add`, `update` and `delete` row by row.

## Transactions

Each repository call commits on its own. When several writes have to succeed or
fail together, put them inside `transaction()`:

```python
from persistence_kit.repository import transaction

async with transaction():
    counter = await counters.get("resolution", for_update=True)
    counter.value += 1
    await counters.update(counter)
    await resolutions.add(Resolution(number=counter.value, request_id=request.id))
```

- Every repository used inside the block shares one connection. The block
  commits when it ends and rolls everything back if it raises.
- `get(..., for_update=True)` locks the row until the block ends, so a second
  transaction that asks for the same row waits for the first one. That is how to
  hand out consecutive numbers with no repeats and no gaps. Outside a
  transaction it raises `TransactionRequiredError`.
- A `transaction()` opened inside another one joins the outer one.
- Postgres, SQLite and memory take part. Memory behaves the same way for tests: it locks
  rows, undoes the writes when the block fails and, inside the block, returns
  copies, so a change only lands through `update`. Plain reads are not isolated
  in memory: another transaction can see a write before it commits.
- MongoDB and DynamoDB repositories raise `TransactionNotSupportedError` when
  they write or lock a row inside the block.
- Do not run work in parallel (`asyncio.gather`) inside one transaction: it
  shares a single connection.

### Actions that must happen only once

Give the transaction an `idempotency_key` when an action must never run twice,
such as approving a request:

```python
from persistence_kit.repository import RepeatedActionError, transaction

async with transaction(idempotency_key=f"approve-request:{request.id}"):
    ...
```

- The key is saved with the rest of the block, in the `idempotency_keys` table
  of the default database (`REPO_DATABASE`). If the block fails, the key is
  rolled back with it and the action can run again.
- Once the block commits, running it again with the same key raises
  `RepeatedActionError` before the block starts. Its `key` attribute names the
  action.
- When two arrive at the same time, the second waits for the first: if the
  first commits, the second gets `RepeatedActionError`; if it fails, the second
  runs.
- Keys never expire. A key given to a nested `transaction()` belongs to the
  outer one.
- Postgres and memory keep keys. With MongoDB or DynamoDB as the default
  database it raises `TransactionNotSupportedError`.

## Installation and extras

The base install stays light. Each capability that needs a heavy dependency
lives behind an extra, so a service that only talks to Mongo never installs
`boto3` or `fastapi`.

```bash
pip install "persistence-kit[api,security,restclient]"
```

| Extra | Gives you | Pulls in |
| --- | --- | --- |
| `api` | FastAPI exceptions, pagination, route loading, error handlers | fastapi, python-multipart |
| `security` | Memory identity provider and JWT verifier | fastapi, pyjwt, python-multipart |
| `security-cognito` | The above plus AWS Cognito and JWKS | + boto3 |
| `storage-s3` | S3 object storage adapter | boto3 |
| `storage-cdn` | CloudFront signed URLs for media on S3 | boto3, cryptography |
| `storage-routes` | FastAPI route to serve local exports | fastapi, python-multipart |
| `images` | Images reduced to a width, kept as WebP copies | pillow |
| `dynamodb` | DynamoDB repository backend | boto3 |
| `sqlite` | SQLite repository backend, for an app that runs on one machine | aiosqlite |
| `restclient` | The REST client and its cache | httpx |
| `encrypted` | Encrypted request and response payloads | fastapi, cryptography |
| `mail` | Mail templates rendered with Jinja2 (sending itself needs no extra) | jinja2 |
| `tracing` | A span for every REST call, inside the request's trace | opentelemetry-api |
| `observability` | Traces of FastAPI, SQLAlchemy and httpx exported over OTLP/HTTP (the logs and the request context need no extra) | fastapi, opentelemetry-sdk, opentelemetry-exporter-otlp-proto-http, opentelemetry-instrumentation-fastapi, -sqlalchemy, -httpx |
| `testing` | Everything the test suite needs | fastapi, pyjwt, httpx, python-multipart, cryptography, jinja2, aiosqlite, pillow and the `observability` packages |
| `all` | Every optional capability | all of the above |

Importing `persistence_kit` never loads an optional dependency by itself. Ask for
something you did not install and you get a message telling you which extra to
add, not an obscure `ImportError`.

## What is in the box

| Module | What it does |
| --- | --- |
| `contracts/` | The protocols: `Repository`, `ViewRepository`, `ObjectStorage`, `IdentityProvider` |
| `repository/` | One implementation per backend: memory, Mongo, SQLAlchemy, DynamoDB |
| `repository_factory/` | The entity registry, the factory, and the view repository that populates relations |
| `settings/` | `RepoSettings` and `PersistenceKitSettings`, plus shared enums and parsers |
| `storage/` | Object storage: local directory or S3, with presigned URLs |
| `security/` | Identity providers and JWT verifiers, memory or Cognito, and the encrypted envelope format |
| `restclient/` | HTTP client with pluggable auth, endpoint resolution, retries and DTO decoding |
| `cache/` | Key-value cache with TTL and atomic counters: memory, Mongo or DynamoDB |
| `mail/` | Outbound mail through an SMTP relay, with templates that live in the app |
| `excel/` | Writes `.xlsx` workbooks with several sheets and real dates, and reads the tables of an `.xlsx` or a CSV |
| `work_queue/`, `events/` | Jobs attended in order, with retries and fair turns, and events between processes and services ([`docs/work_queue_and_events.md`](docs/work_queue_and_events.md)) |
| `resilience/` | Circuit breaker, shared by anything that calls out |
| `observability` | JSON logs with the request context, one access line per request, security events and OpenTelemetry traces (code in `telemetry/`) |
| `api/` | Reusable FastAPI pieces: error handlers, pagination, rate limiting, encrypted routes |
| `bootstrap/` | Startup helpers, configuration registry, seed orchestration |
| `utils/` | Small transversal helpers such as upserts |

Import from `persistence_kit` when the public facade is enough. Reach into a
subpackage only when you need something implementation-specific. The root
exports about a hundred names, so let your editor complete them rather than
keeping a list here.

## Object storage

Writing generated files without your domain layer knowing where they land.

```python
from persistence_kit.storage import LocalObjectStorage

storage = LocalObjectStorage(
    base_dir=".local",
    public_base_url="http://localhost:8000",
    signing_secret="dev-secret",
)

key = await storage.upload("exports/report.csv", b"id,name\n1,Ada\n", "text/csv")
url = await storage.generate_presigned_url(key)
```

`LocalObjectStorage` writes to a directory and signs its own download URLs.
`S3ObjectStorage` uploads to S3 and returns AWS presigned URLs. Pick one with
`get_export_storage(settings)`, which reads your settings and caches the adapter.
Give `S3ObjectStorage` a `prefix` and every key it writes, presigns, deletes or
lists stays under that folder of the bucket, while the keys you pass and get back
stay relative to it.

For files your users upload, `build_media_storage(settings, namespace=...,
url_prefix=...)` checks type and size and keeps each namespace in its own
folder: `<LOCAL_MEDIA_STORAGE_DIR>/<namespace>` with `MEDIA_STORAGE_PROVIDER=local`,
and `<namespace>/` inside `AWS_S3_MEDIA_BUCKET` with `s3`. Keys are the same on
both, so moving to S3 does not change what your app stores.

```python
media = build_media_storage(
    settings, namespace="avatars", url_prefix="/media/avatars", verify_signature=True
)
data = await media.read_upload(file)
```

The declared type is compared without its parameters and in lower case, on the
upload and in `allowed_content_types`: `audio/ogg; codecs=opus` is `audio/ogg`, and
`Text/CSV; charset=utf-8` is `text/csv`.

`verify_signature=True` also checks that the content is what its type says, so a
file renamed to `.png` is rejected. It is off by default, and it works the same
for any type:

- Types in `CONTENT_SIGNATURES` are checked against those first bytes: PDF, PNG,
  JPEG, GIF, WebP, MP4 (the `ftyp` box at byte 4), WebVTT and the legacy Office
  files (`.doc`, `.xls`, `.ppt` and `.msg`, all OLE2 containers).
- Any other type the [`filetype`](https://pypi.org/project/filetype/) detector
  knows is checked against what it reads from the bytes: audio (Ogg, Opus,
  MP3, M4A, AAC, AMR, WAV, FLAC), video (MP4, QuickTime, WebM, Matroska, AVI),
  images, PDF, Office and OpenDocument files, archives and fonts. Types that share
  a container pass for each other (`CONTENT_FAMILIES`): an Opus voice note in Ogg
  passes as `audio/ogg` or `audio/opus`, an M4A as `audio/mp4` or `video/mp4`, a
  `.docx` as `application/zip`. Synonyms such as `image/jpg` or `audio/x-wav` are
  resolved with `CONTENT_ALIASES`.
- Text types (`text/*`, JSON, XML, YAML and any `+json` or `+xml` type) must be
  valid UTF-8 without NUL bytes.
- A CSV (`text/csv` or `application/csv`) may also be UTF-16 with its byte order
  mark or Windows-1252, the other two encodings Excel saves. NUL bytes outside
  UTF-16 and control characters are rejected, so a binary renamed to `.csv` does
  not pass. Windows-1252 is accepted since 3.36.0.
- Any other type that nothing above recognizes, such as `application/octet-stream`
  or a custom `application/x-...`, is rejected, because its content cannot be
  checked: "No es posible comprobar el contenido de un archivo de tipo ...". Since
  3.29.0; before it passed with a warning. Register its signature, or keep that
  storage with `verify_signature=False`, where nothing changes.

To check a type the detector does not know, add its signatures:
`CONTENT_SIGNATURES["model/gltf-binary"] = (((0, b"glTF"),),)` from
`persistence_kit.storage.content_types`.

#### SVG

An SVG is text that can carry code, so it has no signature to compare: with
`verify_signature=True` and `image/svg+xml` in `allowed_content_types`, the kit
reads it and keeps a clean copy, and that copy is what `read_upload`,
`read_validated_upload` and `validate_upload` give back to be stored. Since 3.33.0.

- It is read with the standard library's expat and nothing is ever fetched or
  expanded. A `<!DOCTYPE>` with definitions inside, where entities, external
  entities and billion-laughs bombs live, is refused with "SVG con definiciones no
  admitidas; solo se admite SVG simple."; a plain one, like the
  `PUBLIC "-//W3C//DTD SVG 1.1//EN"` line some editors write, is accepted and dropped.
- The root has to be `<svg>` in the SVG namespace, and the file well-formed XML;
  anything else is "El contenido del archivo no corresponde a su tipo (image/svg+xml).".
- What stays is an allowlist: drawing elements (`g`, `defs`, `symbol`, `use`,
  shapes, `text`, `tspan`, `textPath`, gradients, `stop`, `pattern`, `clipPath`,
  `mask`, `marker`, `image`, `style`, `filter` and its `fe*` primitives, `title`,
  `desc`) with their geometry and presentation attributes. Everything else goes
  with its content: `script`, `foreignObject`, `iframe`, `embed`, `object`, `a`,
  `metadata`, elements of other namespaces such as Inkscape's or Illustrator's,
  comments and processing instructions. Every `on*` attribute goes too.
- `href` and `xlink:href` stay only as a local `#id`, or, on `<image>`, as a
  `data:image/png|jpeg|gif|webp;base64,` picture. `animate`, `set` and
  `animateTransform` stay only when `attributeName` is a drawing attribute, never
  `href` or `style`.
- In `<style>` and in every attribute, `@import` is removed and any `url(...)` that
  is not `url(#id)` becomes `none`. A stylesheet or attribute with CSS escapes
  (`\`), `expression(`, `image-set(`, `behavior:` or `-moz-binding` is dropped whole.

`sanitize_svg(data)` and `sanitize_css(css)` live in `persistence_kit.storage.svg`
and raise `ContentRejectedError` with the reason. Other types can get a sanitizer
the same way, `CONTENT_SANITIZERS["text/x-..."] = clean`, a function from bytes to
the bytes to keep that raises `ContentRejectedError`; it also becomes the check
`check_content` runs for that type. With `verify_signature=False` the SVG is kept
as it came.

#### Location and device data

A photo taken with a phone carries where and when it was taken and with which
device. `strip_metadata=True` gives back the file without that, in `read_upload`,
`read_validated_upload` and `validate_upload`. It is off by default, and it works
with or without `verify_signature`. Since 3.34.0.

```python
photos = build_media_storage(
    settings,
    namespace="photos",
    url_prefix="/media/photos",
    verify_signature=True,
    strip_metadata=True,
)
```

- JPEG, PNG and WebP lose EXIF, XMP, IPTC, comments, text chunks and whatever comes
  after the picture, such as the clip of a motion photo. The pixels are not encoded
  again, the color profile stays, and so does the orientation when the photo is
  turned, so it looks the same.
- MP4 and QuickTime lose their `udta`, `meta` and `uuid` boxes, which turn into empty
  space of the same size, so the sound and the picture stay where they were. A track
  that records the position second by second, as action cameras and drones do, stays.
- Any other type, GIF, HEIC and PDF included, is kept as it came.
- A file that cannot be read to its end is refused with "El archivo está dañado o
  incompleto.".

`remove_metadata(data, content_type)` in `persistence_kit.storage.metadata` does the
same for bytes you already stored. Add a cleaner for another type with
`METADATA_CLEANERS["image/..."] = clean`, a function from bytes to the bytes to keep.

`read_upload(file)` takes a FastAPI `UploadFile`, or anything with an async
`read(size)` and a `content_type`, reads at most `max_bytes + 1` bytes, validates
them and returns them. For bytes you already hold in memory, such as a file
downloaded from a chat channel, wrap them in `BytesUpload` and nothing touches
the disk:

```python
from persistence_kit.storage import BytesUpload

upload = await media.read_validated_upload(BytesUpload(data, "audio/ogg; codecs=opus"))
```

When you also need the type, `read_validated_upload(file)` runs the same checks
and returns a `ValidatedUpload`: the `data` and the `content_type` that passed
them. Store the file with that type and it is served with it later.

```python
upload = await media.read_validated_upload(file)
await media.upload(key, upload.data, upload.content_type)
```

Every storage keeps the content type it was given on `upload` and `upload_file`,
and `content_type_of(key)` returns it, on the storage itself or on the media
storage. S3 reads it from the object's head. `LocalObjectStorage` writes it to a
`.content-types/` folder at its root that mirrors your keys:
`.content-types/abc/main.png` holds `image/png`. That folder is reserved:
`list_keys` never returns it, `delete` and the scope cleanups remove the type with
the object, and a key inside it raises `StoragePathError`. A local object saved
before 3.21.0 has no stored type, so its type is guessed from the key's extension,
or `application/octet-stream` when there is none. A key with nothing stored
raises `StorageNotFoundError`.

`read(key)` gives back the bytes stored under a key, on the storage itself or on
the media storage, the same way on disk and on S3. A key with nothing stored
raises `StorageNotFoundError`; any other S3 failure raises `StorageError`. Use it
when the service itself needs the content, such as filling a template; to hand a
file to a browser, keep using `generate_presigned_url` or `serve_media_object`.

`serve_media_object(storage, key)` sends the local file with its stored type, or
redirects to a presigned URL on S3, which sends the type S3 stored. Pass
`media_type=` to send another one. A local key with no file raises
`NotFoundException`, so it stays a 404 when a use case wrapped in
`handle_service_errors` calls it.

Every response the kit's routes send, on disk, through the proxy, the S3 redirect
and `serve_local_export`, carries `X-Content-Type-Options: nosniff`, so the browser
never guesses another type. Images, PDF, audio and video are shown inline; any
other type, HTML and the rest of XML included, goes out as
`Content-Disposition: attachment` with the key's file name, so it never renders on
your API's origin. The type that decides it is the one sent, `media_type=` when you
pass it. To show a file inline anyway, replace the header on the response you get
back: `response.headers["Content-Disposition"] = "inline; ..."`.

An SVG is shown inline since 3.33.0, inside a sandbox: on disk, through the proxy
and from `serve_local_export` it also carries
`Content-Security-Policy: default-src 'none'; img-src data:; style-src 'unsafe-inline'; sandbox`,
so opening it straight in the browser runs no script and loads nothing from
outside, even if it was stored before it was cleaned.

On S3, `upload` and `upload_file` store `Content-Disposition: attachment` in the
object for those same types, SVG included, so the presigned URL and CloudFront
send it too. Objects uploaded before 3.29.0 keep their old headers. S3 cannot store
`nosniff` or a Content-Security-Policy in an object: add them with a CloudFront
response headers policy, or serve SVG with `redirect=False`.

With `redirect=False` it reads the S3 object and sends it from your API instead of
redirecting, with the same type rules and a 404 for a missing key. Use it when the
front fetches the file with `fetch` and its Content-Security-Policy only allows
`connect-src 'self'`: the browser blocks the redirect to the bucket, and the bucket
needs no CORS.

#### Images reduced to a width

`serve_image_copy(storage, key, width, cache_control=...)` answers the image stored under
`key` as WebP, reduced to `width` and never enlarged. The first request makes the copy and
keeps it beside the original, under `<key>.widths/<width>.webp`; the next ones only read
it. The original is never touched. Needs `[images]`. Since 3.44.0.

```python
@router.get("/avatars/{width}/{key:path}")
async def read_avatar(width: AvatarWidth, key: str):
    return await serve_image_copy(
        avatars, key, width, cache_control="public, max-age=31536000, immutable"
    )
```

Take the width from an enum of yours: every width somebody may ask for is one more file.

- Transparency and the color profile stay, the EXIF orientation is applied to the pixels,
  and the rest of the metadata is left out.
- SVG, GIF, animated PNG and WebP, CMYK, damaged files, a WebP that is already narrow and
  images over the pixel limits are answered as they were stored.
- Each process reduces one image at a time, in a thread. Requests for the same copy share
  the work. Two processes may both make it; the content is the same and it is written whole.
- When the copy takes longer than `patience_seconds` or the storage fails, the original is
  answered with `waiting_cache_control`, 60 seconds by default, so no cache keeps it in
  place of the copy. The copy is still made. An original that does not exist is a 404.
- `ReductionLimits` holds `quality` (80), `patience_seconds` (5), `max_pixels` (64 million)
  and `max_decoded_pixels` (16 million), the one that bounds memory: a baseline JPEG is
  decoded already smaller, so it passes with more pixels than a PNG or a progressive JPEG. A pixel of an image
  with transparency counts twice, because reducing it takes twice the memory.
- `media.delete_with_copies(key)` deletes the original and its copies. `delete(key)` leaves
  the copies; `remove_scope_dir(scope)` removes both.

`read_image_copy(storage, key, width)` gives the bytes without a response, and
`reduce_image(data, content_type, width)` only reduces: it returns WebP bytes, or `None`
when the image cannot be reduced.

`LocalObjectStorage.upload` writes the file aside and then puts it in place, so whoever
reads it meanwhile sees the old one or the new one, never half of it.

#### Private media behind CloudFront

For media a browser loads by itself, like a `<video>` or a `<track>`, which send
no `Authorization` and need `Range` to seek, keep the bucket private and serve it
through CloudFront with signed URLs. Set these and `generate_presigned_url(key,
expires_in=...)` on an S3 media storage returns a CloudFront URL with a canned
policy instead of an S3 one; CloudFront then handles `Range` and its cache:

| Variable | What it is |
| --- | --- |
| `MEDIA_CDN_BASE_URL` | The CDN origin, such as `https://app.example.org`. Empty keeps the S3 URL |
| `MEDIA_CDN_PATH_PREFIX` | Path before the object, such as `/media` (empty by default) |
| `MEDIA_CDN_KEY_PAIR_ID` | ID of the CloudFront public key in the distribution's key group |
| `MEDIA_CDN_PRIVATE_KEY` | Its RSA private key in PEM, unencrypted; `\n` may be escaped |

The URL is `<MEDIA_CDN_BASE_URL><MEDIA_CDN_PATH_PREFIX>/<namespace>/<key>?Expires=…&Signature=…&Key-Pair-Id=…`,
signed with RSA and SHA-1 as CloudFront asks. The object stays at `<namespace>/<key>`
in the bucket, so the distribution maps the prefix to the bucket's root. With the
base URL set, the other two are required and building the storage fails without
them. Needs `[storage-cdn]`.

On disk, `generate_presigned_url` gives `<PUBLIC_BASE_URL><LOCAL_MEDIA_URL_PATH>/<namespace>/<key>?token=…`,
signed with `LOCAL_EXPORT_URL_SECRET` and valid for `expires_in` seconds.
`LOCAL_MEDIA_URL_PATH` is `/media` by default. Mount a route there that calls
`serve_local_media(storage, key, token)`: it answers 401 without a valid token for
that key, 404 on S3 or for a missing file, and otherwise sends the file like
`serve_media_object`, so the browser can seek with `Range`.

```python
@router.get("/media/clips/{key:path}")
async def clip(key: str, token: str | None = None):
    return await serve_local_media(clips, key, token)
```

FastAPI apps can mount `build_local_export_storage_router(...)` to serve local
files, passing their settings provider, an optional current-user dependency, and
an authorization callback. It sends each file with its stored type; a file
stored without one keeps the type `guess_export_media_type` gives its extension.

Needs `[storage-s3]` for S3 and `[storage-routes]` for the route.

## Security

```python
from persistence_kit.security import MemorySecurityProvider, MemoryJwtVerifier

identity = MemorySecurityProvider(
    jwt_secret="dev-secret-with-enough-length",
    jwt_issuer="local-sandbox",
    seed_role_users=True,
    seed_role_codes=("admin", "operator"),
    seed_user_domain="example.org",
)
verifier = MemoryJwtVerifier(secret="dev-secret-with-enough-length", issuer="local-sandbox")
```

Two protocols, `IdentityProvider` and `TokenVerifier`, with a memory pair for
tests and local work, a Cognito pair for real deployments, and a provider that
keeps email and password users in your own database. Registration,
login, and password-reset results come back as dataclasses, not raw dicts.
`get_identity_provider(settings)` and `get_token_verifier(settings)` build the
right pair from your settings. A third protocol, `SessionVerifier`, is the async
check to put in front of every request: `get_session_verifier(settings)` gives one
that also refuses tokens of a closed session when the provider keeps sessions.

Your roles, authorization policies and route permission matrices stay in your
application. The kit only answers "who is this".

Needs `[security]`, or `[security-cognito]` for Cognito.

### Email and password, stored with your repositories

`RepositoryIdentityProvider` is the third `IdentityProvider`: users live in your own
database through the kit's repositories (memory, SQLite, Postgres or Mongo), so they
survive a restart, and moving to Cognito later is a settings change.

```python
from persistence_kit.security import get_identity_provider, get_session_verifier

identity = get_identity_provider(settings)
await identity.sign_up_user(email="ana@example.org", password="a-long-password")
await identity.set_user_enabled(username="ana@example.org", enabled=True)
tokens = await identity.authenticate_user(email="ana@example.org", password="a-long-password")
claims = await get_session_verifier(settings).verify(tokens.access_token)
```

With `AUTH_PROVIDER=repository` the factories build it on the repositories
`identity_user`, `identity_refresh_token` and `identity_reset_code`, registered on
first use; call `register_identity_entities()` in your `register_defaults()` to
register them yourself. DynamoDB is not supported, because the refresh tokens are
looked up by user and by session.

- **Passwords:** `hashlib.scrypt` (n = 2^15, r = 8, p = 1) with a random salt, compared
  in constant time. A login against an unknown email spends the same work, and a
  hash made with weaker parameters is upgraded on the next good login.
- **Tokens:** HS256, signed with `IDENTITY_JWT_SECRET` (at least 32 characters). The
  access token is short (`IDENTITY_ACCESS_TTL_SECONDS`, 15 minutes) and is the only
  one the verifier accepts. Every refresh rotates the refresh token and stores it;
  presenting one that was already rotated closes that whole session
  (`REFRESH_TOKEN_REUSED`), and logout closes only its own session.
- **Closed sessions:** `verify_access_token(access_token=...)`, which the session
  verifier calls, also checks that the token's session is still open. After a logout,
  a reused refresh token, a password change or reset, or a disabled or deleted user,
  the access tokens of those sessions answer 401 (`La sesión ya se cerró.`) at once
  instead of living out their 15 minutes; `change_password` refuses them too. An open
  session is remembered for `IDENTITY_SESSION_CACHE_SECONDS` (5) to spare one lookup
  per request. A closing done by the same process forgets it at once; one done by
  another replica is seen when that time runs out. `0` looks it up every time. The
  plain `get_token_verifier` stays stateless, for code that cannot await.
- **Lockout:** after `IDENTITY_LOCKOUT_ATTEMPTS` wrong passwords in a row (5) the
  account answers 429 `ACCOUNT_LOCKED`, with `Retry-After`, for
  `IDENTITY_LOCKOUT_SECONDS` (900), even with the right password. A good login
  clears the count. It is stored on the user, so it holds across replicas and
  restarts; the [login lockout](#login-lockout) by address can sit in front of it.
  Only an account that exists can answer `ACCOUNT_LOCKED`, so an app that must not
  reveal which emails are registered uses the login lockout, which counts known and
  unknown emails alike, and sets `IDENTITY_LOCKOUT_ATTEMPTS=0`.
- **Change and reset:** `change_password(access_token=..., current_password=...,
  new_password=...)` is now part of `IdentityProvider` (Cognito and memory implement
  it too). An administrator's `reset_user_password(username=...)` returns a one-time
  `temporary_password` in the result. Both close every session of the user.
- **Reset by mail:** with `IDENTITY_MAIL_RESET_ENABLED=true`,
  `request_password_reset_code(login=...)` mails a single-use code through
  `get_mail_sender()` and `confirm_password_reset(...)` takes it. The code is stored
  hashed, lasts `IDENTITY_RESET_CODE_TTL_SECONDS` and dies after 5 wrong tries. The
  answer is the same whether the user exists or not. The password is checked before the
  code, so a short one spends neither the code nor a try.
- **Codes of digits:** `IDENTITY_RESET_CODE_DIGITS` (6 to 10) mails a number to type instead of
  the long code; spaces are ignored when it comes back. Only a digest keyed with
  `IDENTITY_JWT_SECRET` is stored, and the tries are counted in `get_cache("second-factor")`
  before comparing, so guesses sent at once do not get past five and an unknown email spends
  the same work. With several replicas that cache has to be shared.
- **Your own message:** `get_identity_provider(settings, reset_mail=compose)` sends the
  `MailMessage` that `compose(email, code, minutes)` returns instead of the plain text of the
  kit. `mailer.compose(...)` of the [mail](#mail) section fits inside.
- **New users** start disabled, as with the other providers. The username is the
  email in lower case. Passwords need `IDENTITY_PASSWORD_MIN_LENGTH` characters (10).

### Second factor with an authenticator app

`IDENTITY_SECOND_FACTOR_ENABLED=true` makes the `repository` provider ask every user for a
TOTP code (RFC 6238, six digits, 30 seconds) after the password. It works with any
authenticator app, sends nothing and costs nothing. `get_identity_provider(settings)`
returns a `SecondFactorIdentityProvider`, which also implements `SecondFactorProvider`.

```python
from persistence_kit.security import SecondFactorStep, get_second_factor_provider

identity = get_second_factor_provider(settings)
start = await identity.start_login(email=email, password=password, device_token=device_cookie)
if start.login is not None:
    return start.login

if start.challenge.step is SecondFactorStep.ENROLL:
    enrollment = await identity.start_enrollment(challenge_token=start.challenge.token)
    done = await identity.confirm_enrollment(challenge_token=start.challenge.token, code=code)
else:
    done = await identity.complete_login(
        challenge_token=start.challenge.token, code=code, trust_device=True
    )
```

- **No session without the code:** `start_login` gives a challenge, a signed token that
  only serves to enroll or to verify, for `IDENTITY_SECOND_FACTOR_CHALLENGE_SECONDS` (600).
  It dies with a password change. `authenticate_user` answers 403
  `SECOND_FACTOR_REQUIRED`, so a forgotten call site cannot skip the second step.
- **Enrollment:** the first login asks for it. `uri` is the `otpauth://` address to draw as
  a QR and `secret` the same key to type by hand. Nothing is stored until a code confirms it.
- **Starting over:** each challenge has its own key, so the code of an earlier attempt is
  refused. Save `enrollment.kept_token` in an http-only cookie for `enrollment.kept_seconds`
  (an hour) and pass it as `kept_token` to `start_enrollment` and `confirm_enrollment`: that
  browser keeps the key while it lasts and any other gets a new one. Clear the cookie once the
  code is confirmed.
- **Recovery codes:** `confirm_enrollment` returns ten, once. Each opens one session in
  place of the app. `renew_recovery_codes(username=..., code=...)` replaces them and asks for
  a code of the app.
- **Trusted devices:** with `trust_device=True` the answer brings a `device_token` for a
  cookie; `start_login` with it skips the code, never the password, for
  `IDENTITY_TRUSTED_DEVICE_SECONDS` (30 days). Use one cookie per user. A role listed in
  `IDENTITY_TRUSTED_DEVICE_EXCLUDED_ROLES` always gives the code. A password change or reset
  forgets the devices; `change_own_password(...)` keeps the one in use and returns the new
  session, because the old ones are closed.
- **Abuse:** five wrong codes lock the second step for 15 minutes, counted before the code
  is checked, and each code opens a single session. The counts live in
  `get_cache("second-factor")`, so `CACHE_BACKEND` decides whether every replica shares them.
- **New phone:** `release_second_factor(username=..., code=...)` is for the user: it takes a code
  of the app or a recovery code and leaves the account ready to enroll again.
- **Lost phone:** `reset_second_factor(username=...)` forgets the key, the recovery codes and
  the devices and closes the sessions; the next login enrolls again. Who may call it is
  up to your application. `second_factor_status` and `enrolled_usernames` say who has one.
- **At rest:** the TOTP key is sealed with AES-GCM and the recovery codes and devices are
  keyed digests, all under `IDENTITY_SECOND_FACTOR_SECRET` (at least 32 characters). Losing or
  changing that secret makes every second factor unreadable (503
  `SECOND_FACTOR_UNREADABLE`) until it is reset.

It adds the repositories `identity_second_factor` and `identity_trusted_device`, registered
only when it is enabled; call `register_second_factor_entities()` in your
`register_defaults()` to have them in your migrations.

### Sessions with a device, a limit and an end

Optional, for the `repository` provider with or without the second factor. An application that
does not use it keeps working as before and gets no new table.

```python
from persistence_kit.security import SecondFactorStep, SessionOrigin

start = await identity.start_login(
    email=email,
    password=password,
    origin=SessionOrigin(kind="computer", device="Chrome en Windows", place="Medellín, Colombia"),
    session_token=refresh_cookie,
)
if start.challenge is not None and start.challenge.step is SecondFactorStep.SESSION:
    show(start.challenge.replacement.closing, start.challenge.replacement.staying)
    done = await identity.replace_session(challenge_token=start.challenge.token)
```

- **What is kept:** one `IdentitySession` per session opened with an `origin`: its `kind` (a word
  of your application), the device, the place, when it started, when it was last renewed and when it
  ends. `start_login`, `authenticate_user` and `change_own_password` take the `origin`; the steps of
  the second factor remember the one given at the start, in `get_cache("second-factor")`.
- **Limit:** `IDENTITY_SESSIONS_PER_KIND` sessions of each kind (`0`, no limit). When it is full
  nothing opens: after the password, and after the code if there is one, the answer is a challenge
  with the step `session`, the session to close (the idlest) and the ones that stay. In
  `complete_login` it comes in `challenge`, with `login` empty. `replace_session` closes it and
  opens the new one; it serves once, expires like the other steps and works if the other session
  had already closed. `authenticate_user` answers 403 `SESSION_REPLACEMENT_REQUIRED` instead.
- **A limit for each user:** `get_identity_provider(settings, session_limit=limit_of)` takes an
  `async def limit_of(username: str, kind: str) -> int`, asked at every login while
  `IDENTITY_SESSIONS_PER_KIND` is above `0`; what it returns replaces that number, and `0` is no
  limit for that user and kind. A lower limit closes nothing until the next login of that kind;
  the sessions over it that leave with the idlest come in `replacement.also_closing`.
- **Two logins at once** do not go over the limit: each one records its session and then closes the
  spare ones, from the idlest.
- **Same browser:** with its refresh token in `session_token`, the session it already had is
  replaced without asking. Linking the authenticator app for the first time does not ask either,
  because that answer has to show the recovery codes.
- **End:** `IDENTITY_SESSION_MAX_SECONDS` after it opened (`0`, never), however much it is renewed.
  Each refresh token expires at the earlier of that moment and `IDENTITY_REFRESH_TTL_SECONDS`.
- **List and close:** `list_sessions(username=...)` gives the open ones, last used first, and
  `close_session(username=..., session_id=...)` answers `False` for one that is not theirs. The `sid`
  claim of the access token says which one is the current. Closing cuts the access within
  `IDENTITY_SESSION_CACHE_SECONDS`.
- Logging out, disabling or deleting the user and changing or resetting the password delete the
  records too. Sessions opened without an `origin` are neither listed nor counted.

It adds the repository `identity_session`, registered when either setting is on; call
`register_session_entities()` in your `register_defaults()` to have it in your migrations, or to list
sessions with both settings off. `isinstance(identity, SessionProvider)` says whether a provider
has all this: Cognito and memory do not.

#### Sessions for credentials the app verified

When the application checks the credential itself (a badge, a link it signed), it opens the
session with `open_trusted_session(username=..., origin=...)`: no password, and the same tokens,
session record, limit per kind, maximum duration and last login date as a password login. An
unknown, locked or disabled user gets the same error as in the login (401 `INVALID_CREDENTIALS`,
429 `ACCOUNT_LOCKED`, 403 `ACCOUNT_DISABLED`); a full kind answers 403
`SESSION_REPLACEMENT_REQUIRED`. It never skips the second factor: `SecondFactorIdentityProvider`
answers 403 `SECOND_FACTOR_REQUIRED` and opens nothing. `isinstance(identity, TrustedSessionOpener)`
says whether a provider can do it.

When a person signs in that way (Google, for example), use
`start_trusted_login(username=..., device_token=..., origin=..., session_token=...)`. It replaces only
the password: the answer is the same `LoginStart` as in `start_login`, with the session or with the
step that is missing, so the second factor and the limit of sessions stay in place.
`isinstance(identity, TrustedLoginStarter)` says whether a provider can do it. Look the user up by the
identifier of the external account that they linked, never by the email it brings, and answer every
failure the same, or the login tells which emails have an account.

Before linking or unlinking that external account, ask for the password again with
`confirm_credentials(username=..., password=..., code=...)`: it opens nothing, answers 400
`INVALID_CURRENT_PASSWORD` to a wrong password and, with the second factor on, also spends a code of
the app. Inside a session, `confirm_second_factor(username=..., code=...)` spends the code alone, without
asking for the password.

`sign_up_user` hashes the password before looking for the email, so an email that already has an
account takes as long as a new one. With `IDENTITY_LOCKOUT_ATTEMPTS=0` a wrong password writes nothing, so it takes the same time with a
known email and with an unknown one.

### Auth rate limit

```python
from fastapi import Depends

from persistence_kit.api import build_auth_rate_limit_dependency

login_limit = build_auth_rate_limit_dependency(
    scope="auth-login",
    limit_setting_name="auth_login_rate_limit",
    settings_dep=get_settings,
)


@router.post("/login", dependencies=[Depends(login_limit)])
async def login(payload: LoginRequest) -> LoginResponse:
    ...
```

The dependency caps attempts per client address and answers 429 with a
`Retry-After`. `TRUSTED_PROXY_HOPS` decides which address is the client.

Unless the app puts its own limiter in `app.state.auth_rate_limiter`, it uses
`build_rate_limiter()`: a `CacheRateLimiter` over `get_cache("rate-limit")`, so
`CACHE_BACKEND` decides where the counts live. With `CACHE_BACKEND=dynamodb` (or
`mongo`) every replica counts against the same limit and a deploy does not reset
it; with `memory` each process counts on its own. `CacheRateLimiter(cache)` takes
any other `Cache` as well.

It counts with an approximate sliding window: one counter per fixed window, kept
by the cache for two windows, plus the previous window weighted by how much of it
still falls inside the last `AUTH_RATE_LIMIT_WINDOW_SECONDS`. A rejected attempt
counts too, so a client that keeps hammering stays blocked, and `Retry-After` is
the first second its next attempt would pass.

`InMemoryRateLimiter` is still available for apps that set it explicitly; it
keeps the count inside the process.

With `STAGE=production` the limit cannot be turned off and the cache cannot be
`memory`; see [Settings](#settings).

### Login lockout

The rate limit counts every attempt from an address. `LoginLockout` counts only
the failed ones, and blocks for `AUTH_LOCKOUT_SECONDS` once a scope reaches its cap:

| Scope | Counts | Cap |
| --- | --- | --- |
| `pair` | failures of one username from one address | `AUTH_LOCKOUT_PAIR_ATTEMPTS` (5) |
| `user` | failures of one username from any address | `AUTH_LOCKOUT_USER_ATTEMPTS` (20) |
| `client` | failures from one address with any username | `AUTH_LOCKOUT_CLIENT_ATTEMPTS` (20) |

```python
from persistence_kit import build_login_lockout

lockout = build_login_lockout(settings)

locked = await lockout.blocked(username=username, client_id=client_ip)
if locked:
    raise HTTPException(429, headers={"Retry-After": str(locked.retry_after)})
if not await credentials_are_valid(username, password):
    await lockout.fail(username=username, client_id=client_ip)
    raise HTTPException(401)
await lockout.succeed(username=username, client_id=client_ip)
```

Check `blocked` before checking the password, so a blocked attempt is refused
even with the right one and the answer is the same whether the user exists or
not. `fail` returns the `Lockout` it just started, if any, for the log. `succeed`
clears the `pair` count only, so a login that works does not hand a distributed
attacker a fresh `user` budget. A failure without a username (`username=None`)
counts for the address alone. A cap of `0` turns that scope off.

The counts live in `get_cache("login-lockout")`, so `CACHE_BACKEND` decides
whether every replica shares them, and the keys are SHA-256 digests: the cache
never holds a username or an address. The lockout follows
`AUTH_RATE_LIMIT_ENABLED`, off by default in `local`.

### Sealed secrets and key rotation

`SecretSealer` seals short secrets (a TOTP key, a channel token, a phone number) with
AES-GCM, bound to a `context` such as `"clients:phone:<business_id>"`, so a value copied to
another row or business does not open.

```python
from persistence_kit.security import SecretSealer

sealer = SecretSealer(sealing_secret, keys=sealing_keys)
sealed = sealer.seal(phone, context=f"clients:phone:{business_id}")
phone = sealer.open(sealed, context=f"clients:phone:{business_id}")
phone_digest = sealer.digest("phone", phone)
```

- **One secret:** `SecretSealer(secret)` seals in `v1.<base64>`, as before.
- **A key ring:** `keys="k2:<secret>,k1:<secret>"` (each secret at least 32 characters, no
  commas; key ids of letters, digits, `-` and `_`). New values are sealed with the first key
  as `v2.<kid>.<base64>`. Every `v2` value whose key id is still in the ring opens, and every
  `v1` value opens with `secret`.
- **Rotation:** put the new key first, deploy, and run a command that walks the stored values
  and replaces each one with `sealer.reseal(value, context=...)`; `needs_reseal(value)` says
  which ones still use an older key or `v1`, and `reseal` returns a current value unchanged.
  When nothing needs a reseal, drop the old key from the ring.
- **Blind indexes do not move:** `digest` and `derive` always come from `secret`, never from
  the ring, so a `phone_digest` column keeps finding its rows through every rotation. That
  makes `secret` permanent: rotate the ring, not `secret`. Changing `secret` means opening
  every `v1` value and recomputing every digest.

`SealedKeyVault` is the same for credentials a service stores, such as the keys of a
channel or a payment provider. It seals with the ring and still opens the JSON envelopes
written before with `json.dumps(encrypt(plaintext, key))` of
`persistence_kit.security.encrypted`, given the 32-byte `legacy_key` they used, whatever their
age; `needs_reseal` reports them, so the same rotation command moves them to the ring.

```python
from persistence_kit.security import SealedKeyVault, SecretSealer

vault = SealedKeyVault(SecretSealer(secret, keys=keys), legacy_key=old_aes_key, context="channels")
token = vault.open(stored)
stored = vault.reseal(stored)
```

Both raise `SealedSecretError` when a value does not open. They need `cryptography`
(`[encrypted]`).

## Encrypted payloads

For data that should not be readable between the browser and your handler, not
even to a proxy that terminates TLS.

```python
from fastapi import APIRouter, FastAPI

from persistence_kit import (
    EncryptedResponseMiddleware,
    build_encrypted_route,
    encrypted,
)

router = APIRouter(route_class=build_encrypted_route(get_settings))


@router.post("/login", openapi_extra=encrypted(fields=["password"], response_fields=["token"]))
async def login(payload: LoginRequest) -> LoginResponse:
    ...


app = FastAPI()
app.add_middleware(EncryptedResponseMiddleware)
app.include_router(router)
```

The client generates one AES-256-GCM key per request, wraps it with the server's
public key, and sends it inside the envelope. The route unwraps it and opens the
payload before your handler runs; the middleware encrypts whatever comes back with
the same key, including the errors your own `exception_handler` builds. Your
handler never sees an envelope, and both pieces are required.

Two modes. `encrypted()` encrypts the whole body and the whole response.
`encrypted(fields=[...])` encrypts named fields only, so the rest of the payload
stays readable; paths may be nested and may cross lists, as in `items[].price`.
Those paths are validated when the route is mounted — against your Pydantic body
when there is one — so a typo fails at startup rather than quietly leaving the
field unencrypted.

By default the private key is generated in memory at startup, so encrypted routes
work with no configuration. Set `ENCRYPTED_TYPE=local` to load a fixed base64 PEM
from `ENCRYPTED_PRIVATE_KEY`, or `ENCRYPTED_TYPE=kms` to keep it inside AWS
KMS. Clients fetch the matching public key from your own endpoint, built on
`public_key_der_b64(provider)`.

Outside the local stage the kit logs a warning when `ENCRYPTED_TYPE=memory` or
`CACHE_BACKEND=memory`: both keep per-process state that several replicas do not
share. It warns and starts anyway, except that with `STAGE=production` the
settings already refuse `CACHE_BACKEND=memory`.

Envelopes carry a timestamp, expire after sixty seconds, and each nonce is
accepted once, so a captured request cannot be replayed. Anything malformed,
expired, replayed or tampered with comes back as a 400.

In `local` stage a plain body is allowed through, so you can call your API from
Swagger while developing.

Needs `[encrypted]`.

## REST client and cache

For calling somebody else's HTTP API without writing the same client again.
Register a service once, then ask for its client:

```python
from persistence_kit.restclient import get_rest_client, register_rest_service, ServiceConfig

register_rest_service(
    "billing",
    base_url="https://billing.example.org/api",
    config=ServiceConfig(
        default_headers={"X-Api-Key": settings.billing_key},
        timeout_seconds=10,
        cacheable=True,
        cache_ttl_seconds=300,
    ),
)

client = get_rest_client("billing")
```

It brings pluggable authentication (`NoAuth`, `ApiKeyAuth`, `BasicAuth`,
`BearerAuth`, `OAuth2ClientCredentials`, `LoginTokenAuth`), endpoint resolution
that can read a service directory, a retry policy, DTO decoding through
`decode`, and optional response caching. `MemoryRestClient` stands in for the
real one in tests.

Base URLs can be overridden per environment with `REST_SERVICE_URLS`, a JSON map
of service name to URL, without touching the registration.

Every call carries `X-Request-ID` with the transaction id of the request it is made
from and, with `[tracing]` installed, a `traceparent` of its client span, so the
service on the other side logs and traces under the same id. A header the caller
already set is left alone.

With `[tracing]` installed and a tracer provider in the app, every call is a client
span inside the current trace, named `<METHOD> <path>` (`GET /api/invoices`) and
tagged with the service in `peer.service`, with the host, the status and the retries. The query string is
never recorded, and a failure keeps only the error type, not its message, so a
password sent as a query parameter does not reach the traces. `MemoryRestClient`
registered under a name produces the same spans, so they show up in local runs too.

The cache is a plain key-value store with TTL, chosen by `CACHE_BACKEND` the
same way repositories are chosen by `REPO_DATABASE`. Set `CACHE_NAMESPACE` when
several apps share one DynamoDB table or Mongo collection so their keys do not
collide.

```python
sent_today = await get_cache("mail").increment("sent:2026-11-21", ttl_seconds=86400)
```

`increment` adds one atomically and returns the new value. A missing or expired
key starts at 1 with the given TTL; a live one keeps its expiry, so the counter
covers a fixed window. It is atomic on every backend (a single pipeline update in
Mongo, a conditional `UpdateItem` in DynamoDB), including a key the backend's TTL
sweep has not deleted yet, so replicas can share a counter.

Both are covered in depth in [`docs/restclient_and_cache.md`](docs/restclient_and_cache.md).

Needs `[restclient]`.

## Mail

Sending mail from an application without it knowing which relay carries it.
The kit ships the machinery and no templates: the words belong to the app that
sends them.

```python
from persistence_kit.mail import MailMessage, build_mailer

mailer = build_mailer("app/templates/mail")

message = mailer.compose(
    "user_roles_changed",
    to="ana@udea.edu.co",
    cc=["coordinacion@udea.edu.co"],
    bcc="auditoria@udea.edu.co",
    context={"name": "Ana", "roles": ["Préstamos", "Reportes"]},
)
mailer.dispatch(message)
```

A template is a folder in the app's directory, `user_roles_changed/`, with
`subject.txt` (required) and `body.html` or `body.txt` (at least one). The same
files can also live loose in the directory as `user_roles_changed.subject.txt`,
`user_roles_changed.html` and `user_roles_changed.txt`; the folder wins when both
exist. They are Jinja2, so a layout can be shared with `{% extends "shared/layout.html" %}`,
resolved from the directory root. HTML is autoescaped, and a variable missing from
the context fails instead of rendering blank.

```text
templates/mail/
  shared/layout.html
  images/logo.png
  user_roles_changed/
    subject.txt
    body.html
    body.txt
    sample.json
```

`to`, `cc`, `bcc` and `reply_to` take a string, a `MailAddress` or a list of them.
Blind copies travel in the SMTP envelope only and never appear in the headers.
Attachments go in `attachments` as `MailAttachment(filename, content, content_type)`.

`compose` raises on a broken template, so a test that composes every template
catches it. `dispatch` delivers in the background: if the relay fails, the error
is logged and the request that triggered the mail carries on. Use `await
mailer.send(message)` when the caller has to know, and `await
mailer.wait_for_pending()` in tests or at shutdown.

Images are embedded, not linked: `<img src="cid:logo.png">` in a template attaches
`images/logo.png` from the same directory as an inline part, so it shows even where
remote images are blocked. `compose` adds it on its own; a missing file or one that
is not an image fails like a missing variable. `MailAttachment(..., content_id=...)`
does the same for images the caller builds.

A template can carry a fourth file, `sample.json` (`user_roles_changed.sample.json`
when loose), with an example context. `MailTemplates.names()` lists the templates and
`sample_context(name)` reads that file, so one parametrized test covers them all.
The same sample drives the preview, which renders without sending:

```bash
python -m persistence_kit.mail.preview app/templates/mail user_roles_changed
```

It writes the `.html` and the `.txt` to a temporary folder, prints the subject
and opens the HTML in the browser. Without names it renders every template;
`--output` changes the folder and `--no-open` skips the browser.

The sender is chosen by `MAIL_BACKEND`. `memory` keeps messages in
`MemoryMailSender.sent`, for tests and for local runs where no relay accepts you.
`smtp` delivers through `SmtpMailSender`, which upgrades with STARTTLS and logs in
only if `MAIL_SMTP_USERNAME` is set, so a relay that authorizes by IP works as is.

Needs `[mail]` for templates. `MailMessage` and the senders use only the standard
library.

## Excel

Writing an `.xlsx` report without a spreadsheet library. Each `ExcelSheet` is one
tab, and `build_xlsx` returns the workbook as bytes, ready to upload or to serve
with `EXCEL_MEDIA_TYPE`.

```python
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

from persistence_kit.excel import EXCEL_MEDIA_TYPE, ExcelSheet, build_xlsx

content = build_xlsx(
    sheets=[
        ExcelSheet(
            name="Comisiones",
            headers=["Nombre", "Inicio", "Solicitud", "Aprobada"],
            rows=[["Ana", date(2026, 9, 29), datetime(2026, 9, 29, 14, 12, tzinfo=UTC), True]],
        ),
        ExcelSheet(name="Filtros", headers=["Filtro", "Valor"], rows=[["Unidad", "Física"]]),
    ],
    timezone=ZoneInfo("America/Bogota"),
)
await storage.upload("report.xlsx", content, content_type=EXCEL_MEDIA_TYPE)
```

Every sheet gets a bold header row that stays frozen while scrolling and carries
an autofilter. Each column is as wide as its longest value, header included,
between 8 and 60 characters, so nothing is cut and a long text does not swallow
the screen. Text in a column that reaches 60 wraps inside its cell instead of
hiding behind the next column.

A sheet name has 1 to 31 characters, none of `[ ] : * ? / \`, does not start or
end with an apostrophe and is not repeated, ignoring case. Otherwise
`build_xlsx` raises `ValueError`, since Excel would refuse to open the file.

A cell takes `str`, `int`, `float`, `bool`, `date`, `datetime` or `None`:

- `date` and `datetime` are real Excel dates, shown as `dd/mm/yyyy` and
  `dd/mm/yyyy hh:mm`, so they sort and filter as dates, not as text.
- A `datetime` with a timezone is moved to `timezone` before it is written, since
  a cell keeps only the clock time. Without `timezone` it raises `ValueError`: the
  kit does not guess, and a report in UTC would show every hour wrong. A naive
  `datetime` is written as it is.
- A date before 1 March 1900 raises `ValueError`: Excel counts a 29 February
  1900 that never existed, so it would show 28/02/1900 as 29/02/1900 and the
  earlier ones as `#######`. A `datetime` with a timezone is checked after it is
  moved to `timezone`.
- `bool` is an Excel boolean, which each reader sees in their own language. Its
  column is wide enough for the longest word, such as `VERDADERO`.
- `None` leaves the cell empty, and so does a row shorter than the headers.
- Text is escaped, and the characters XML rejects are dropped: control
  characters, lone surrogates and U+FFFE and U+FFFF. `NaN` and
  infinities are written as text, because Excel cannot store them as numbers.

`build_xlsx` raises `ValueError` before writing anything when there are no sheets,
a sheet has no headers, a row has more cells than headers, or a sheet name is
empty, longer than 31 characters, repeated ignoring case, or uses `[ ] : * ? / \`.

Uses only the standard library, so it needs no extra.

### Reading tables

`read_xlsx` and `read_csv` turn a file somebody uploads into a list of rows, all
of the same width. Both are written for files from outside: the limits are
checked while reading, before the whole content is in memory.

```python
from persistence_kit.excel import TableReadError, TableTooLargeError, read_csv, read_xlsx

data = await media.read_upload(file)
try:
    rows = read_xlsx(data, max_rows=10_000)
except TableTooLargeError:
    ...
except TableReadError:
    ...
```

`rows[0]` is row 1 of the file: blank rows keep their place, and the rows and
columns left blank at the end are dropped. A table without data is `[]`. Both
functions work in memory and take processor time, so in an async app call them
with `asyncio.to_thread`.

`read_xlsx(data, *, max_rows, max_columns=60, max_uncompressed_bytes=64 MiB)`
reads the first visible sheet that has data:

- A date is a `date` or a `datetime` according to the number format of the cell,
  in both date systems of Excel (1900 and 1904). A cell with only a time is its
  text, `10:30`. An elapsed time such as `[h]:mm` stays a number.
- A whole number is an `int`, so a phone kept as a number is `3005550134` and
  never `3005550134.0` nor `3.005550134E9`.
- Shared, inline and formatted texts are plain `str`.
- A formula gives the result saved in the file. An error such as `#N/A` is `None`.
- In merged cells the value is in the first one and the rest are `None`.

`read_csv(data, *, max_rows, max_columns=60)` reads UTF-8 with and without byte
order mark, UTF-16 and Windows-1252, finds whether the delimiter is a comma, a
semicolon or a tab, and keeps quoted delimiters and line breaks inside their
cell. Every value is `str` and a blank one is `""`. The `sep=;` line that Excel
understands sets the delimiter and is not a row.

`TableReadError` means a damaged file, one with a password, an old `.xls` or
something else with another name. `TableTooLargeError`, which is also a
`TableReadError`, means more rows, columns or uncompressed bytes than allowed, or
a cell beyond the 32,767 characters of Excel. Both are `ValueError`, with messages
in English for the log, so the app writes its own for the person.

A workbook is a zip with XML inside, so the reader counts the bytes it really
uncompresses instead of trusting the sizes the zip declares, refuses any XML
definition (`DOCTYPE`), and only follows references to parts of the same file. It
never writes to disk.

## Resilience

`CircuitBreaker` is domain-agnostic and shared by anything that calls out: after
enough consecutive failures it opens, fails fast with `CircuitOpenError` instead
of hammering a service that is already down, and closes again after a cooldown.
`RetryPolicy`, which lives with the REST client, handles the retry side.

## Observability

The logs, traces and request context that SIGA, Store Manager and Turnabela share.
One call, after the routes and before the app starts:

```python
from persistence_kit.observability import configure_observability

configure_observability(app, settings)
```

It does three things:

- **Logs.** Every record goes to stdout as one JSON object (`LOG_FORMAT=text` gives a
  readable line for a terminal) with `timestamp, level, logger, event, service, version,
  environment, transaction_id`, the context fields that are set (`session_id, client_ip,
  username, document, business_id, actor`) and the record's `extra` fields. The context is
  added by a filter of the handler when the line is written, so `extra` may use the same
  names (`logger.info("x", extra={"business_id": ...})`): the value the call passed wins and
  is scrubbed like any other extra, and the context fills only what the call left out. The
  uvicorn loggers go through the same handler and its own access log is turned off.
- **Request context.** `RequestContextMiddleware` wraps the whole app, outside the tracing
  middleware. The transaction id is the trace id of an incoming `traceparent`, else an
  `X-Request-ID` that is a UUID, else a new one: 32 hex characters, sent back in
  `X-Request-ID` and kept in `request.state.transaction_id`. When the request ends it writes
  one `http_request` line on the `app.request` logger with `method, path, route, status,
  duration_ms` and `transaction_id`; `route` is the full template that matched, with the
  prefixes of every included router and of any `app.mount` above it
  (`/api/market/v1/businesses/{business_id}/orders`), or `unmatched` when no route answered, and `status_code` repeats `status` for the SIGA
  dashboards. 5xx lines are `ERROR`, 4xx `WARNING`. `HEALTHCHECK_PATH` and the docs are not
  logged.
- **Traces**, with `[observability]`, when `OBSERVABILITY_ENABLED` is true and
  `OTLP_TRACES_ENDPOINT` is not empty: a global `TracerProvider` exporting over OTLP/HTTP,
  sampled at `TRACES_SAMPLE_RATIO` (parent based), whose trace id is the transaction id, so a
  log line and its trace are found with the same value. FastAPI, httpx, httpx2 and the
  SQLAlchemy engines of the kit are instrumented; `trace_engine(engine)` adds an engine of
  your own. Each HTTP client is traced only if it is installed: every outbound call gets a
  client span, `traceparent` and, unless the caller set one, `X-Request-ID` with the
  transaction id, as the kit's REST client does. `httpx2` needs
  `opentelemetry-instrumentation-httpx` 0.65b0 or newer; with an older one only `httpx` is
  traced. After `httpx2.alias_httpx()` both names are one module and it is traced once.

After authenticating, tell the logs who is acting:

```python
from persistence_kit.observability import bind_log_context, bind_session, record_security_event

bind_log_context(business_id=user.business_id, actor=user.username)
bind_session(session.id, user.username)
record_security_event("login_failed")
```

`bind_log_context` keeps `business_id` and, as `actor`, the first 16 hex characters of
HMAC-SHA256 of the username keyed by `LOG_ACTOR_KEY`: never the username itself, but always
the same value for the same person. Without `LOG_ACTOR_KEY` the key is random per process,
so set it where lines of several replicas or restarts must match. `bind_user` and
`bind_session` keep the username in clear (the part before `@`), the session and, if given, a
document, as SIGA does. The context is filled in place, so a value bound in a dependency
that FastAPI runs in a thread reaches every later line of the request, the access line
included. Outside a request the bind helpers do nothing.

`record_security_event(event, **fields)` writes a `WARNING` line on the `security` logger
with `"security_event": event`. The events in use are `login_failed`, `login_locked`,
`two_factor_failed`, `forbidden`, `rate_limited`, `audit_refused` and `body_decrypt_failed`;
the dashboards count them in Loki. Its fields may be named like the context
(`username="intruder"`, `business_id=...`) and then replace it on that line, as an audit line
written with `extra={"audit": True, "business_id": ..., "actor": ...}` does.

For SIGA, `viewer_location=True` reads the city and country of the CloudFront viewer
headers, and `simulated_location=("Medellín", "CO")` stands in for them locally;
`client_ip()`, `client_city()` and `client_country()` read them back. The client address is
the one `TRUSTED_PROXY_HOPS` proxies saw. `request_context=False` leaves the middleware
out for an app that adds `RequestContextMiddleware` itself, but `app.add_middleware` puts it
inside the tracing middleware, which current OpenTelemetry versions always place outermost;
there the server span starts before the context exists and the trace id matches the
transaction id only when the request brings a `traceparent`. Prefer the default.

### What a log line may say

A scrubber runs on the message, every extra field and the traceback of each line.

- `SecretScrubber`, the default, replaces JWTs with `[token]`, the value of
  `password=`/`clave:` pairs and the fields `password, clave, token, access_token,
  refresh_token, authorization, x-encrypted-key` with `***`, and keeps only the last four
  characters of `document, documento, cedula`.
- `PrivateDataScrubber` does the same and also drops what errors carry: the values of
  database driver errors (keeping the error type, table, column, constraint and SQL state),
  the input of validation errors (keeping the field names), quoted text and numbers of six
  digits or more in exception messages, and `[SQL: ...]`, `[parameters: ...]` and `DETAIL:`
  tails. It is the filter Agenda had in `service_logs.py`; apps that keep personal data in
  their tables use it:

```python
configure_observability(app, settings, scrubber=PrivateDataScrubber())
```

An app with more to hide subclasses either one and overrides `message`, `value` or
`exception`, or passes `filters=[...]`, plain `logging.Filter` objects run on the handler
before each line is written, after the request context is on the record. `PrivateErrorFilter` and `PrivateAddressFilter` are also
available for handlers the kit does not own.

Logging and the request context need no extra; traces need `[observability]`.

## Settings

`PersistenceKitSettings` gathers what most services need: auth, storage,
observability, AWS and job-service settings. Inherit from it and override only
what is yours.

```python
from persistence_kit import Database, PersistenceKitSettings


class Settings(PersistenceKitSettings):
    service_name: str = "my-api"
    key_status_history_database: Database = Database.MONGO
    memory_seed_role_codes: tuple[str, ...] = ("admin", "operator")
```

The factories read that object: `get_identity_provider`, `get_token_verifier`, `get_session_verifier`,
`get_export_storage`, `get_cache`, `get_mail_sender`.

With `STAGE=production` the settings refuse to load, with a `ValueError` that
names the variable, when `CACHE_BACKEND` is `memory` or `AUTH_RATE_LIMIT_ENABLED`
is `false`. A per-process cache lets each replica count login attempts and accept
encrypted envelopes on its own, and every deploy would reset them. `dev` and
`local` start as before.

### Environment variables

`get_repo`, `get_cache` and `transaction(idempotency_key=...)` build their settings the
first time and keep them, so asking for a repository on every request costs nothing.
They are built again only when `REPO_DATABASE`, `CACHE_BACKEND` or `CACHE_NAMESPACE`
changes in the environment.

| Variable | Meaning |
| --- | --- |
| `STAGE` | `local` (default), `dev` or `production`. `production` refuses `CACHE_BACKEND=memory` and `AUTH_RATE_LIMIT_ENABLED=false` |
| `REPO_DATABASE` | `memory`, `mongo`, `postgres`, `sqlite` or `dynamodb`. Default backend for every entity |
| `CACHE_BACKEND` | `memory`, `mongo` or `dynamodb`. Defaults to `memory`, which `production` refuses. With `dynamodb` or `mongo` the auth rate limit is shared by every replica |
| `CACHE_NAMESPACE` | Key prefix, so apps sharing a cache store do not collide |
| `REST_SERVICE_URLS` | JSON map `{"service": "base_url"}` overriding registered REST base URLs |
| `AUTH_RATE_LIMIT_ENABLED` | Turns the auth rate limit and the login lockout on or off. Off by default in `local`, on elsewhere; `production` refuses `false` |
| `AUTH_LOCKOUT_PAIR_ATTEMPTS`, `AUTH_LOCKOUT_USER_ATTEMPTS`, `AUTH_LOCKOUT_CLIENT_ATTEMPTS` | Failed logins before the login lockout blocks a username from one address (5), a username from anywhere (20) and an address (20). `0` turns that scope off |
| `AUTH_LOCKOUT_SECONDS` | How long the login lockout lasts, `900` by default |
| `AUTH_PROVIDER` | `memory` (default), `cognito` or `repository` |
| `IDENTITY_JWT_SECRET`, `IDENTITY_JWT_ISSUER` | Signing secret (at least 32 characters, required by `repository`) and issuer of its tokens |
| `IDENTITY_ACCESS_TTL_SECONDS`, `IDENTITY_REFRESH_TTL_SECONDS` | Life of the access token (`900`) and of the refresh token (`1209600`, 14 days) |
| `IDENTITY_LOCKOUT_ATTEMPTS`, `IDENTITY_LOCKOUT_SECONDS` | Wrong passwords in a row before the account locks (`5`, `0` turns it off) and how long it stays locked (`900`) |
| `IDENTITY_RESET_CODE_DIGITS` | Digits of the mailed reset code, `6` to `10`; `0` (default) sends the long code |
| `IDENTITY_SESSIONS_PER_KIND`, `IDENTITY_SESSION_MAX_SECONDS` | Open sessions allowed per kind of device and how long a session can last however much it is used; `0` (default) turns each one off |
| `IDENTITY_PASSWORD_MIN_LENGTH` | Shortest password accepted, `10` by default |
| `IDENTITY_MAIL_RESET_ENABLED`, `IDENTITY_RESET_CODE_TTL_SECONDS` | Mail the reset code through `MAIL_BACKEND` (`false` by default) and how long it lasts (`900`) |
| `IDENTITY_SECOND_FACTOR_ENABLED`, `IDENTITY_SECOND_FACTOR_SECRET` | Ask for a TOTP code after the password (`false` by default, needs `AUTH_PROVIDER=repository`) and the secret that seals its keys (at least 32 characters) |
| `IDENTITY_SECOND_FACTOR_ISSUER`, `IDENTITY_SECOND_FACTOR_CHALLENGE_SECONDS` | Name shown in the authenticator app and how long a started login waits for the code (`600`) |
| `IDENTITY_TRUSTED_DEVICE_SECONDS`, `IDENTITY_TRUSTED_DEVICE_EXCLUDED_ROLES` | How long a device skips the code (`2592000`, 30 days; `0` turns it off) and the comma-separated roles that never skip it |
| `IDENTITY_SESSION_CACHE_SECONDS` | How long the session verifier trusts that a session is still open before looking again (`5`); `0` looks every time |
| `TRUSTED_PROXY_HOPS` | Proxies in front of the app that append to `X-Forwarded-For`. The auth rate limit counts the address the outermost one saw, so a forged header does not open a new bucket. `1` by default (one load balancer), `2` behind CloudFront and an ALB, `0` with no proxy |
| `MONGO_DSN`, `MONGO_DB` | Mongo connection |
| `POSTGRES_DSN` | Full DSN, if you prefer it to the pieces below |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB` | Postgres connection |
| `POSTGRES_SSL` | Set when the server requires TLS |
| `SQLITE_PATH` | File that holds the SQLite database, required by `sqlite` |
| `DYNAMODB_REGION`, `DYNAMODB_TABLE_PREFIX` | DynamoDB connection |
| `ENCRYPTED_PRIVATE_KEY` | Base64 PEM of the RSA private key that unwraps encrypted payloads |
| `ENCRYPTED_TYPE` | `memory` (default, key generated at startup), `local`, or `kms` for AWS KMS |
| `KMS_KEY_ID` | The KMS key that unwraps the AES key, required by `kms` |
| `SERVICE_NAME`, `SERVICE_VERSION`, `ENVIRONMENT` | Written on every log line and on the traces. `ENVIRONMENT` defaults to `STAGE` |
| `LOG_LEVEL`, `LOG_FORMAT` | `INFO` by default; `json` (default) or `text` |
| `LOG_ACTOR_KEY` | Key of the HMAC that turns a username into the `actor` of the logs. Random per process when empty |
| `OBSERVABILITY_ENABLED` | Turns tracing on or off (`true`) |
| `OTLP_TRACES_ENDPOINT` | OTLP/HTTP endpoint of the traces (`http://tempo:4318/v1/traces`); empty turns tracing off |
| `TRACES_SAMPLE_RATIO` | Share of new traces kept, from `0` to `1` (`1`) |
| `MAIL_BACKEND` | `memory` (default) or `smtp` |
| `MAIL_FROM_ADDRESS`, `MAIL_FROM_NAME` | Default sender. The address is required by `smtp` |
| `MAIL_SMTP_HOST`, `MAIL_SMTP_PORT` | The relay. Port defaults to `587` |
| `MAIL_SMTP_STARTTLS` | Upgrade the connection with STARTTLS. Defaults to `true` |
| `MAIL_SMTP_USERNAME`, `MAIL_SMTP_PASSWORD` | Only for relays that require a login |
| `MAIL_SMTP_TIMEOUT_SECONDS` | Connection and command timeout. Defaults to `30` |

## Wiring it into an application

1. Define your entities as dataclasses.
2. Register them in a `register_defaults()` in your app.
3. Call `set_registry_initializer(register_defaults)` at startup.
4. Resolve repositories with `get_repo(...)`, `get_repo_view(...)` or the FastAPI providers.
5. Use `ConfigRegistry` and `SeederProvider` as bootstrap infrastructure only. What gets registered and seeded stays in your app.

## Trying a change against an app on your machine

This is the everyday loop, and it needs no release, no PR and no TestPyPI. It
assumes the kit and the app sit next to each other:

```
aux programación udea/
├── persistence_kit/          <- this repository
└── api_store_manager_v1/     <- the app that consumes it
```

Install the kit into the app's environment in editable mode, from the app:

```bash
cd api_store_manager_v1
.venv/Scripts/pip install -e ../persistence_kit      # Linux/macOS: .venv/bin/pip
```

From that moment the app imports your working copy. Edit the kit, rerun the app
or its tests, and the change is already there. No reinstall between edits.

To go back to the published version:

```bash
.venv/Scripts/pip uninstall persistence-kit
poetry install
```

Two things that will confuse you if nobody warns you:

- **The reported version lies.** In editable mode `importlib.metadata.version("persistence-kit")`
  keeps returning whatever the old `dist-info` said, even though the code running
  is your source. Trust `persistence_kit.__file__`, not the version string.
- **The app pins an exact version.** `api_store_manager_v1` asks for a pinned
  `persistence-kit` with its extras, so `poetry install` will happily undo your
  editable install. Redo it after any dependency change.

Run the kit's own tests with the app's interpreter, which already has every extra
installed:

```bash
"../api_store_manager_v1/.venv/Scripts/python.exe" -m pytest -q
```

Only when the change has to be tried from a machine that is not yours does it
make sense to publish a preview, which is the next section.

## Adding something to the kit

Every capability here is built the same way. Follow the shape and your module
will look like it was always part of the kit.

**1. Start with the contract.** Declare what the thing does before writing how.
The repository pair uses `ABC`; everything else uses `Protocol`, so an
implementation only has to match the shape, not inherit from anything.

```python
from typing import Protocol


class Mailer(Protocol):
    async def send(self, *, to: str, subject: str, body: str) -> None: ...
```

Everything is `async` and arguments are keyword-only. Both rules exist so callers
read clearly at the call site and so adding a parameter never breaks anyone.

**2. Write two implementations, not one.** A memory one and a real one. The
memory one is not a toy: it is what tests and local development run against, and
having it forces the contract to stay honest. `InMemoryTTLCache` next to the
Mongo cache, `MemorySecurityProvider` next to Cognito, `MemoryRestClient` next to
the httpx one.

**3. Choose between them with a factory driven by settings.** Never with an `if`
scattered around the app. The factory reads an enum from settings, caches with
`lru_cache`, and imports the provider lazily inside the builder so an unused
backend never loads its dependency.

```python
@lru_cache
def get_mailer(settings):
    if settings.mailer_backend is MailerBackend.SES:
        from persistence_kit.mailer.ses import SesMailer   # imported only if used
        return SesMailer(region=settings.aws_region)
    return InMemoryMailer()
```

**4. Give the package its own error hierarchy.** One base exception and specific
subclasses, the way `storage/errors.py` and `restclient/errors.py` do it. Callers
should be able to catch the whole family or one precise case.

**5. Export it lazily.** If it needs an optional dependency, add it to
`_OPTIONAL_EXPORTS` in the root `__init__.py` and declare its extra in
`pyproject.toml`. Someone who imports `persistence_kit` without that extra must
get a message naming the extra, not an `ImportError`. `tests/test_capabilities.py`
enforces this and will fail if you skip it.

**6. Add tests next to the feature.** Async tests carry `@pytest.mark.asyncio`.

**Getting it merged.** `main` is protected, so it goes through a pull request.
Branch off `main`, keep the change to one capability, run the suite, and open the
PR. Anything domain-specific, roles, business rules, product settings, belongs in
the application that consumes the kit, not here.

## Development

From the kit's root, with its own environment:

```bash
poetry lock
poetry install --with dev --all-extras
poetry run pytest -q
```

Current baseline: **1801 tests passing** (version 3.37.1). Async tests use
`pytest-asyncio` in strict mode, so each one carries `@pytest.mark.asyncio`.

`tests/test_cache_mongo.py` runs the Mongo cache against a real server and is
skipped unless `PERSISTENCE_KIT_TEST_MONGO_DSN` points at one, for example a
throwaway `docker run -d --rm -p 127.0.0.1:27047:27017 mongo:7` with
`PERSISTENCE_KIT_TEST_MONGO_DSN=mongodb://127.0.0.1:27047`. Each test uses its
own database and drops it. The same variable turns on the four page-order tests
of `tests/repository/mongo_repo/test_mongo_repo_ordering.py` that walk a real
collection; the rest of that file runs against a fake. It also runs the grouped
sums of `tests/repository/mongo_repo/test_mongo_repo_sums.py` a second time,
through the aggregation pipeline of a real server instead of the fake one.

`tests/test_capabilities.py` guards the lazy-import promise: it fails if merely
importing `persistence_kit` drags in fastapi, pyjwt, boto3 or jinja2, or if importing
`persistence_kit.observability` loads fastapi or the OpenTelemetry SDK.

## Releasing

The normal path, and the only one that produces an official version:

1. Bump `version` in `pyproject.toml` inside the pull request.
2. Merge it to `main`. The branch is protected, so it goes through a pull request.
3. `.github/workflows/publish-pypi.yml` runs on every push to `main`. If there is
   no `vX.Y.Z` tag for the version in `pyproject.toml`, it builds, publishes to
   PyPI through Trusted Publishing once the `pypi` environment is approved, and
   then creates the GitHub Release `vX.Y.Z` on that commit. A merge that keeps the
   version publishes nothing. No tokens stored anywhere.

Publishing a GitHub Release by hand still works: the workflow checks that its tag
points at `main` HEAD and publishes it.

For previews that others need to install before there is a release, use a
`X.Y.Z.devN` version:

- From GitHub: run the `Publish Preview Package` workflow, enter the version, and
  pick `testpypi`. It patches the version inside the CI run only, so no commit.
- From your machine: `bash ./scripts/publish-local.sh 3.9.2.dev1 testpypi`, with a
  TestPyPI token exported as `TWINE_PASSWORD`.

Then, in the consuming project:

```bash
pip install --index-url https://test.pypi.org/simple/ \
            --extra-index-url https://pypi.org/simple persistence-kit==3.9.2.dev1
```

Neither PyPI nor TestPyPI lets you re-upload a version, so bump the `devN` on
every iteration.

## Further reading

- [`docs/repositories_and_relations.md`](docs/repositories_and_relations.md): relations, pivots, and how the view repository populates them.
- [`docs/restclient_and_cache.md`](docs/restclient_and_cache.md): the REST client, its auth strategies, and the cache.
- [`docs/encrypted_payloads.md`](docs/encrypted_payloads.md): the envelope format, the key providers, and what the client has to do.

Author: Andres Felipe Serrano Barrios · [github.com/AndresFSerrano/persistence-kit](https://github.com/AndresFSerrano/persistence-kit)
