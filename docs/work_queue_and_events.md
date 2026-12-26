# Work queue and events

Two pieces that know nothing about your application. The queue keeps a job and
attends it apart, without choking: it opens more slots while work waits, closes
them when the destination suffers and never lets one group take them all. The
events tell other processes, and other services, that something changed.

| Piece | Contract | Get it with |
| --- | --- | --- |
| Queue | `WorkQueue` | `get_work_queue(settings)` |
| Worker | `QueueWorker` | `build_queue_worker(handlers, settings)` |
| Events | `Events` | `get_events(settings)` |

A *group* is whoever shares the turns: a tenant, a customer, an account. It is a
`UUID` and it is optional; without it everything belongs to `NO_GROUP`.

## Add a topic to the queue

1. Write the handler. It gets a `TakenJob` and returns `None` or a `JobDone`.
2. Give it to the worker: `build_queue_worker({"send_receipt": send_receipt}, settings)`.
3. Put jobs. Inside `transaction()` the job comes in only if the block commits.

```python
from persistence_kit.work_queue import TakenJob, get_work_queue


async def send_receipt(job: TakenJob) -> None:
    order = await orders.get(UUID(job.payload))
    if job.marks:
        return await check_it_left(order)
    await get_work_queue(settings).mark(job)
    await mailer.send(order)


async with transaction():
    await orders.add(order)
    await get_work_queue(settings).put(
        "send_receipt",
        key=str(order.customer_id),
        payload=str(order.id),
        dedup_id=str(order.id),
        group_id=order.shop_id,
    )
```

What the handler raises decides what comes next:

| Result | Effect |
| --- | --- |
| It ends | The job is deleted |
| `JobDone(strained=True)` | Deleted, and fewer slots: the destination is loaded |
| `JobDone(after=...)` | Deleted, and then it runs that, without holding the key |
| `JobRefusedError` | It has no remedy: failed, without another attempt |
| `JobBusyError` | The destination is busy: tried again, counts the attempt, fewer slots |
| `JobPostponedError` | The destination is down: tried again without spending attempts, for up to 24 hours |
| Any other error | Tried again, each time later, up to `QUEUE_ATTEMPTS` |

## Tell and hear an event

```python
get_events(settings).publish("order", str(order.id), order.shop_id)
```

An event says what changed, never how it is now: whoever gets it reads again. Do
not put texts, names or phones in it, and keep the reference short: Postgres
takes less than 8000 bytes for each event. `publish` never raises and, inside
`transaction()`, it tells only if the block commits.

For anything else that has to wait for the commit there is `after_commit(name, action)`,
next to `transaction` in `persistence_kit.repository`.

In the same service:

```python
subscription = get_events(settings).subscribe(("order",))
try:
    while True:
        event = await subscription.next(15)      # None when nothing happened
except EventsCutError:
    ...                                          # subscribe and read everything again
```

To offer them to another service, a route behind your own key (extra `api`):

```python
@router.get("/internal/v1/events")
async def stream_events_ep() -> Response:
    return EventStream(get_events(settings).subscribe(("order",)))
```

And to hear them there (extra `restclient`, or `httpx2` if you already use it):

```python
source = build_service_events(
    "http://market.local",
    ("order",),
    on_event=refresh_one,        # async, gets a ChangeEvent
    on_ready=refresh_everything, # async, on every connection
    headers={"X-Service-Key": key},
)
source.start()
...
await source.aclose()
```

The source connects again by itself, waiting from 1 to 30 seconds. A handler that
raises also makes it connect again, so nothing is lost in silence. Handlers run
one at a time: a slow one delays the rest.

## Attend inside or apart

`QUEUE_WORKER=inside` attends in the same service. Your code reads the setting:

```python
@asynccontextmanager
async def lifespan(app):
    async def open_tables() -> None:
        await open_work_queue(settings)

    await run_startup_bootstrap(settings, logger, open_tables)
    events = get_events(settings)
    events.start()
    before_exit(events.cut)
    inside = settings.queue_worker is QueueWorkerPlace.INSIDE
    worker = build_queue_worker(HANDLERS, settings) if inside else None
    if worker is not None:
        worker.start()
    yield
    if worker is not None:
        await worker.stop()
    await events.aclose()
```

`before_exit(events.cut)` ends the open streams when the process is asked to
stop; without it the web server waits for them until it is killed.

With `QUEUE_WORKER=outside` the service only keeps the jobs and one or many
processes attend them, over the same Postgres:

```python
async def main() -> None:
    await run_startup_bootstrap(settings, logger, open_tables)
    await run_worker(build_queue_worker(HANDLERS, settings), get_events(settings))
```

`run_worker` ends in order on SIGTERM: it takes nothing else, waits up to
`QUEUE_STOP_SECONDS` and gives back what is left. The grace time of the container
has to be longer. With `outside` and no process apart, the jobs just wait.

## What it guarantees

- Jobs with the same `key` run in the order they arrived and one at a time,
  whoever attends them. Different keys run at once.
- A `dedup_id` that is already in the queue does not come in again.
- A job is held with a lease (`QUEUE_HELD_SECONDS`) renewed while it runs. If the
  process dies, another one takes the job, and the dead one cannot change it.
- `mark(job)` counts a step before it is done; `job.marks` tells the next attempt.
- A group takes at most `QUEUE_GROUP_SHARE` of the slots of a process, and the one
  with fewest jobs running goes first.
- Several events of the same thing within 200 ms are one. A listener that is too
  slow, or a lost connection, is cut, so it knows it has to read again.

## What it does not

- **Exactly once.** A handler can run twice for the same job. Use `mark` or make it
  safe to repeat.
- **Remember finished jobs.** They are deleted, so a `dedup_id` that comes back
  after its job ended comes in again.
- **Overtake inside a key.** `priority` chooses between keys. A job with a future
  `run_after`, or one waiting for another attempt, holds the next ones of its key.
- **Keep events.** What is told while nobody listens is lost. They are a hint to
  read again, not a log. If the job must happen, put it in the queue.
- **Order between machines beyond their clocks.** The order of arrival is the clock
  of the process that put the job.
- **MongoDB or DynamoDB.** The queue needs transactions: Postgres, SQLite or memory.
  Only Postgres serves several processes.

## Settings

Fields of `PersistenceKitSettings`. None of them does anything until you ask for a
queue or for events.

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUEUE_BACKEND` | `repository` | Where the jobs live: tables of `REPO_DATABASE` |
| `QUEUE_WORKER` | `inside` | Where they are attended; `outside` needs Postgres |
| `QUEUE_MIN_SLOTS`, `QUEUE_MAX_SLOTS` | `4`, `20` | Jobs at once in each process |
| `QUEUE_GROUP_SHARE` | `0.8` | Part of the slots for a single group |
| `QUEUE_SLOW_SECONDS` | `25` | Average from which the destination counts as slow |
| `QUEUE_ROUND_SECONDS` | `2` | Backup look at the table, besides the events |
| `QUEUE_HELD_SECONDS` | `60` | Life of the lease |
| `QUEUE_ATTEMPTS` | `5` | Attempts before it stays failed |
| `QUEUE_STOP_SECONDS` | `8` | Wait when stopping |
| `QUEUE_FAILED_DAYS` | `7` | How long the failed ones are kept |
| `QUEUE_STATE_SECONDS` | `60` | How often to write `queue_state`; pass it to `watch_queue` |
| `QUEUE_SEALING_SECRET`, `QUEUE_SEALING_KEYS` | empty | Seal what the jobs carry (extra `encrypted`). Or pass your own `sealer=SecretSealer(...)` |
| `QUEUE_GROUP_FIELD` | `group_id` | Column of the group, for a `queue_jobs` table that already calls it something else |
| `EVENTS_BACKEND` | from `REPO_DATABASE` | `memory` or `postgres` (`LISTEN`/`NOTIFY`) |
| `EVENTS_CHANNEL` | `service_events` | Channel of `NOTIFY`, for services that share one database |

Every process of a queue needs the same sealing secret: the ids of the jobs and
the leases come from it. Change it only with the queue empty; to rotate, use
`QUEUE_SEALING_KEYS`. Without a secret the ids are plain digests of `key` and
`dedup_id`, so do not use a phone or an email there.

The tables are `queue_jobs`, `queue_beats` and `work_claims`. They are registered
the first time you ask for the queue; if you compare your schema with migrations,
call `register_queue_entities(group_field)` in your `register_defaults()`.

## When to add a process

`queue_state(queue, topics)` and the log line `queue_state` of `watch_queue` give
`waiting`, `running`, `failed`, `oldest_seconds`, `served_last_minute`, `slots` and
`workers` for each topic. You need another process when `oldest_seconds` grows with
the slots at their maximum.

## Another queue behind the same contract

The worker only knows the `WorkQueue` protocol. To add a backend, implement it,
add its value to `QueueBackend` and build it in `get_work_queue` with a lazy
import. Whoever writes it has to say what happens with the promises the store does
not give by itself: a job that comes in with the transaction, the fair share
between groups and `mark`.

## Running its tests

The tests run over memory and SQLite, and also over Postgres when
`PERSISTENCE_KIT_TEST_POSTGRES_DSN` points at a server where they can create
databases, for example a throwaway container:

```bash
docker run -d --rm --name kit-queue -e POSTGRES_PASSWORD=throwaway -p 127.0.0.1:55432:5432 postgres:17-alpine
PERSISTENCE_KIT_TEST_POSTGRES_DSN=postgresql+asyncpg://postgres:throwaway@127.0.0.1:55432/postgres
```
