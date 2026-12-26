from dataclasses import dataclass, field, fields, make_dataclass
from enum import Enum
from functools import lru_cache
from uuid import UUID

from persistence_kit.repository_factory.registry.entity_registry import ENTITY_CONFIG, register_entity
from persistence_kit.utils.identifiers import ordered_id

JOB_KEY = "queue_job"
BEAT_KEY = "queue_beat"
CLAIM_KEY = "work_claim"
QUEUE_ENTITY_KEYS = (JOB_KEY, BEAT_KEY, CLAIM_KEY)
JOBS_TABLE = "queue_jobs"
BEATS_TABLE = "queue_beats"
CLAIMS_TABLE = "work_claims"
GROUP_FIELD = "group_id"


class JobStatus(str, Enum):
    WAITING = "waiting"
    TAKEN = "taken"
    FAILED = "failed"


@dataclass(slots=True)
class QueueJob:
    topic: str
    key_id: UUID
    group_id: UUID
    payload: str
    place: str
    arrival: str
    created_at: str
    run_after: str
    status: JobStatus = JobStatus.WAITING
    attempts: int = 0
    failures: int = 0
    marks: int = 0
    held_until: str | None = None
    error: str | None = None
    id: UUID = field(default_factory=ordered_id)


@dataclass(slots=True)
class QueueBeat:
    """The last sign of life of a worker for one topic: how many slots it has and what it served in a minute."""

    id: UUID
    topic: str
    slots: int
    served: int
    seen_at: str


@dataclass(slots=True)
class WorkClaim:
    """Who holds a name and until when."""

    id: UUID
    kind: str
    holder: str | None = None
    expires_at: str | None = None


@lru_cache
def queue_job_entity(group_field: str = GROUP_FIELD) -> type:
    """``QueueJob`` with another name for the column of the group, for a table that already has one."""
    if group_field == GROUP_FIELD:
        return QueueJob
    columns = [
        (
            group_field if found.name == GROUP_FIELD else found.name,
            found.type,
            field(default=found.default, default_factory=found.default_factory),
        )
        for found in fields(QueueJob)
    ]
    return make_dataclass(QueueJob.__name__, columns, slots=True)


def register_queue_entities(group_field: str = GROUP_FIELD) -> None:
    """Registers the tables of the queue; an entity the application already registered under a key is kept."""
    group = group_field.removesuffix("_id")
    indexes = {
        f"by_status_{group}_place": ["topic", "status", group_field, "place"],
        "by_status_place": ["topic", "status", "place"],
        "by_status_arrival": ["topic", "status", "arrival"],
        "by_key_arrival": ["topic", "key_id", "arrival"],
    }
    found = {
        JOB_KEY: {"entity": queue_job_entity(group_field), "collection": JOBS_TABLE, "indexes": indexes},
        BEAT_KEY: {"entity": QueueBeat, "collection": BEATS_TABLE},
        CLAIM_KEY: {"entity": WorkClaim, "collection": CLAIMS_TABLE},
    }
    for key, config in found.items():
        if key not in ENTITY_CONFIG:
            register_entity(key, config)
