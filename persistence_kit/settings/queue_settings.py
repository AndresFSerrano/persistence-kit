from enum import Enum


class QueueBackend(str, Enum):
    REPOSITORY = "repository"


class QueueWorkerPlace(str, Enum):
    INSIDE = "inside"
    OUTSIDE = "outside"


class EventsBackend(str, Enum):
    MEMORY = "memory"
    POSTGRES = "postgres"
