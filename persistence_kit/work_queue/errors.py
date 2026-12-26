class QueueError(Exception):
    """Base exception for the work queue capability."""


class QueueConfigError(QueueError):
    """Raised when the queue is not configured correctly."""


class JobLostError(QueueError):
    """Another worker owns the job now: whoever gets this stops without touching it."""


class JobRefusedError(QueueError):
    """It has no remedy: the job goes to the failed ones without another attempt."""


class JobBusyError(QueueError):
    """The destination answered slowly, 429 or 5xx: it is tried again and the worker opens fewer slots."""


class JobPostponedError(JobBusyError):
    """The destination does not answer at all: it waits without spending an attempt."""
