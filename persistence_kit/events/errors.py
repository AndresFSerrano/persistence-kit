class EventsError(Exception):
    """Base exception for the events capability."""


class EventsConfigError(EventsError):
    """Raised when the events backend is not configured correctly."""


class EventsCutError(EventsError):
    """The subscription ended: whoever listens subscribes again and reads everything again."""
