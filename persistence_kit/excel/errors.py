class TableReadError(ValueError):
    """Raised when a table cannot be read: damaged, protected with a password or of another format."""


class TableTooLargeError(TableReadError):
    """Raised when a table has more rows, columns, text or uncompressed bytes than allowed."""
