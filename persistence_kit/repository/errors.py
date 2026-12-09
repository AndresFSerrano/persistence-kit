class TransactionError(Exception):
    pass


class TransactionRequiredError(TransactionError):
    pass


class TransactionNotSupportedError(TransactionError):
    pass


class RepeatedActionError(TransactionError):
    def __init__(self, key: str) -> None:
        super().__init__(f"The action '{key}' was already done.")
        self.key = key


class QueryError(ValueError):
    pass


class UnknownFieldError(QueryError):
    def __init__(self, field: str, entity: str) -> None:
        super().__init__(f"Field '{field}' is not an attribute of {entity}.")
        self.field = field


class NonNumericFieldError(QueryError):
    def __init__(self, field: str, entity: str) -> None:
        super().__init__(f"Field '{field}' of {entity} is not an int or a float, so it cannot be summed.")
        self.field = field
