class PermanentError(Exception):
    """The same message cannot succeed without manual intervention."""


class RetryableError(Exception):
    """A later attempt may succeed."""


class BusyError(Exception):
    """A different worker still owns the processing lease."""
