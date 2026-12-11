class PgBatonError(Exception):
    """Base class for pgbaton's own errors."""


class NotInTransaction(PgBatonError):
    """A write-side call was made on an autocommit connection outside a transaction block.

    emit() and claim() only mean anything when they commit or roll back together with the
    caller's own change. On an autocommit connection each would commit on its own.
    """


class IdempotencyKeyReused(PgBatonError):
    """The key was already used for a request with a different fingerprint.

    That's a client bug, so it's an error rather than a silent replay of the wrong thing.
    """

    def __init__(self, scope: str, key: str) -> None:
        super().__init__(
            f"idempotency key {key!r} (scope {scope!r}) was already used for a different request"
        )
        self.scope = scope
        self.key = key


class ClaimAlreadyCompleted(PgBatonError):
    """complete() was called on a replayed claim, or twice on the same claim."""


class PermanentFailure(Exception):
    """Raise from an outbox handler to fail the message now, without further retries."""


class SchemaNotInstalled(PgBatonError):
    """pgbaton's tables are missing or older than this version of the library."""
