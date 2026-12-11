class YasinError(Exception):
    """Base exception for all yasinql errors."""


class ConfigError(YasinError, ValueError):
    """Raised when YasinConfig contains invalid or unsafe parameters."""


class ProcessLockError(YasinError):
    """Raised when another writer process already holds the data_dir lock."""


class QueueFullError(YasinError):
    """Raised when the WriterActor queue reaches max_queue_size (backpressure)."""


class ShutdownError(YasinError):
    """Raised when an operation is submitted after shutdown has started."""


class FatalStorageError(YasinError):
    """Raised on unrecoverable SQLite I/O, disk-full, or corruption errors."""


class SchemaError(YasinError, ValueError):
    """Raised when a BaseModel definition or SQL identifier is invalid."""


class MigrationChecksumError(YasinError):
    """Raised when an already-applied migration file was modified on disk."""


class CrossShardTransactionError(YasinError):
    """Raised when a cross-shard transaction fails and compensation also fails."""

    def __init__(
        self,
        message: str,
        *,
        cause: Exception,
        compensation_errors: list[Exception] | None = None,
    ) -> None:
        super().__init__(message)
        self.cause = cause
        self.compensation_errors = compensation_errors or []
