from dataclasses import dataclass, field
import os
from pathlib import Path
from typing import Literal

from yasinql.exceptions import ConfigError

DurabilityProfile = Literal["strict", "balanced", "turbo"]

_DURABILITY_MAP: dict[str, str] = {
    "strict": "FULL",
    "balanced": "NORMAL",
    "turbo": "OFF",
}


def _default_shards() -> int:
    return max(1, os.cpu_count() or 4)


def _default_reader_pool() -> int:
    return min(32, max(4, (os.cpu_count() or 4) * 2))


@dataclass(frozen=True, slots=True)
class YasinConfig:
    data_dir: str | Path
    num_shards: int = field(default_factory=_default_shards)
    durability: DurabilityProfile = "balanced"
    linger_ms: float = 1.5
    max_batch_size: int = 512
    max_queue_size: int = 10_000
    reader_pool_size: int = field(default_factory=_default_reader_pool)
    writer_cache_kb: int = 65_536
    reader_cache_kb: int = 32_768
    mmap_size_bytes: int = 1_073_741_824
    statement_cache_size: int = 512
    busy_timeout_ms: int = 5_000
    wal_soft_limit_mb: int = 64
    wal_hard_limit_mb: int = 256
    checkpoint_check_interval_batches: int = 32
    scatter_gather_timeout_s: float = 10.0
    l1_cache_size: int = 10_000

    def __post_init__(self) -> None:
        if self.durability not in _DURABILITY_MAP:
            raise ConfigError(
                f"Unsupported durability profile {self.durability!r}; "
                f"expected one of {tuple(_DURABILITY_MAP)}."
            )
        if self.num_shards < 1:
            raise ConfigError("num_shards must be >= 1.")
        if self.linger_ms < 0:
            raise ConfigError("linger_ms must be >= 0.")
        if self.max_batch_size < 1:
            raise ConfigError("max_batch_size must be >= 1.")
        if self.max_queue_size < 1:
            raise ConfigError("max_queue_size must be >= 1.")
        if self.reader_pool_size < 1:
            raise ConfigError("reader_pool_size must be >= 1.")
        if self.writer_cache_kb < 1:
            raise ConfigError("writer_cache_kb must be >= 1.")
        if self.reader_cache_kb < 1:
            raise ConfigError("reader_cache_kb must be >= 1.")
        if self.mmap_size_bytes < 0:
            raise ConfigError("mmap_size_bytes must be >= 0.")
        if self.statement_cache_size < 0:
            raise ConfigError("statement_cache_size must be >= 0.")
        if self.busy_timeout_ms < 0:
            raise ConfigError("busy_timeout_ms must be >= 0.")
        if self.wal_soft_limit_mb < 1:
            raise ConfigError("wal_soft_limit_mb must be >= 1.")
        if self.wal_hard_limit_mb < self.wal_soft_limit_mb:
            raise ConfigError("wal_hard_limit_mb must be >= wal_soft_limit_mb.")
        if self.checkpoint_check_interval_batches < 1:
            raise ConfigError("checkpoint_check_interval_batches must be >= 1.")
        if self.scatter_gather_timeout_s <= 0:
            raise ConfigError("scatter_gather_timeout_s must be > 0.")
        if self.l1_cache_size < 0:
            raise ConfigError("l1_cache_size must be >= 0.")

    @property
    def data_path(self) -> Path:
        return Path(self.data_dir)

    @property
    def synchronous_pragma(self) -> str:
        return _DURABILITY_MAP[self.durability]
