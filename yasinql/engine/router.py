from __future__ import annotations

import asyncio
from hashlib import blake2b
from typing import Any, Awaitable, Callable, Sequence, TypeVar

from yasinql.config import YasinConfig
from yasinql.engine.lock import ProcessLock
from yasinql.engine.reader import ReaderPool
from yasinql.engine.shard import ShardEngine

T = TypeVar("T")


def shard_key_to_bytes(shard_key: Any) -> bytes:
    if isinstance(shard_key, bytes):
        return shard_key
    if isinstance(shard_key, int):
        return f"i:{shard_key}".encode("utf-8")
    if isinstance(shard_key, str):
        return f"s:{shard_key}".encode("utf-8")
    return repr(shard_key).encode("utf-8")


class ShardRouter:
    """Deterministic blake2b micro-sharding router and scatter-gather coordinator."""

    def __init__(self, config: YasinConfig) -> None:
        self.config = config
        self._lock = ProcessLock(config.data_path)
        self._reader_pool = ReaderPool(config)
        self.shards: tuple[ShardEngine, ...] = tuple(
            ShardEngine(
                config,
                shard_name=f"shard_{idx:03d}.db",
                reader_pool=self._reader_pool,
                owns_lock=False,
            )
            for idx in range(config.num_shards)
        )
        self._started = False

    def shard_index(self, shard_key: Any) -> int:
        n = len(self.shards)
        if n == 1:
            return 0
        if isinstance(shard_key, int) and not isinstance(shard_key, bool):
            x = (shard_key ^ 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
            x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
            x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
            return (x ^ (x >> 31)) % n
        digest = blake2b(shard_key_to_bytes(shard_key), digest_size=8).digest()
        return int.from_bytes(digest, "little") % n

    def shard_for(self, shard_key: Any) -> ShardEngine:
        return self.shards[self.shard_index(shard_key)]

    async def start(self) -> None:
        if self._started:
            return
        self._lock.acquire()
        started_shards: list[ShardEngine] = []
        try:
            for shard in self.shards:
                await shard.start()
                started_shards.append(shard)
            self._started = True
        except Exception:
            for shard in started_shards:
                shard.stop_accepting()
            for shard in started_shards:
                await shard.drain_writer(timeout=5.0)
            self._reader_pool.shutdown()
            self._lock.release()
            raise

    async def shutdown(self, timeout: float = 10.0) -> None:
        if not self._started:
            return
        for shard in self.shards:
            shard.stop_accepting()
        try:
            # Close READONLY handles first so WriterActor wal_checkpoint(TRUNCATE)
            # never encounters an open reader snapshot lock.
            await asyncio.to_thread(self._reader_pool.shutdown)
            await asyncio.gather(
                *(shard.drain_writer(timeout=timeout) for shard in self.shards)
            )
        finally:
            self._started = False
            self._lock.release()

    async def scatter_gather(
        self,
        fn: Callable[[ShardEngine], Awaitable[T]],
        *,
        timeout: float | None = None,
    ) -> list[T]:
        t = timeout if timeout is not None else self.config.scatter_gather_timeout_s
        coro = asyncio.gather(*(fn(shard) for shard in self.shards))
        return list(await asyncio.wait_for(coro, timeout=t))
