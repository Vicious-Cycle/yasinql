from __future__ import annotations

import asyncio
from dataclasses import asdict
from typing import Any, AsyncIterator, Callable, Sequence

from yasinql.config import YasinConfig
from yasinql.engine.lock import ProcessLock
from yasinql.engine.reader import ReaderPool
from yasinql.engine.writer import SyncTx, WriteOp, WriterActor
from yasinql.exceptions import ShutdownError


class ShardEngine:
    """Single-shard lifecycle, write actor, and read pool coordinator."""

    def __init__(
        self,
        config: YasinConfig,
        shard_name: str = "shard_000.db",
        *,
        reader_pool: ReaderPool | None = None,
        owns_lock: bool = True,
    ) -> None:
        self.config = config
        self.shard_name = shard_name
        self.db_path = config.data_path / shard_name
        self._owns_lock = owns_lock
        self._lock = ProcessLock(config.data_path) if owns_lock else None
        self._owns_reader_pool = reader_pool is None
        self._reader_pool = reader_pool
        self._writer = WriterActor(self.db_path, config)
        self._started = False

    async def start(self) -> None:
        if self._started:
            return
        if self._lock is not None:
            self._lock.acquire()
        try:
            self.config.data_path.mkdir(parents=True, exist_ok=True)
            if self._reader_pool is None:
                self._reader_pool = ReaderPool(self.config)
            self._writer.start()
            self._started = True
        except Exception:
            if self._owns_reader_pool and self._reader_pool is not None:
                self._reader_pool.shutdown()
                self._reader_pool = None
            if self._lock is not None:
                self._lock.release()
            raise

    def stop_accepting(self) -> None:
        self._writer.stop_accepting()

    async def drain_writer(self, timeout: float = 10.0) -> None:
        if not self._started:
            return
        await asyncio.to_thread(self._writer.shutdown, timeout)
        self._started = False
        if self._lock is not None:
            self._lock.release()

    async def shutdown(self, timeout: float = 10.0) -> None:
        if not self._started:
            return
        self._writer.stop_accepting()
        try:
            if self._owns_reader_pool and self._reader_pool is not None:
                await asyncio.to_thread(self._reader_pool.shutdown)
                self._reader_pool = None
            await asyncio.to_thread(self._writer.shutdown, timeout)
        finally:
            self._started = False
            if self._lock is not None:
                self._lock.release()

    async def insert(
        self, sql: str, params: Sequence[Any] | dict[str, Any] = ()
    ) -> int:
        return await self._submit("insert", sql, params)

    async def execute(
        self, sql: str, params: Sequence[Any] | dict[str, Any] = ()
    ) -> int:
        return await self._submit("execute", sql, params)

    async def executemany(
        self, sql: str, seq_of_params: Sequence[Sequence[Any] | dict[str, Any]]
    ) -> int:
        return await self._submit("executemany", sql, seq_of_params)

    async def run_tx(self, fn: Callable[[SyncTx], Any]) -> Any:
        return await self._submit("tx", fn, None)

    async def fetch_one(
        self, sql: str, params: Sequence[Any] | dict[str, Any] = ()
    ) -> tuple[Any, ...] | None:
        if not self._started or self._reader_pool is None:
            raise ShutdownError("ShardEngine is not running.")
        return await self._reader_pool.fetch_one(self.db_path, sql, params)

    async def fetch_all(
        self, sql: str, params: Sequence[Any] | dict[str, Any] = ()
    ) -> list[tuple[Any, ...]]:
        if not self._started or self._reader_pool is None:
            raise ShutdownError("ShardEngine is not running.")
        return await self._reader_pool.fetch_all(self.db_path, sql, params)

    async def stream(
        self,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        chunk_size: int = 500,
    ) -> AsyncIterator[tuple[Any, ...]]:
        if not self._started or self._reader_pool is None:
            raise ShutdownError("ShardEngine is not running.")
        async for row in self._reader_pool.stream(
            self.db_path, sql, params, chunk_size=chunk_size
        ):
            yield row

    def metrics(self) -> dict[str, Any]:
        data = asdict(self._writer.metrics_snapshot())
        data["shard"] = self.shard_name
        data["reader_inflight"] = (
            self._reader_pool.inflight if self._reader_pool is not None else 0
        )
        return data

    async def _submit(self, kind: str, sql_or_fn: Any, params: Any) -> Any:
        if not self._started:
            raise ShutdownError("ShardEngine is not running; call await engine.start() first.")
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        op = WriteOp(
            kind=kind,
            sql_or_fn=sql_or_fn,
            params=params,
            future=fut,
            loop=loop,
        )
        self._writer.submit(op)
        return await fut
