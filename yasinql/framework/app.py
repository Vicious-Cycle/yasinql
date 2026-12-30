from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Sequence, TypeVar

import apsw

from yasinql.config import YasinConfig
from yasinql.engine.cache import SieveCache
from yasinql.engine.router import CrossShardStep, ShardRouter
from yasinql.engine.writer import SyncTx
from yasinql.exceptions import ShutdownError
from yasinql.framework.compiler import CompiledModel, QueryCompiler
from yasinql.framework.migrator import Migrator
from yasinql.framework.model import BaseModel
from yasinql.framework.repository import Repository
from yasinql.telemetry.metrics import collect_metrics

T = TypeVar("T", bound=BaseModel)


class YasinQL:
    """High-level application entry point for YasinQL (Engine + Framework)."""

    def __init__(
        self,
        config: YasinConfig,
        *,
        models: Sequence[type[BaseModel]] = (),
        migrations_dir: str | Path | None = None,
    ) -> None:
        self.config = config
        self._router = ShardRouter(config)
        self._compiled: dict[type[BaseModel], CompiledModel[Any]] = {
            m: QueryCompiler.compile(m, num_shards=config.num_shards)
            for m in models
        }
        self._migrator = Migrator(migrations_dir) if migrations_dir is not None else None
        self._repos: dict[type[BaseModel], Repository[Any]] = {}
        self._started = False

    def repo(self, model_cls: type[T]) -> Repository[T]:
        """Return the `Repository` bound to a registered `BaseModel` class.

        Args:
            model_cls: Model subclass previously passed to `YasinQL(models=[...])`.

        Returns:
            Cached or newly created `Repository[T]` instance.

        Raises:
            KeyError: If `model_cls` was not registered in `YasinQL`.
        """
        existing = self._repos.get(model_cls)
        if existing is not None:
            return existing
        compiled = self._compiled.get(model_cls)
        if compiled is None:
            raise KeyError(
                f"Model {model_cls.__name__} was not registered in YasinQL(models=[...])."
            )
        cache = (
            SieveCache(self.config.l1_cache_size)
            if self.config.l1_cache_size > 0
            else None
        )
        repository = Repository(compiled, self._router, cache=cache)
        self._repos[model_cls] = repository
        return repository

    async def startup(self) -> None:
        """Start all shard writers/readers, apply migrations, and create model tables."""
        if self._started:
            return
        await self._router.start()
        try:
            if self._migrator is not None:
                await self._migrator.apply_all(self._router)

            for compiled in self._compiled.values():
                await self._router.scatter_gather(
                    lambda shard, sql=compiled.create_table_sql: shard.execute(sql)
                )
                for idx_sql in compiled.create_index_sqls:
                    await self._router.scatter_gather(
                        lambda shard, sql=idx_sql: shard.execute(sql)
                    )
            self._started = True
        except Exception:
            await self._router.shutdown(timeout=5.0)
            raise

    async def shutdown(self, timeout: float = 10.0) -> None:
        """Drain pending writes, checkpoint WAL, and close all shard connections.

        Args:
            timeout: Maximum seconds to wait for writer queues to drain.
        """
        if not self._started:
            return
        try:
            await self._router.shutdown(timeout=timeout)
        finally:
            self._started = False

    async def run_tx(self, *, shard_key: Any, fn: Callable[[SyncTx], Any]) -> Any:
        """Execute a synchronous transaction callback on the shard for `shard_key`.

        Args:
            shard_key: Routing key determining which shard executes the transaction.
            fn: Callable receiving a `SyncTx` helper inside `BEGIN IMMEDIATE`.

        Returns:
            The value returned by `fn`.
        """
        try:
            return await self._router.shard_for(shard_key).run_tx(fn)
        finally:
            self.invalidate_cache(shard_key=shard_key)

    async def cross_shard_query(
        self,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_ids: Sequence[int] | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a read-only SQL query (e.g. JOIN) across multiple shards."""
        return await self._router.cross_shard_query(sql, params, shard_ids=shard_ids)

    async def cross_shard_transaction(
        self,
        steps: Sequence[CrossShardStep],
    ) -> list[Any]:
        """Execute a multi-shard Saga transaction with automatic reverse compensation."""
        try:
            return await self._router.cross_shard_transaction(steps)
        finally:
            for step in steps:
                self.invalidate_cache(shard_key=step.shard_key)

    def invalidate_cache(
        self,
        *,
        shard_key: Any | None = None,
        pk: Any | None = None,
        model: type[BaseModel] | None = None,
    ) -> None:
        """Invalidate L1 cache entries by `shard_key`, `pk`, both, or clear all (optionally scoped to `model`)."""
        if model is not None:
            repo = self._repos.get(model)
            targets: tuple[Repository[Any], ...] = (repo,) if repo is not None else ()
        else:
            targets = tuple(self._repos.values())
        for repo in targets:
            cache = repo._cache
            if cache is None:
                continue
            if shard_key is None and pk is None:
                cache.clear()
            elif shard_key is not None and pk is not None:
                idx = self._router.shard_index(shard_key)
                cache.delete((idx, pk))
            elif shard_key is not None:
                idx = self._router.shard_index(shard_key)
                cache.invalidate_where(
                    lambda k: isinstance(k, tuple) and len(k) == 2 and k[0] == idx
                )
            else:
                cache.invalidate_where(
                    lambda k: isinstance(k, tuple) and len(k) == 2 and k[1] == pk
                )

    async def fetch_one(
        self,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
    ) -> tuple[Any, ...] | None:
        """Fetch a single raw row from the shard for `shard_key`."""
        return await self._router.shard_for(shard_key).fetch_one(sql, params)

    async def fetch_all(
        self,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
    ) -> list[tuple[Any, ...]]:
        """Fetch all matching raw rows from the shard for `shard_key`."""
        return await self._router.shard_for(shard_key).fetch_all(sql, params)

    async def stream(
        self,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
        chunk_size: int = 500,
    ) -> AsyncIterator[tuple[Any, ...]]:
        """Stream raw rows in chunks from the shard for `shard_key`."""
        shard = self._router.shard_for(shard_key)
        async for row in shard.stream(sql, params, chunk_size=chunk_size):
            yield row

    async def metrics(self) -> dict[str, Any]:
        """Collect per-shard queue, batching, and reader pool telemetry."""
        return collect_metrics(self._router)

    async def integrity_check(self) -> dict[str, str]:
        """Run `PRAGMA integrity_check` across all shards and return `{shard_name: result}`."""
        results = await self._router.scatter_gather(
            lambda shard: shard.fetch_one("PRAGMA integrity_check")
        )
        return {
            shard.shard_name: (str(res[0]) if res else "unknown")
            for shard, res in zip(self._router.shards, results)
        }

    async def backup(self, dest_dir: str | Path) -> list[Path]:
        """Create a consistent online snapshot of all shards using APSW's backup API."""
        if not self._started:
            raise ShutdownError("YasinQL is not running; call await db.startup() before backup().")
        dest = Path(dest_dir).resolve()
        if dest == self.config.data_path.resolve():
            raise ValueError("Backup destination cannot be the active data_dir.")
        dest.mkdir(parents=True, exist_ok=True)

        def _backup_all() -> list[Path]:
            written: list[Path] = []
            for shard in self._router.shards:
                target_path = (dest / shard.shard_name).resolve()
                if target_path.parent != dest:
                    raise ValueError(f"Unsafe backup target path: {target_path}")
                src_conn = apsw.Connection(
                    str(shard.db_path),
                    flags=apsw.SQLITE_OPEN_READONLY,
                )
                dst_conn = apsw.Connection(
                    str(target_path),
                    flags=apsw.SQLITE_OPEN_READWRITE | apsw.SQLITE_OPEN_CREATE,
                )
                try:
                    with dst_conn.backup("main", src_conn, "main") as b:
                        while not b.done:
                            b.step(256)
                finally:
                    dst_conn.close()
                    src_conn.close()
                written.append(target_path)
            return written

        return await asyncio.to_thread(_backup_all)
