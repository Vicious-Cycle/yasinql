from __future__ import annotations

import asyncio
import re
from typing import Any, AsyncIterator, Generic, Sequence, TypeVar

from yasinql.engine.cache import CacheStats, SieveCache
from yasinql.engine.router import ShardRouter
from yasinql.exceptions import SchemaError
from yasinql.framework.compiler import CompiledModel
from yasinql.framework.model import BaseModel

T = TypeVar("T", bound=BaseModel)


_FORBIDDEN_WHERE_RE = re.compile(
    r"(;|--|/\*|\*/|\b(?:UNION|ATTACH|DETACH|PRAGMA|DROP|ALTER|CREATE|REPLACE|VACUUM|INSERT|UPDATE|DELETE)\b)",
    re.IGNORECASE,
)


def _validate_where_sql(where_sql: str) -> str:
    stripped = where_sql.strip()
    if not stripped:
        raise SchemaError("where_sql cannot be empty; pass '1=1' for unfiltered queries.")
    if _FORBIDDEN_WHERE_RE.search(stripped):
        raise SchemaError("Forbidden SQL token or keyword in where_sql.")
    return stripped


def _validate_limit(limit: int, name: str = "limit") -> int:
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError(f"{name} must be a positive integer.")
    return limit


class Repository(Generic[T]):
    """Typed, zero-reflection CRUD repository over a CompiledModel."""

    def __init__(
        self,
        compiled: CompiledModel[T],
        router: ShardRouter,
        cache: SieveCache[tuple[int, Any], T] | None = None,
    ) -> None:
        self._model = compiled
        self._router = router
        self._allowed_cols = frozenset(compiled.columns)
        self._col_serializers = (
            dict(zip(compiled.columns, compiled.serializers))
            if compiled.serializers
            else {}
        )
        self._cache = cache

    def cache_stats(self) -> CacheStats | None:
        """Return L1 cache statistics, or None if L1 caching is disabled."""
        return self._cache.stats() if self._cache is not None else None

    def _invalidate(self, shard_idx: int, pk: Any) -> None:
        if self._cache is not None and pk is not None:
            self._cache.delete((shard_idx, pk))

    async def insert(self, item: T) -> int:
        """Insert a single model instance into its routed shard.

        Populates the L1 SIEVE cache when `pk` is a positive integer.

        Args:
            item: Model instance to insert.

        Returns:
            Inserted SQLite `rowid` / primary key.

        Raises:
            QueueFullError: If the shard write queue is full.
        """
        idx = self._router.shard_index(self._model.shard_key_of(item))
        pk = getattr(item, self._model.pk, None)
        params = self._model.extract_params(item)
        if isinstance(pk, int) and not isinstance(pk, bool) and pk > 0:
            epoch = self._cache.epoch if self._cache is not None else 0
            try:
                await self._router.shards[idx].execute(self._model.insert_sql, params)
            except BaseException:
                self._invalidate(idx, pk)
                raise
            if self._cache is not None:
                self._cache.put_if_current((idx, pk), item, epoch)
            return pk
        try:
            return await self._router.shards[idx].insert(self._model.insert_sql, params)
        finally:
            self._invalidate(idx, pk)

    async def insert_many(self, items: Sequence[T]) -> int:
        """Insert multiple model instances in parallel across their target shards.

        Args:
            items: Sequence of model instances.

        Returns:
            Total number of inserted rows.
        """
        if not items:
            return 0
        grouped: dict[int, list[tuple[Any, ...]]] = {}
        to_invalidate: list[tuple[int, Any]] = []
        for item in items:
            idx = self._router.shard_index(self._model.shard_key_of(item))
            to_invalidate.append((idx, getattr(item, self._model.pk, None)))
            grouped.setdefault(idx, []).append(self._model.extract_params(item))

        try:
            counts = await asyncio.gather(
                *(
                    self._router.shards[idx].executemany(self._model.insert_sql, batch)
                    for idx, batch in grouped.items()
                )
            )
            return sum(counts)
        finally:
            for idx, pk in to_invalidate:
                self._invalidate(idx, pk)

    async def upsert(self, item: T) -> int:
        """Insert or update a model instance on conflict and invalidate its L1 cache entry."""
        idx = self._router.shard_index(self._model.shard_key_of(item))
        pk = getattr(item, self._model.pk, None)
        try:
            return await self._router.shards[idx].insert(
                self._model.upsert_sql, self._model.extract_params(item)
            )
        finally:
            self._invalidate(idx, pk)

    async def update_fields(
        self,
        pk: Any,
        fields: dict[str, Any],
        *,
        shard_key: Any,
    ) -> int:
        """Safely update specific columns by primary key without overwriting the whole row."""
        if not fields:
            raise ValueError("fields dictionary cannot be empty.")

        assignments: list[str] = []
        values: list[Any] = []
        for col, val in fields.items():
            if col not in self._allowed_cols:
                raise SchemaError(
                    f"Unknown column {col!r} on model {self._model.model_cls.__name__}."
                )
            if col == self._model.pk or col == self._model.shard_key:
                raise SchemaError(
                    f"Cannot mutate primary key or shard key column {col!r} via update_fields."
                )
            assignments.append(f'"{col}" = ?')
            ser = self._col_serializers.get(col)
            values.append(ser(val) if ser is not None else val)

        values.append(pk)
        sql = (
            f'UPDATE "{self._model.table}" '
            f'SET {", ".join(assignments)} WHERE "{self._model.pk}" = ?'
        )
        idx = self._router.shard_index(shard_key)
        try:
            return await self._router.shards[idx].execute(sql, tuple(values))
        finally:
            self._invalidate(idx, pk)

    async def get(self, pk: Any, *, shard_key: Any) -> T | None:
        """Fetch a single model instance by primary key from its shard (using L1 cache if enabled).

        Args:
            pk: Primary key value.
            shard_key: Routing key for the target shard.

        Returns:
            Decoded model instance, or `None` if not found.
        """
        idx = self._router.shard_index(shard_key)
        epoch = 0
        if self._cache is not None:
            cached = self._cache.get((idx, pk))
            if cached is not None:
                return cached
            epoch = self._cache.epoch
        row = await self._router.shards[idx].fetch_one(self._model.select_by_pk_sql, (pk,))
        if row is None:
            return None
        obj = self._model.hydrate(row)
        if self._cache is not None:
            self._cache.put_if_current((idx, pk), obj, epoch)
        return obj

    async def delete(self, pk: Any, *, shard_key: Any) -> int:
        """Delete a row by primary key from its shard and invalidate its L1 cache entry."""
        idx = self._router.shard_index(shard_key)
        try:
            return await self._router.shards[idx].execute(self._model.delete_by_pk_sql, (pk,))
        finally:
            self._invalidate(idx, pk)

    async def count(
        self,
        where_sql: str = "1=1",
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
    ) -> int:
        clause = _validate_where_sql(where_sql)
        sql = f'SELECT COUNT(*) FROM "{self._model.table}" WHERE {clause}'
        row = await self._router.shard_for(shard_key).fetch_one(sql, params)
        return int(row[0]) if row is not None else 0

    async def count_all(
        self,
        where_sql: str = "1=1",
        params: Sequence[Any] | dict[str, Any] = (),
    ) -> int:
        clause = _validate_where_sql(where_sql)
        sql = f'SELECT COUNT(*) FROM "{self._model.table}" WHERE {clause}'
        rows = await self._router.scatter_gather(lambda shard: shard.fetch_one(sql, params))
        return sum(int(r[0]) for r in rows if r is not None)

    async def find(
        self,
        where_sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
        limit: int = 100,
    ) -> list[T]:
        safe_limit = _validate_limit(limit, "limit")
        clause = _validate_where_sql(where_sql)
        sql = (
            f'SELECT {self._model.select_cols_sql} FROM "{self._model.table}" '
            f"WHERE {clause} LIMIT {safe_limit}"
        )
        shard = self._router.shard_for(shard_key)
        rows = await shard.fetch_all(sql, params)
        return [self._model.hydrate(r) for r in rows]

    async def find_all(
        self,
        where_sql: str = "1=1",
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        limit_per_shard: int = 100,
    ) -> list[T]:
        safe_limit = _validate_limit(limit_per_shard, "limit_per_shard")
        clause = _validate_where_sql(where_sql)
        sql = (
            f'SELECT {self._model.select_cols_sql} FROM "{self._model.table}" '
            f"WHERE {clause} LIMIT {safe_limit}"
        )
        per_shard = await self._router.scatter_gather(
            lambda shard: shard.fetch_all(sql, params)
        )
        results: list[T] = []
        for rows in per_shard:
            for r in rows:
                results.append(self._model.hydrate(r))
        return results

    async def stream(
        self,
        where_sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
        chunk_size: int = 500,
    ) -> AsyncIterator[T]:
        clause = _validate_where_sql(where_sql)
        sql = (
            f'SELECT {self._model.select_cols_sql} FROM "{self._model.table}" '
            f"WHERE {clause}"
        )
        shard = self._router.shard_for(shard_key)
        async for row in shard.stream(sql, params, chunk_size=chunk_size):
            yield self._model.hydrate(row)
