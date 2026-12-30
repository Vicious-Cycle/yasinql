from __future__ import annotations

import asyncio
import re
from typing import Any, AsyncIterator, Generic, Sequence, TypeVar

from yasinql.engine.cache import CacheStats, SieveCache
from yasinql.engine.router import ShardRouter
from yasinql.exceptions import SchemaError
from yasinql.framework.compiler import CompiledModel
from yasinql.framework.expr import Expr, OrderBy, and_
from yasinql.framework.model import BaseModel

T = TypeVar("T", bound=BaseModel)

_UNSET: Any = object()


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

    def _resolve_shard_key(self, shard_key: Any, pk: Any) -> Any:
        if shard_key is _UNSET:
            if self._model.shard_key == self._model.pk:
                return pk
            raise ValueError(
                f"shard_key is required for {self._model.model_cls.__name__} because "
                f"__shard_key__ ({self._model.shard_key!r}) != __pk__ ({self._model.pk!r})."
            )
        return shard_key

    def _compile_where(
        self,
        where: str | Expr,
        params: Sequence[Any] | dict[str, Any],
    ) -> tuple[str, Sequence[Any] | dict[str, Any]]:
        if isinstance(where, Expr):
            if params:
                raise ValueError("Cannot pass params when using an Expr filter.")
            unknown = where.columns - self._allowed_cols
            if unknown:
                bad = sorted(unknown)
                raise SchemaError(
                    f"Unknown column(s) {bad!r} on model {self._model.model_cls.__name__}."
                )
            return where.to_sql(self._col_serializers)
        if not isinstance(where, str):
            raise TypeError(f"Expected str or Expr filter, got {type(where).__name__}.")
        return _validate_where_sql(where), params

    def _compile_order_by(
        self,
        order_by: OrderBy | Sequence[OrderBy] | None,
    ) -> str:
        if order_by is None:
            return ""
        items = (order_by,) if isinstance(order_by, OrderBy) else tuple(order_by)
        if not items:
            return ""
        parts: list[str] = []
        for ob in items:
            if not isinstance(ob, OrderBy):
                raise TypeError(f"Expected OrderBy, got {type(ob).__name__}.")
            if ob.column not in self._allowed_cols:
                raise SchemaError(
                    f"Unknown order_by column {ob.column!r} on model "
                    f"{self._model.model_cls.__name__}."
                )
            parts.append(ob.to_sql())
        return f" ORDER BY {', '.join(parts)}"

    async def update_fields(
        self,
        pk: Any,
        fields: dict[str, Any],
        *,
        shard_key: Any = _UNSET,
    ) -> int:
        """Safely update specific columns by primary key without overwriting the whole row."""
        if not fields:
            raise ValueError("fields dictionary cannot be empty.")

        resolved_sk = self._resolve_shard_key(shard_key, pk)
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
        idx = self._router.shard_index(resolved_sk)
        try:
            return await self._router.shards[idx].execute(sql, tuple(values))
        finally:
            self._invalidate(idx, pk)

    async def get(self, pk: Any, *, shard_key: Any = _UNSET) -> T | None:
        """Fetch a single model instance by primary key from its shard (using L1 cache if enabled).

        Args:
            pk: Primary key value.
            shard_key: Routing key for the target shard (optional when `__shard_key__ == __pk__`).

        Returns:
            Decoded model instance, or `None` if not found.
        """
        resolved_sk = self._resolve_shard_key(shard_key, pk)
        idx = self._router.shard_index(resolved_sk)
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

    async def delete(self, pk: Any, *, shard_key: Any = _UNSET) -> int:
        """Delete a row by primary key from its shard and invalidate its L1 cache entry."""
        resolved_sk = self._resolve_shard_key(shard_key, pk)
        idx = self._router.shard_index(resolved_sk)
        try:
            return await self._router.shards[idx].execute(self._model.delete_by_pk_sql, (pk,))
        finally:
            self._invalidate(idx, pk)

    async def count(
        self,
        where_sql: str | Expr = "1=1",
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
    ) -> int:
        clause, bound = self._compile_where(where_sql, params)
        sql = f'SELECT COUNT(*) FROM "{self._model.table}" WHERE {clause}'
        row = await self._router.shard_for(shard_key).fetch_one(sql, bound)
        return int(row[0]) if row is not None else 0

    async def count_all(
        self,
        where_sql: str | Expr = "1=1",
        params: Sequence[Any] | dict[str, Any] = (),
    ) -> int:
        clause, bound = self._compile_where(where_sql, params)
        sql = f'SELECT COUNT(*) FROM "{self._model.table}" WHERE {clause}'
        rows = await self._router.scatter_gather(lambda shard: shard.fetch_one(sql, bound))
        return sum(int(r[0]) for r in rows if r is not None)

    async def find(
        self,
        where_sql: str | Expr,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
        limit: int = 100,
        order_by: OrderBy | Sequence[OrderBy] | None = None,
    ) -> list[T]:
        safe_limit = _validate_limit(limit, "limit")
        clause, bound = self._compile_where(where_sql, params)
        order_sql = self._compile_order_by(order_by)
        sql = (
            f'SELECT {self._model.select_cols_sql} FROM "{self._model.table}" '
            f"WHERE {clause}{order_sql} LIMIT {safe_limit}"
        )
        shard = self._router.shard_for(shard_key)
        rows = await shard.fetch_all(sql, bound)
        return [self._model.hydrate(r) for r in rows]

    async def find_all(
        self,
        where_sql: str | Expr = "1=1",
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        limit_per_shard: int = 100,
        order_by: OrderBy | Sequence[OrderBy] | None = None,
    ) -> list[T]:
        safe_limit = _validate_limit(limit_per_shard, "limit_per_shard")
        clause, bound = self._compile_where(where_sql, params)
        order_sql = self._compile_order_by(order_by)
        sql = (
            f'SELECT {self._model.select_cols_sql} FROM "{self._model.table}" '
            f"WHERE {clause}{order_sql} LIMIT {safe_limit}"
        )
        per_shard = await self._router.scatter_gather(
            lambda shard: shard.fetch_all(sql, bound)
        )
        results: list[T] = []
        for rows in per_shard:
            for r in rows:
                results.append(self._model.hydrate(r))
        return results

    async def select(
        self,
        *filters: Expr,
        shard_key: Any,
        limit: int = 100,
        order_by: OrderBy | Sequence[OrderBy] | None = None,
    ) -> list[T]:
        """Query a single shard using one or more typed `Expr` filters (AND-ed together)."""
        where: str | Expr = and_(*filters) if filters else "1=1"
        return await self.find(where, shard_key=shard_key, limit=limit, order_by=order_by)

    async def select_all(
        self,
        *filters: Expr,
        limit_per_shard: int = 100,
        order_by: OrderBy | Sequence[OrderBy] | None = None,
    ) -> list[T]:
        """Scatter-gather query across all shards using typed `Expr` filters (AND-ed together)."""
        where: str | Expr = and_(*filters) if filters else "1=1"
        return await self.find_all(
            where, limit_per_shard=limit_per_shard, order_by=order_by
        )

    async def stream(
        self,
        where_sql: str | Expr,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        shard_key: Any,
        chunk_size: int = 500,
        order_by: OrderBy | Sequence[OrderBy] | None = None,
    ) -> AsyncIterator[T]:
        clause, bound = self._compile_where(where_sql, params)
        order_sql = self._compile_order_by(order_by)
        sql = (
            f'SELECT {self._model.select_cols_sql} FROM "{self._model.table}" '
            f"WHERE {clause}{order_sql}"
        )
        shard = self._router.shard_for(shard_key)
        async for row in shard.stream(sql, bound, chunk_size=chunk_size):
            yield self._model.hydrate(row)
