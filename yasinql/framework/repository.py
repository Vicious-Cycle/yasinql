from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator, Generic, Sequence, TypeVar

from yasinql.engine.router import ShardRouter
from yasinql.exceptions import SchemaError
from yasinql.framework.compiler import CompiledModel
from yasinql.framework.model import BaseModel

T = TypeVar("T", bound=BaseModel)


def _validate_where_sql(where_sql: str) -> str:
    stripped = where_sql.strip()
    if not stripped:
        raise SchemaError("where_sql cannot be empty; pass '1=1' for unfiltered queries.")
    if ";" in stripped:
        raise SchemaError("Semicolons are not permitted in where_sql.")
    return stripped


def _validate_limit(limit: int, name: str = "limit") -> int:
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError(f"{name} must be a positive integer.")
    return limit


class Repository(Generic[T]):
    """Typed, zero-reflection CRUD repository over a CompiledModel."""

    def __init__(self, compiled: CompiledModel[T], router: ShardRouter) -> None:
        self._model = compiled
        self._router = router
        self._allowed_cols = frozenset(compiled.columns)

    async def insert(self, item: T) -> int:
        shard = self._router.shard_for(self._model.shard_key_of(item))
        return await shard.insert(
            self._model.insert_sql, self._model.extract_params(item)
        )

    async def insert_many(self, items: Sequence[T]) -> int:
        if not items:
            return 0
        grouped: dict[int, list[tuple[Any, ...]]] = {}
        for item in items:
            idx = self._router.shard_index(self._model.shard_key_of(item))
            grouped.setdefault(idx, []).append(self._model.extract_params(item))

        counts = await asyncio.gather(
            *(
                self._router.shards[idx].executemany(self._model.insert_sql, batch)
                for idx, batch in grouped.items()
            )
        )
        return sum(counts)

    async def upsert(self, item: T) -> int:
        shard = self._router.shard_for(self._model.shard_key_of(item))
        return await shard.insert(
            self._model.upsert_sql, self._model.extract_params(item)
        )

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
            values.append(val)

        values.append(pk)
        sql = (
            f'UPDATE "{self._model.table}" '
            f'SET {", ".join(assignments)} WHERE "{self._model.pk}" = ?'
        )
        shard = self._router.shard_for(shard_key)
        return await shard.execute(sql, tuple(values))

    async def get(self, pk: Any, *, shard_key: Any) -> T | None:
        shard = self._router.shard_for(shard_key)
        row = await shard.fetch_one(self._model.select_by_pk_sql, (pk,))
        if row is None:
            return None
        return self._model.hydrate(row)

    async def delete(self, pk: Any, *, shard_key: Any) -> int:
        shard = self._router.shard_for(shard_key)
        return await shard.execute(self._model.delete_by_pk_sql, (pk,))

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
