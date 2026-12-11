from __future__ import annotations

from typing import ClassVar

import pytest

from yasinql import BaseModel, YasinConfig, YasinQL
from yasinql.engine.cache import SieveCache


class Item(BaseModel):
    __table__: ClassVar[str] = "items"
    __pk__: ClassVar[str] = "id"
    __shard_key__: ClassVar[str] = "tenant"

    id: int
    tenant: str
    name: str
    qty: int = 0


def test_sieve_cache_eviction_and_visited_bit() -> None:
    cache: SieveCache[str, int] = SieveCache(capacity=3)
    cache.put("a", 1)
    cache.put("b", 2)
    cache.put("c", 3)

    # Touch "a" so its visited bit becomes True; "b" should be evicted first
    assert cache.get("a") == 1
    cache.put("d", 4)

    assert cache.get("a") == 1
    assert cache.get("b") is None
    assert cache.get("c") == 3
    assert cache.get("d") == 4

    assert cache.delete("c") is True
    assert cache.delete("missing") is False
    assert cache.get("c") is None

    stats = cache.stats()
    assert stats.capacity == 3
    assert stats.size == 2
    assert stats.hits == 4
    assert stats.misses == 2


@pytest.mark.asyncio
async def test_repository_l1_cache_hit_and_invalidation(tmp_path) -> None:
    cfg = YasinConfig(data_dir=tmp_path, num_shards=2, l1_cache_size=128)
    db = YasinQL(cfg, models=[Item])
    await db.startup()
    try:
        repo = db.repo(Item)
        await repo.insert(Item(id=1, tenant="t1", name="alpha", qty=10))

        # First get: already populated by write-through insert -> hit
        got1 = await repo.get(1, shard_key="t1")
        assert got1 is not None and got1.name == "alpha"
        stats = repo.cache_stats()
        assert stats is not None
        assert stats.misses == 0
        assert stats.hits == 1

        # Second get (even via a fresh db.repo(Item) call): hit
        got2 = await db.repo(Item).get(1, shard_key="t1")
        assert got2 is not None and got2.name == "alpha"
        stats = repo.cache_stats()
        assert stats is not None and stats.hits == 2

        # update_fields invalidates cache
        await repo.update_fields(1, {"name": "beta", "qty": 20}, shard_key="t1")
        got3 = await repo.get(1, shard_key="t1")
        assert got3 is not None and got3.name == "beta" and got3.qty == 20
        stats = repo.cache_stats()
        assert stats is not None and stats.misses == 1

        # upsert invalidates cache
        await repo.upsert(Item(id=1, tenant="t1", name="gamma", qty=30))
        got4 = await repo.get(1, shard_key="t1")
        assert got4 is not None and got4.name == "gamma" and got4.qty == 30

        # delete invalidates cache
        await repo.delete(1, shard_key="t1")
        assert await repo.get(1, shard_key="t1") is None
    finally:
        await db.shutdown()


@pytest.mark.asyncio
async def test_repository_l1_cache_disabled(tmp_path) -> None:
    cfg = YasinConfig(data_dir=tmp_path, num_shards=1, l1_cache_size=0)
    db = YasinQL(cfg, models=[Item])
    await db.startup()
    try:
        repo = db.repo(Item)
        assert repo.cache_stats() is None
        await repo.insert(Item(id=1, tenant="t1", name="alpha", qty=1))
        got = await repo.get(1, shard_key="t1")
        assert got is not None and got.name == "alpha"
    finally:
        await db.shutdown()
