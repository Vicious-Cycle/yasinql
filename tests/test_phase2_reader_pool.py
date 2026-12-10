import asyncio
from pathlib import Path
import apsw
import pytest

from yasinql import ShardEngine, YasinConfig


@pytest.mark.asyncio
async def test_read_your_own_writes_1000_coroutines(tmp_path: Path) -> None:
    engine = ShardEngine(
        YasinConfig(data_dir=tmp_path, num_shards=1, linger_ms=1.0, reader_pool_size=4)
    )
    await engine.start()
    try:
        await engine.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")

        async def worker(i: int) -> None:
            await engine.insert("INSERT INTO kv(k, v) VALUES (?, ?)", (i, f"val_{i}"))
            row = await engine.fetch_one("SELECT v FROM kv WHERE k = ?", (i,))
            assert row == (f"val_{i}",)

        await asyncio.gather(*(worker(i) for i in range(1000)))
    finally:
        await engine.shutdown(timeout=10.0)


@pytest.mark.asyncio
async def test_reader_pool_enforces_query_only(tmp_path: Path) -> None:
    engine = ShardEngine(YasinConfig(data_dir=tmp_path, num_shards=1))
    await engine.start()
    try:
        await engine.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        with pytest.raises(apsw.ReadOnlyError):
            await engine.fetch_all("INSERT INTO t(id) VALUES (1)")
    finally:
        await engine.shutdown(timeout=5.0)


@pytest.mark.asyncio
async def test_reader_stream_chunked_and_early_break(tmp_path: Path) -> None:
    engine = ShardEngine(YasinConfig(data_dir=tmp_path, num_shards=1))
    await engine.start()
    try:
        await engine.execute("CREATE TABLE nums (n INTEGER PRIMARY KEY)")
        await engine.executemany(
            "INSERT INTO nums(n) VALUES (?)", [(i,) for i in range(1200)]
        )

        collected = []
        async for row in engine.stream("SELECT n FROM nums ORDER BY n", chunk_size=100):
            collected.append(row[0])
            if len(collected) == 250:
                break
        assert collected == list(range(250))
    finally:
        await engine.shutdown(timeout=5.0)
