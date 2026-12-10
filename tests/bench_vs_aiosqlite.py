import asyncio
from pathlib import Path
import random
import tempfile
import time

import aiosqlite

from yasinql import BaseModel, YasinConfig, YasinQL


class BenchRow(BaseModel):
    __table__ = "bench_rows"
    __pk__ = "id"
    __shard_key__ = "tenant_id"

    id: int
    tenant_id: int
    payload: str


async def bench_aiosqlite_write(concurrency: int, total_ops: int) -> float:
    with tempfile.TemporaryDirectory() as td:
        db_path = Path(td) / "aiosqlite.db"
        async with aiosqlite.connect(db_path) as db:
            await db.execute("PRAGMA journal_mode = WAL")
            await db.execute("PRAGMA synchronous = NORMAL")
            await db.execute(
                "CREATE TABLE bench_rows (id INTEGER PRIMARY KEY, tenant_id INTEGER, payload TEXT)"
            )
            await db.commit()

        sem = asyncio.Semaphore(concurrency)

        async def worker(i: int) -> None:
            async with sem:
                async with aiosqlite.connect(db_path) as conn:
                    await conn.execute("PRAGMA busy_timeout = 5000")
                    await conn.execute(
                        "INSERT INTO bench_rows(id, tenant_id, payload) VALUES (?, ?, ?)",
                        (i, i % 16, "payload_data"),
                    )
                    await conn.commit()

        t0 = time.perf_counter()
        await asyncio.gather(*(worker(i) for i in range(total_ops)))
        return total_ops / (time.perf_counter() - t0)


async def bench_yasinql_write(num_shards: int, concurrency: int, total_ops: int) -> float:
    with tempfile.TemporaryDirectory() as td:
        cfg = YasinConfig(
            data_dir=td,
            num_shards=num_shards,
            durability="balanced",
            linger_ms=1.5,
            max_batch_size=512,
        )
        db = YasinQL(cfg, models=[BenchRow])
        await db.startup()
        try:
            repo = db.repo(BenchRow)
            sem = asyncio.Semaphore(concurrency)

            async def worker(i: int) -> None:
                async with sem:
                    await repo.insert(
                        BenchRow(id=i, tenant_id=i % 64, payload="payload_data")
                    )

            t0 = time.perf_counter()
            await asyncio.gather(*(worker(i) for i in range(total_ops)))
            return total_ops / (time.perf_counter() - t0)
        finally:
            await db.shutdown(timeout=10.0)


async def bench_yasinql_mixed(
    num_shards: int, concurrency: int, total_ops: int, seed_rows: int = 1000
) -> tuple[float, float]:
    with tempfile.TemporaryDirectory() as td:
        cfg = YasinConfig(
            data_dir=td,
            num_shards=num_shards,
            durability="balanced",
            linger_ms=1.0,
            max_batch_size=512,
        )
        db = YasinQL(cfg, models=[BenchRow])
        await db.startup()
        try:
            repo = db.repo(BenchRow)
            await repo.insert_many(
                [
                    BenchRow(id=i, tenant_id=i % 64, payload="seed")
                    for i in range(seed_rows)
                ]
            )

            sem = asyncio.Semaphore(concurrency)

            async def read_worker(i: int) -> None:
                pk = i % seed_rows
                async with sem:
                    await repo.get(pk, shard_key=pk % 64)

            t0 = time.perf_counter()
            await asyncio.gather(*(read_worker(i) for i in range(total_ops)))
            read_ops = total_ops / (time.perf_counter() - t0)

            rng = random.Random(42)

            async def mixed_worker(i: int) -> None:
                async with sem:
                    if rng.random() < 0.8:
                        pk = i % seed_rows
                        await repo.get(pk, shard_key=pk % 64)
                    else:
                        new_id = seed_rows + i
                        await repo.insert(
                            BenchRow(id=new_id, tenant_id=new_id % 64, payload="mix")
                        )

            t1 = time.perf_counter()
            await asyncio.gather(*(mixed_worker(i) for i in range(total_ops)))
            mixed_ops = total_ops / (time.perf_counter() - t1)
            return read_ops, mixed_ops
        finally:
            await db.shutdown(timeout=10.0)


async def main() -> None:
    total_ops = 2000
    for conc in (50, 200):
        aio_w = await bench_aiosqlite_write(conc, total_ops)
        y1_w = await bench_yasinql_write(1, conc, total_ops)
        y8_w = await bench_yasinql_write(8, conc, total_ops)
        y8_r, y8_m = await bench_yasinql_mixed(8, conc, total_ops)
        print(
            f"[concurrency={conc}] "
            f"write: aiosqlite={aio_w:,.0f} | yasinql(1)={y1_w:,.0f} | yasinql(8)={y8_w:,.0f} ops/s | "
            f"yasinql(8) read={y8_r:,.0f} | mixed(80/20)={y8_m:,.0f} ops/s"
        )


if __name__ == "__main__":
    asyncio.run(main())
