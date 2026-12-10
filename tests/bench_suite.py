from __future__ import annotations

import asyncio
import os
import sqlite3
import tempfile
import time
from typing import ClassVar

import aiosqlite
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from yasinql import BaseModel, YasinConfig, YasinQL


class BenchItem(BaseModel):
    __table__: ClassVar[str] = "items"
    __pk__: ClassVar[str] = "id"
    __shard_key__: ClassVar[str] = "id"

    id: int
    val: str


async def bench_sqlite3_thread(db_path: str, n: int, conc: int) -> float:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, val TEXT)")
    conn.commit()
    lock = asyncio.Lock()
    sem = asyncio.Semaphore(conc)

    async def one(i: int) -> None:
        async with sem:
            async with lock:
                await asyncio.to_thread(
                    lambda: (
                        conn.execute("INSERT INTO items (id, val) VALUES (?, ?)", (i, f"v{i}")),
                        conn.commit(),
                    )
                )

    t0 = time.perf_counter()
    await asyncio.gather(*(one(i) for i in range(1, n + 1)))
    dt = time.perf_counter() - t0
    conn.close()
    return n / dt


async def bench_aiosqlite(db_path: str, n: int, conc: int) -> float:
    async with aiosqlite.connect(db_path) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA synchronous=NORMAL;")
        await db.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, val TEXT)")
        await db.commit()
        sem = asyncio.Semaphore(conc)

        async def one(i: int) -> None:
            async with sem:
                await db.execute("INSERT INTO items (id, val) VALUES (?, ?)", (i, f"v{i}"))
                await db.commit()

        t0 = time.perf_counter()
        await asyncio.gather(*(one(i) for i in range(1, n + 1)))
        return n / (time.perf_counter() - t0)


async def bench_sqlalchemy(db_path: str, n: int, conc: int) -> float:
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.execute(text("PRAGMA journal_mode=WAL;"))
        await conn.execute(text("PRAGMA synchronous=NORMAL;"))
        await conn.execute(text("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, val TEXT)"))

    sem = asyncio.Semaphore(conc)

    async def one(i: int) -> None:
        async with sem:
            async with engine.begin() as conn:
                await conn.execute(
                    text("INSERT INTO items (id, val) VALUES (:id, :val)"),
                    {"id": i, "val": f"v{i}"},
                )

    t0 = time.perf_counter()
    await asyncio.gather(*(one(i) for i in range(1, n + 1)))
    dt = time.perf_counter() - t0
    await engine.dispose()
    return n / dt


async def bench_yasinql(data_dir: str, mig_dir: str, shards: int, n: int, conc: int) -> tuple[float, float]:
    cfg = YasinConfig(data_dir=data_dir, num_shards=shards)
    app = YasinQL(cfg, models=[BenchItem], migrations_dir=mig_dir)
    await app.startup()
    repo = app.repo(BenchItem)
    sem = asyncio.Semaphore(conc)

    async def one_w(i: int) -> None:
        async with sem:
            await repo.insert(BenchItem(id=i, val=f"v{i}"))

    t0 = time.perf_counter()
    await asyncio.gather(*(one_w(i) for i in range(1, n + 1)))
    write_ops = n / (time.perf_counter() - t0)

    async def one_r(i: int) -> None:
        async with sem:
            await repo.get(i, shard_key=i)

    t1 = time.perf_counter()
    await asyncio.gather(*(one_r((i % n) + 1) for i in range(n)))
    read_ops = n / (time.perf_counter() - t1)

    await app.shutdown()
    return write_ops, read_ops


async def main() -> None:
    for conc in (50, 200):
        n_slow = 400
        n_fast = 2000
        with tempfile.TemporaryDirectory() as tmp:
            mig_dir = os.path.join(tmp, "mig")
            os.makedirs(mig_dir, exist_ok=True)
            with open(os.path.join(mig_dir, "001_init.sql"), "w") as f:
                f.write("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, val TEXT);")

            s3 = await bench_sqlite3_thread(os.path.join(tmp, "s3.db"), n_slow, conc)
            aio = await bench_aiosqlite(os.path.join(tmp, "aio.db"), n_slow, conc)
            sa = await bench_sqlalchemy(os.path.join(tmp, "sa.db"), n_slow, conc)
            y1_w, _ = await bench_yasinql(os.path.join(tmp, "y1"), mig_dir, 1, n_fast, conc)
            y8_w, y8_r = await bench_yasinql(os.path.join(tmp, "y8"), mig_dir, 8, n_fast, conc)

        print(
            f"[conc={conc}] write: sqlite3={s3:,.0f} | aiosqlite={aio:,.0f} | "
            f"sqlalchemy={sa:,.0f} | yasinql(1)={y1_w:,.0f} | yasinql(8)={y8_w:,.0f} ops/s "
            f"| read(8)={y8_r:,.0f} ops/s"
        )


if __name__ == "__main__":
    asyncio.run(main())
