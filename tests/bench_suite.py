from __future__ import annotations

import asyncio
import random
import sqlite3
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar

import aiosqlite
import apsw
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from yasinql import BaseModel, YasinConfig, YasinQL

PRAGMAS = (
    "PRAGMA journal_mode = WAL;",
    "PRAGMA synchronous = NORMAL;",
    "PRAGMA busy_timeout = 5000;",
)
CREATE_SQL = (
    "CREATE TABLE IF NOT EXISTS items ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, "
    "val TEXT NOT NULL)"
)


class BenchItem(BaseModel):
    __table__: ClassVar[str] = "items"
    __shard_key__: ClassVar[str] = "id"

    val: str
    id: int | None = None


@dataclass
class BenchResult:
    scenario: str
    engine: str
    ops: int
    elapsed_s: float
    ops_per_s: float
    p50_ms: float
    p99_ms: float
    errors: int


def _percentile(sorted_ms: list[float], p: float) -> float:
    if not sorted_ms:
        return 0.0
    idx = min(int(len(sorted_ms) * p), len(sorted_ms) - 1)
    return sorted_ms[idx]


def _summarize(
    scenario: str, engine: str, latencies_ms: list[float], elapsed_s: float, errors: int
) -> BenchResult:
    latencies_ms.sort()
    ops = len(latencies_ms)
    return BenchResult(
        scenario=scenario,
        engine=engine,
        ops=ops,
        elapsed_s=elapsed_s,
        ops_per_s=ops / elapsed_s if elapsed_s > 0 else 0.0,
        p50_ms=_percentile(latencies_ms, 0.50),
        p99_ms=_percentile(latencies_ms, 0.99),
        errors=errors,
    )


def _apply_pragmas_sync(conn: Any) -> None:
    for p in PRAGMAS:
        conn.execute(p)
    conn.execute(CREATE_SQL)


async def _apply_pragmas_async(conn: Any) -> None:
    for p in PRAGMAS:
        await conn.execute(p)
    await conn.execute(CREATE_SQL)


# ---------------------------------------------------------------------------
# 1. Concurrent Writes (Apples-to-Apples: shared open connection + same PRAGMAs)
# ---------------------------------------------------------------------------
async def bench_sqlite3_writes(db_path: Path, conc: int, total_ops: int) -> BenchResult:
    conn = sqlite3.connect(str(db_path), check_same_thread=False)
    _apply_pragmas_sync(conn)
    lock = threading.Lock()
    latencies: list[float] = []
    errors = 0

    def _one(i: int) -> float:
        t0 = time.perf_counter()
        with lock:
            conn.execute("INSERT INTO items (id, val) VALUES (?, ?)", (i, f"v{i}"))
            conn.commit()
        return (time.perf_counter() - t0) * 1000.0

    sem = asyncio.Semaphore(conc)

    async def _worker(i: int) -> None:
        nonlocal errors
        async with sem:
            try:
                latencies.append(await asyncio.to_thread(_one, i))
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(i) for i in range(1, total_ops + 1)))
    elapsed = time.perf_counter() - t_start
    conn.close()
    return _summarize(f"Write (conc={conc})", "sqlite3 (shared)", latencies, elapsed, errors)


async def bench_apsw_raw_writes(db_path: Path, conc: int, total_ops: int) -> BenchResult:
    conn = apsw.Connection(str(db_path))
    _apply_pragmas_sync(conn)
    lock = threading.Lock()
    latencies: list[float] = []
    errors = 0

    def _one(i: int) -> float:
        t0 = time.perf_counter()
        with lock:
            conn.execute("INSERT INTO items (id, val) VALUES (?, ?)", (i, f"v{i}"))
        return (time.perf_counter() - t0) * 1000.0

    sem = asyncio.Semaphore(conc)

    async def _worker(i: int) -> None:
        nonlocal errors
        async with sem:
            try:
                latencies.append(await asyncio.to_thread(_one, i))
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(i) for i in range(1, total_ops + 1)))
    elapsed = time.perf_counter() - t_start
    conn.close()
    return _summarize(f"Write (conc={conc})", "apsw (raw)", latencies, elapsed, errors)


async def bench_aiosqlite_writes(db_path: Path, conc: int, total_ops: int) -> BenchResult:
    conn = await aiosqlite.connect(str(db_path))
    await _apply_pragmas_async(conn)
    await conn.commit()
    lock = asyncio.Lock()
    latencies: list[float] = []
    errors = 0
    sem = asyncio.Semaphore(conc)

    async def _worker(i: int) -> None:
        nonlocal errors
        async with sem:
            t0 = time.perf_counter()
            try:
                async with lock:
                    await conn.execute("INSERT INTO items (id, val) VALUES (?, ?)", (i, f"v{i}"))
                    await conn.commit()
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(i) for i in range(1, total_ops + 1)))
    elapsed = time.perf_counter() - t_start
    await conn.close()
    return _summarize(f"Write (conc={conc})", "aiosqlite (shared)", latencies, elapsed, errors)


async def bench_sqlalchemy_writes(db_path: Path, conc: int, total_ops: int) -> BenchResult:
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        for p in PRAGMAS:
            await conn.execute(text(p))
        await conn.execute(text(CREATE_SQL))

    latencies: list[float] = []
    errors = 0
    sem = asyncio.Semaphore(conc)

    async def _worker(i: int) -> None:
        nonlocal errors
        async with sem:
            t0 = time.perf_counter()
            try:
                async with engine.begin() as conn:
                    await conn.execute(
                        text("INSERT INTO items (id, val) VALUES (:id, :val)"),
                        {"id": i, "val": f"v{i}"},
                    )
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(i) for i in range(1, total_ops + 1)))
    elapsed = time.perf_counter() - t_start
    await engine.dispose()
    return _summarize(f"Write (conc={conc})", "SQLAlchemy 2", latencies, elapsed, errors)


async def bench_yasinql_writes(
    data_dir: Path, conc: int, total_ops: int, *, num_shards: int = 4, auto_id: bool = False
) -> BenchResult:
    cfg = YasinConfig(
        data_dir=data_dir,
        num_shards=num_shards,
        durability="balanced",
        linger_ms=1.0,
        l1_cache_size=0,
    )
    db = YasinQL(cfg, models=[BenchItem])
    await db.startup()
    repo = db.repo(BenchItem)
    latencies: list[float] = []
    errors = 0
    sem = asyncio.Semaphore(conc)

    async def _worker(i: int) -> None:
        nonlocal errors
        async with sem:
            t0 = time.perf_counter()
            try:
                await repo.insert(BenchItem(id=None if auto_id else i, val=f"v{i}"))
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(i) for i in range(1, total_ops + 1)))
    elapsed = time.perf_counter() - t_start
    await db.shutdown()
    label = f"yasinql ({num_shards}s, {'auto-id' if auto_id else 'int-id'})"
    return _summarize(f"Write (conc={conc})", label, latencies, elapsed, errors)


# ---------------------------------------------------------------------------
# 2. Mixed Workload (80% Read + 20% Write concurrently)
# ---------------------------------------------------------------------------
async def bench_mixed_aiosqlite(db_path: Path, conc: int, total_ops: int) -> BenchResult:
    conn = await aiosqlite.connect(str(db_path))
    await _apply_pragmas_async(conn)
    await conn.executemany(
        "INSERT INTO items (id, val) VALUES (?, ?)",
        [(i, f"seed_{i}") for i in range(1, 5001)],
    )
    await conn.commit()
    lock = asyncio.Lock()
    latencies: list[float] = []
    errors = 0
    sem = asyncio.Semaphore(conc)

    async def _worker(i: int) -> None:
        nonlocal errors
        async with sem:
            t0 = time.perf_counter()
            try:
                async with lock:
                    if i % 5 == 0:
                        await conn.execute(
                            "UPDATE items SET val = ? WHERE id = ?",
                            (f"upd_{i}", (i % 5000) + 1),
                        )
                        await conn.commit()
                    else:
                        cur = await conn.execute(
                            "SELECT val FROM items WHERE id = ?", ((i % 5000) + 1,)
                        )
                        await cur.fetchone()
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(i) for i in range(1, total_ops + 1)))
    elapsed = time.perf_counter() - t_start
    await conn.close()
    return _summarize(f"Mixed 80R/20W (conc={conc})", "aiosqlite (shared)", latencies, elapsed, errors)


async def bench_mixed_yasinql(data_dir: Path, conc: int, total_ops: int) -> BenchResult:
    cfg = YasinConfig(
        data_dir=data_dir, num_shards=4, durability="balanced", linger_ms=1.0, l1_cache_size=0
    )
    db = YasinQL(cfg, models=[BenchItem])
    await db.startup()
    repo = db.repo(BenchItem)
    await repo.insert_many([BenchItem(id=i, val=f"seed_{i}") for i in range(1, 5001)])

    latencies: list[float] = []
    errors = 0
    sem = asyncio.Semaphore(conc)

    async def _worker(i: int) -> None:
        nonlocal errors
        async with sem:
            t0 = time.perf_counter()
            try:
                key = (i % 5000) + 1
                if i % 5 == 0:
                    await repo.update_fields(key, {"val": f"upd_{i}"}, shard_key=key)
                else:
                    await repo.get(key, shard_key=key)
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(i) for i in range(1, total_ops + 1)))
    elapsed = time.perf_counter() - t_start
    await db.shutdown()
    return _summarize(f"Mixed 80R/20W (conc={conc})", "yasinql (4s, uncached)", latencies, elapsed, errors)


# ---------------------------------------------------------------------------
# 3. Cold (Uncached) vs Hot (Zipfian L1) Reads on 50,000 rows
# ---------------------------------------------------------------------------
async def bench_reads_yasinql(
    data_dir: Path, total_ops: int, *, l1_cache_size: int, hot_zipf: bool
) -> BenchResult:
    cfg = YasinConfig(
        data_dir=data_dir,
        num_shards=4,
        durability="balanced",
        linger_ms=1.0,
        l1_cache_size=l1_cache_size,
    )
    db = YasinQL(cfg, models=[BenchItem])
    await db.startup()
    repo = db.repo(BenchItem)
    await repo.insert_many([BenchItem(id=i, val=f"row_{i}") for i in range(1, 50_001)])

    rng = random.Random(42)
    keys = [
        rng.randint(1, 10_000) if (hot_zipf and rng.random() < 0.8) else rng.randint(1, 50_000)
        for _ in range(total_ops)
    ]

    latencies: list[float] = []
    errors = 0
    sem = asyncio.Semaphore(100)

    async def _worker(k: int) -> None:
        nonlocal errors
        async with sem:
            t0 = time.perf_counter()
            try:
                await repo.get(k, shard_key=k)
                latencies.append((time.perf_counter() - t0) * 1000.0)
            except Exception:
                errors += 1

    t_start = time.perf_counter()
    await asyncio.gather(*(_worker(k) for k in keys))
    elapsed = time.perf_counter() - t_start
    await db.shutdown()
    scenario = "Read 50k (Zipfian 80/20)" if hot_zipf else "Read 50k (Random)"
    engine = f"yasinql (L1={l1_cache_size})"
    return _summarize(scenario, engine, latencies, elapsed, errors)


def format_table(results: list[BenchResult]) -> str:
    header = f"{'Scenario':<26} | {'Engine':<24} | {'ops/s':>10} | {'p50(ms)':>8} | {'p99(ms)':>8} | {'Err':>4}"
    sep = "-" * len(header)
    lines = [sep, header, sep]
    for r in results:
        lines.append(
            f"{r.scenario:<26} | {r.engine:<24} | {r.ops_per_s:>10,.0f} | "
            f"{r.p50_ms:>8.2f} | {r.p99_ms:>8.2f} | {r.errors:>4}"
        )
    lines.append(sep)
    return "\n".join(lines)


async def main() -> None:
    results: list[BenchResult] = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        # 1. Concurrent Writes (conc=50, 200)
        for conc, n_ops in ((50, 1500), (200, 3000)):
            results.append(await bench_sqlite3_writes(root / f"sq3_{conc}.db", conc, n_ops))
            results.append(await bench_apsw_raw_writes(root / f"apsw_{conc}.db", conc, n_ops))
            results.append(await bench_aiosqlite_writes(root / f"aio_{conc}.db", conc, n_ops))
            results.append(await bench_sqlalchemy_writes(root / f"sa_{conc}.db", conc, n_ops))
            results.append(
                await bench_yasinql_writes(
                    root / f"yql_int_{conc}", conc, n_ops, num_shards=4, auto_id=False
                )
            )
            results.append(
                await bench_yasinql_writes(
                    root / f"yql_auto_{conc}", conc, n_ops, num_shards=4, auto_id=True
                )
            )

        # 2. Mixed Workload (80% Read + 20% Write)
        results.append(await bench_mixed_aiosqlite(root / "mix_aio.db", 100, 3000))
        results.append(await bench_mixed_yasinql(root / "mix_yql", 100, 3000))

        # 3. Cold (Uncached) vs Hot (Zipfian L1) Reads on 50k rows
        results.append(
            await bench_reads_yasinql(root / "read_cold", 10_000, l1_cache_size=0, hot_zipf=False)
        )
        results.append(
            await bench_reads_yasinql(
                root / "read_hot", 10_000, l1_cache_size=10_000, hot_zipf=True
            )
        )

        # 4. Shard Scaling (1 vs 4 vs 8 shards at conc=200)
        for shards in (1, 4, 8):
            results.append(
                await bench_yasinql_writes(
                    root / f"scale_{shards}", 200, 3000, num_shards=shards, auto_id=False
                )
            )

    print(format_table(results))


if __name__ == "__main__":
    asyncio.run(main())
