# yasinql

High-throughput async SQLite micro-framework for Python 3.11+ built on [`apsw`](https://rogerbinns.github.io/apsw/) and [`msgspec`](https://jcristharif.com/msgspec/).

`yasinql` removes the two main bottlenecks of standard async SQLite in Python—per-query thread-hop overhead and single-writer lock contention—by pairing a dedicated `WriterActor` (with adaptive linger and optimistic batching) with a shared GIL-free `ReaderPool` and deterministic `blake2b` sharding.

---

## Benchmarks

Measured with `python3 tests/bench_vs_aiosqlite.py` on Linux (Python 3.14, `apsw` 3.54, `aiosqlite` 0.22, WAL mode):

![yasinql vs aiosqlite benchmark](assets/benchmark.gif)

| Workload | Concurrency | `aiosqlite` | `yasinql` (1 shard) | `yasinql` (8 shards) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Write** | 50 | 560 ops/s | **16,345 ops/s** | 15,116 ops/s | **29.2x** |
| **Write** | 200 | 602 ops/s | **39,277 ops/s** | 29,195 ops/s | **65.2x** |
| **Point Read** | 50 | — | — | **17,099 ops/s** | — |
| **Point Read** | 200 | — | — | **17,443 ops/s** | — |
| **Mixed (80% R / 20% W)** | 50 | — | — | **12,171 ops/s** | — |
| **Mixed (80% R / 20% W)** | 200 | — | — | **14,728 ops/s** | — |

### How it compares

| Feature | `sqlite3` (stdlib) | `aiosqlite` | `SQLAlchemy` + `aiosqlite` | `yasinql` |
| --- | --- | --- | --- | --- |
| **Async interface** | No | Yes (1 thread/conn) | Yes | Yes (`WriterActor` + `ReaderPool`) |
| **Write batching** | Manual | No | No | **Adaptive Linger + Optimistic Batching** |
| **Partial-batch error isolation** | No | No | No | **Selective Savepoint Fallback** |
| **Sharding** | Manual | Manual | Manual | **Built-in `blake2b` `ShardRouter`** |
| **Serialization / Models** | Tuples / dicts | `aiosqlite.Row` | ORM objects | **`msgspec.Struct` (`BaseModel`)** |
| **Streaming reads** | Manual | `fetchmany` | `stream()` | **Chunked `ReaderPool.stream()`** |
| **Online backup & integrity** | Manual | No | No | **Built-in `backup()` & `integrity_check()`** |

---

## Installation

```bash
pip install -e .
# With dev & benchmark dependencies:
pip install -e ".[dev]"
```

## Quickstart

```python
import asyncio
from typing import ClassVar
from yasinql import BaseModel, YasinConfig, YasinQL


class User(BaseModel):
    __table__: ClassVar[str] = "users"
    __pk__: ClassVar[str] = "id"
    __shard_key__: ClassVar[str] = "id"

    id: int
    name: str
    email: str


async def main() -> None:
    cfg = YasinConfig(data_dir="./data", num_shards=4)
    app = YasinQL(cfg, models=[User], migrations_dir="./migrations")
    await app.startup()

    users = app.repo(User)
    await users.insert(User(id=1, name="Alice", email="alice@example.com"))
    user = await users.get(1, shard_key=1)
    print(user)

    await app.shutdown()


asyncio.run(main())
```

---

## Architecture

- **Write Path (`engine/writer.py`, `engine/checkpoint.py`):** One `WriterActor` per shard with bounded queue backpressure, `BEGIN IMMEDIATE`, adaptive linger (`0 ms` when idle), `Optimistic Batching + Selective Savepoint Fallback` (a failing write in a batch never drops valid writes), and `wal_checkpoint(TRUNCATE)` on shutdown.
- **Read Path (`engine/reader.py`):** Shared `ReaderPool` using `SQLITE_OPEN_READONLY`, `query_only=ON`, `mmap_size`, chunked `stream()`, and central connection cleanup before WAL truncation.
- **Sharding & Routing (`engine/router.py`):** Deterministic `blake2b` `ShardRouter` with parallel `scatter_gather` and timeouts.
- **Framework (`framework/`):** `BaseModel` (`msgspec.Struct`), startup-compiled `QueryCompiler` with identifier validation, `Repository[T]` (`insert`, `insert_many`, `upsert`, `update_fields`, `get`, `delete`, `count`, `count_all`, `find`, `find_all`, `stream`), `SHA-256` verified `Migrator`, plus `backup()` and `integrity_check()`.

## Development

```bash
pytest -v
python3 tests/bench_vs_aiosqlite.py
```
