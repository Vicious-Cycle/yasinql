# Architecture & Benchmarks

## Core Design

`yasinql` eliminates Python SQLite concurrency bottlenecks by combining sharding, actor-based writes, and zero-copy decoding:

1. **Shard Router (`ShardRouter`)**: Routes keys deterministically using SplitMix64 (for integers) or `blake2b` (for strings/bytes) across `N` independent SQLite WAL files.
2. **Writer Actor (`WriterActor`)**: Each shard has a dedicated single-writer thread with an `asyncio` bounded queue, adaptive linger, `BEGIN IMMEDIATE`, and **Optimistic Batching + Selective Savepoint Fallback** (auto-coalescing plain `INSERT`s via `executemany`).
3. **Reader Pool (`ReaderPool`)**: Shared read-only `apsw` connection pool (`SQLITE_OPEN_READONLY`, `query_only=ON`, `mmap_size`) that scales reads concurrently without blocking writers.
4. **SIEVE L1 Cache**: Lock-free in-memory L1 cache with write-through on `insert` and automatic invalidation on `update`/`delete`.
5. **Compiled SQL + `msgspec`**: Table schemas and queries are compiled once at startup; rows decode directly into `msgspec.Struct` models.

## Benchmarks (`v0.4.1`)

Measured via `tests/bench_suite.py` (AMD EPYC / NVMe, `uvloop`):

| Engine | Write (`conc=50`) | Write (`conc=200`) | Read (`conc=200`) |
| :--- | ---: | ---: | ---: |
| `sqlite3` (threadpool) | 824 ops/s | 747 ops/s | — |
| `aiosqlite` | 116 ops/s | 78 ops/s | — |
| `SQLAlchemy` (async) | 468 ops/s | 604 ops/s | — |
| `yasinql` (1 shard) | 14,363 ops/s | **33,491 ops/s** | — |
| `yasinql` (8 shards) | **15,362 ops/s** | 29,410 ops/s | **200,917 ops/s** |

### Live Stress Test (`examples/telegram_bot.py`)

- **50,000 concurrent Write+Read tasks** (`100,000` total ops)
- **Elapsed**: `0.797s`
- **Throughput**: `125,500 ops/s`
- **Errors / `SQLITE_BUSY`**: `0`
