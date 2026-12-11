# Changelog

## v0.4.1
- Auto-coalesce consecutive plain-`INSERT` ops in `WriterActor` via `executemany`
- Add write-through SIEVE L1 cache population in `Repository.insert()`
- Fast deterministic SplitMix64 shard routing for `int` shard keys in `ShardRouter`
- Add live Telegram stress-test bot example (`examples/telegram_bot.py`)

## v0.4.0

- **In-Process L1 Cache (`SieveCache`):** O(1) SIEVE cache per model in `Repository.get()` with automatic invalidation on `insert`, `insert_many`, `upsert`, `update_fields`, and `delete` (`YasinConfig.l1_cache_size`, `repo.cache_stats()`).
- **WAL Streaming Replication:** Async TCP `ReplicationServer` and `ReplicationClient` (`yasinql.engine.replication`) for initial `apsw` snapshot sync and incremental WAL frame streaming to Read-Replicas.

## v0.3.0

- **Write Engine:** Per-shard `WriterActor` with bounded queue backpressure, `BEGIN IMMEDIATE`, adaptive linger, `Optimistic Batching + Selective Savepoint Fallback`, and `wal_checkpoint(TRUNCATE)` on graceful shutdown.
- **Read Engine:** Shared `ReaderPool` (`SQLITE_OPEN_READONLY`, `query_only=ON`, `mmap_size`) with chunked `stream()` and central connection cleanup.
- **Sharding & Telemetry:** Deterministic `blake2b` `ShardRouter`, parallel `scatter_gather`, and `collect_metrics()`.
- **Framework:** `BaseModel` (`msgspec.Struct`), startup-compiled `QueryCompiler`, `Repository[T]` CRUD + streaming, `SHA-256` verified `Migrator`, online `backup()`, and `integrity_check()`.
- **Benchmarks & CI:** Full `pytest` suite, GitHub Actions CI, and multi-engine benchmark suite (`sqlite3`, `aiosqlite`, `SQLAlchemy`, `yasinql`).
