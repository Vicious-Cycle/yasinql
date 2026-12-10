# Changelog

## v0.3.0

- **Write Engine:** Per-shard `WriterActor` with bounded queue backpressure, `BEGIN IMMEDIATE`, adaptive linger, `Optimistic Batching + Selective Savepoint Fallback`, and `wal_checkpoint(TRUNCATE)` on graceful shutdown.
- **Read Engine:** Shared `ReaderPool` (`SQLITE_OPEN_READONLY`, `query_only=ON`, `mmap_size`) with chunked `stream()` and central connection cleanup.
- **Sharding & Telemetry:** Deterministic `blake2b` `ShardRouter`, parallel `scatter_gather`, and `collect_metrics()`.
- **Framework:** `BaseModel` (`msgspec.Struct`), startup-compiled `QueryCompiler`, `Repository[T]` CRUD + streaming, `SHA-256` verified `Migrator`, online `backup()`, and `integrity_check()`.
- **Benchmarks & CI:** Full `pytest` suite, GitHub Actions CI, and multi-engine benchmark suite (`sqlite3`, `aiosqlite`, `SQLAlchemy`, `yasinql`).
