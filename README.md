# yasinql (v0.3.0)

High-throughput async SQLite micro-framework for Python 3.11+ built on `apsw` and `msgspec`.

## Architecture
- **Phase 0 (Contracts & Safety):** `YasinConfig` validation, explicit exception hierarchy, `ProcessLock` (`fcntl.flock`) single-process guard, PEP 561 `py.typed`, MIT `LICENSE`.
- **Phase 1 (Write Core):** Dedicated `WriterActor` per shard, `BEGIN IMMEDIATE`, true Adaptive Linger, `Optimistic Batching + Selective Savepoint Fallback`, throttled `CheckpointManager`, `Graceful Shutdown`.
- **Phase 2 (Read Path):** Shared `ReaderPool` (`READONLY`, `query_only=ON`, `mmap`, GIL-free C execution in `apsw`), `stream()` backpressure cursor, central connection cleanup.
- **Phase 3 (Sharding & Telemetry):** Deterministic `blake2b` `ShardRouter`, `scatter_gather` with timeout, `collect_metrics`.
- **Phase 4 (Framework):** `BaseModel` (`msgspec.Struct` + `ClassVar`), startup-compiled `QueryCompiler` with identifier whitelist, `Repository[T]` (`insert`, `insert_many`, `upsert`, `update_fields`, `get`, `delete`, `count`, `count_all`, `find`, `find_all`, `stream`), `YasinQL.fetch_one`/`fetch_all`/`stream`, `SHA-256` verified `Migrator`.
- **Phase 5 (Production Ops):** Online `backup()` via `apsw.Connection.backup`, `integrity_check()`, FastAPI example (`examples/fastapi_app.py`), GitHub Actions CI, and `bench_vs_aiosqlite.py`.

## Phased Verification Gate
```bash
pip install -e ".[dev]"
pytest -x -v \
  tests/test_config_and_lock.py \
  tests/test_optimistic_batch.py \
  tests/test_write_semantics.py \
  tests/test_graceful_shutdown.py \
  tests/test_phase2_reader_pool.py \
  tests/test_phase3_sharding_metrics.py \
  tests/test_phase4_framework.py \
  tests/test_phase5_backup_integrity.py
```

Run the benchmark (Write, Point Read, and Mixed 80/20):
```bash
python3 tests/bench_vs_aiosqlite.py
```
