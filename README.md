# YasinQL

[![PyPI](https://img.shields.io/pypi/v/yasinql?style=flat-square&color=blue)](https://pypi.org/project/yasinql/)
[![Python](https://img.shields.io/pypi/pyversions/yasinql?style=flat-square)](https://pypi.org/project/yasinql/)
[![CI](https://img.shields.io/github/actions/workflow/status/Vicious-Cycle/yasinql/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/Vicious-Cycle/yasinql/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-indigo?style=flat-square)](https://vicious-cycle.github.io/yasinql/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green?style=flat-square)](LICENSE)

High-throughput async sharded SQLite micro-framework for Python 3.11+, built on [`apsw`](https://rogerbinns.github.io/apsw/) and [`msgspec`](https://jcristharif.com/msgspec/).

`YasinQL` eliminates per-query thread-hop overhead and `SQLITE_BUSY` write contention using a dedicated `WriterActor` per shard (adaptive linger + optimistic batching), a shared GIL-free `ReaderPool`, an epoch-guarded SIEVE L1 cache, typed query expressions, deterministic sharding, and async WAL streaming replication.

- **Durability & Safety:** Tuned WAL PRAGMAs (`strict`/`balanced`/`turbo`), `FOREIGN KEY` enforcement, single-process `ProcessLock` per `data_dir`, and online `backup()` / `integrity_check()`.
- **Sharding Trade-off:** `UNIQUE` constraints are enforced **per-shard** (not globally across shards). Use `cross_shard_query()` for read-only joins and `cross_shard_transaction()` for Saga writes.

![YasinQL live terminal benchmark](assets/benchmark.gif)

---

## Installation

```bash
pip install yasinql
```

Optional event-loop speedup:

```bash
pip install uvloop
```

---

## Quickstart

```python
import asyncio
from typing import ClassVar
from yasinql import BaseModel, YasinConfig, YasinQL


class User(BaseModel):
    __table__: ClassVar[str] = "users"
    __shard_key__: ClassVar[str] = "id"

    name: str
    score: int = 0
    id: int | None = None


async def main() -> None:
    db = YasinQL(
        config=YasinConfig(data_dir="./data", num_shards=4, durability="balanced"),
        models=[User],
    )
    await db.startup()
    try:
        repo = db.repo(User)
        uid = await repo.insert(User(id=1, name="ali", score=10))
        await repo.update_fields(uid, {"score": 25})
        user = await repo.get(uid)
        top = await repo.select_all(User.score >= 20, order_by=User.score.desc())
        print(user, top)
    finally:
        await db.shutdown()


asyncio.run(main())
```

---

## Benchmarks

Measured with `python3 tests/bench_suite.py` (apples-to-apples: shared open connections, `journal_mode=WAL`, `synchronous=NORMAL`, `busy_timeout=5000` on every engine):

| Scenario | Engine | Throughput (ops/s) | p50 (ms) | p99 (ms) | Errors |
| :--- | :--- | ---: | ---: | ---: | ---: |
| **Write (conc=50)** | `sqlite3` (shared) | 6,936 | 0.84 | 3.38 | 0 |
| **Write (conc=50)** | `apsw` (raw) | 9,075 | 0.24 | 2.55 | 0 |
| **Write (conc=50)** | `aiosqlite` (shared) | 6,720 | 6.92 | 9.75 | 0 |
| **Write (conc=50)** | `SQLAlchemy 2` | 956 | 35.81 | 271.20 | 0 |
| **Write (conc=50)** | `YasinQL` (4s, int-id) | **22,931** | 1.87 | 4.30 | 0 |
| **Write (conc=50)** | `YasinQL` (4s, auto-id) | **22,336** | 1.82 | 3.55 | 0 |
| **Write (conc=200)** | `sqlite3` (shared) | 7,439 | 0.14 | 4.62 | 0 |
| **Write (conc=200)** | `apsw` (raw) | 8,571 | 0.53 | 2.82 | 0 |
| **Write (conc=200)** | `aiosqlite` (shared) | 6,819 | 28.96 | 35.66 | 0 |
| **Write (conc=200)** | `SQLAlchemy 2` | 1,034 | 163.73 | 441.27 | 0 |
| **Write (conc=200)** | `YasinQL` (4s, int-id) | **40,371** | 3.30 | 7.91 | 0 |
| **Write (conc=200)** | `YasinQL` (4s, auto-id) | **41,515** | 2.92 | 8.87 | 0 |
| **Mixed 80R/20W (conc=100)** | `aiosqlite` (shared) | 7,781 | 12.27 | 15.92 | 0 |
| **Mixed 80R/20W (conc=100)** | `YasinQL` (4s, uncached) | **16,075** | 4.64 | 16.46 | 0 |
| **Read 50k (Random, uncached)** | `YasinQL` (`l1_cache_size=0`) | **17,580** | 4.34 | 19.48 | 0 |
| **Read 50k (Zipfian 80/20)** | `YasinQL` (`l1_cache_size=10000`) | **21,404** | 4.16 | 15.40 | 0 |
| **Shard Scaling (conc=200)** | `YasinQL` (1 shard / 4 shards / 8 shards) | 44,866 / 44,428 / 31,821 | 2.69 / 3.32 / 4.53 | 7.13 / 9.28 / 9.88 | 0 |

> **Environment & Methodology:**
> - **Hardware:** Intel Xeon Platinum 8370C @ 2.80GHz (2 vCPUs), 7.8 GiB RAM, `ext4` disk (`/dev/sda1`, not `tmpfs`/RAM).
> - **Software:** Linux, Python 3.14.2, `apsw` 3.54.1.0, SQLite 3.54.1.
> - **Config:** `durability="balanced"` (`synchronous=NORMAL`), `linger_ms=1.0`, `l1_cache_size=0` for uncached/write/mixed tests and `l1_cache_size=10000` for Zipfian hot-read test.
> - **Note:** Table reflects the baseline v0.4.3 run prior to the `apsw_conn.py` PRAGMA-draining fix; re-run `python3 tests/bench_suite.py` to measure updated numbers on your hardware.

---

## Documentation

- **Full Docs & API Reference:** [vicious-cycle.github.io/yasinql](https://vicious-cycle.github.io/yasinql/)
- **LLM-ready Context:** [`llms.txt`](https://vicious-cycle.github.io/yasinql/llms.txt) · [`llms-full.txt`](https://vicious-cycle.github.io/yasinql/llms-full.txt)

## License

MIT — see [LICENSE](LICENSE).
