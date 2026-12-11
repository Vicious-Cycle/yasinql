# yasinql

[![PyPI](https://img.shields.io/pypi/v/yasinql?style=flat-square&color=blue)](https://pypi.org/project/yasinql/)
[![Python](https://img.shields.io/pypi/pyversions/yasinql?style=flat-square)](https://pypi.org/project/yasinql/)
[![CI](https://img.shields.io/github/actions/workflow/status/Vicious-Cycle/yasinql/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/Vicious-Cycle/yasinql/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-indigo?style=flat-square)](https://vicious-cycle.github.io/yasinql/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green?style=flat-square)](LICENSE)

High-throughput async sharded SQLite micro-framework for Python 3.11+, built on [`apsw`](https://rogerbinns.github.io/apsw/) and [`msgspec`](https://jcristharif.com/msgspec/).

`yasinql` removes the two main bottlenecks of async SQLite in Python — per-query thread-hop overhead and `SQLITE_BUSY` write contention — using a dedicated `WriterActor` per shard (adaptive linger + optimistic batching), a shared GIL-free `ReaderPool`, an in-process SIEVE L1 cache, deterministic sharding, and async WAL streaming replication.

---

## Benchmarks

Measured live with `python3 tests/bench_suite.py` on Linux (`apsw` 3.54, `aiosqlite` 0.22, `sqlalchemy` 2.1, WAL mode):

![yasinql live terminal benchmark](assets/benchmark.gif)

![yasinql benchmark chart](assets/benchmark_chart.png)

| Concurrency | `sqlite3` (`to_thread`) | `aiosqlite` | `SQLAlchemy` (async) | `yasinql` (1 shard) | `yasinql` (8 shards) | `yasinql` (8-shard read) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **50** | 824 ops/s | 116 ops/s | 468 ops/s | **14,363 ops/s** | 15,362 ops/s | **198,025 ops/s** |
| **200** | 747 ops/s | 78 ops/s | 604 ops/s | **33,491 ops/s** | 29,410 ops/s | **200,917 ops/s** |

Live Telegram bot stress test (`examples/telegram_bot.py` with `uvloop`): **50,000 concurrent Write+Read tasks** (`100,000` ops) in **0.797s** (**125,500 ops/s**, `0` errors/locks).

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
        user = await repo.get(uid, shard_key=1)
        print(user)
    finally:
        await db.shutdown()


asyncio.run(main())
```

---

## Documentation

- **Full Docs & API Reference:** [vicious-cycle.github.io/yasinql](https://vicious-cycle.github.io/yasinql/)
- **LLM-ready Context:** [`llms.txt`](https://vicious-cycle.github.io/yasinql/llms.txt) · [`llms-full.txt`](https://vicious-cycle.github.io/yasinql/llms-full.txt)

## License

MIT — see [LICENSE](LICENSE).
