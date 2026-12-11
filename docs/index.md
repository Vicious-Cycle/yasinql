# yasinql

High-throughput async sharded SQLite micro-framework built on `apsw` and `msgspec`.

- **Zero SQLITE_BUSY** under heavy async concurrency via single-writer actor queues per shard.
- **200,000+ reads/s** and **125,000+ mixed ops/s** with SIEVE L1 cache, `mmap`, and optimistic batching.
- **Auto-generated `llms.txt` & `llms-full.txt`** at `/llms.txt` and `/llms-full.txt`.

## Installation

```bash
pip install yasinql
```

Optional speedup for high-concurrency event loops:

```bash
pip install uvloop
```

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

## Next Steps

- [Architecture & Benchmarks](architecture.md)
- [Configuration (`YasinConfig`)](configuration.md)
- [Practical Examples](examples.md)
- [API Reference](reference/framework.md)
