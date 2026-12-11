# Practical Examples

## FastAPI Integration

```python
from contextlib import asynccontextmanager
from typing import ClassVar
from fastapi import FastAPI
from yasinql import BaseModel, YasinConfig, YasinQL

class Item(BaseModel):
    __table__: ClassVar[str] = "items"
    __shard_key__: ClassVar[str] = "id"
    title: str
    id: int | None = None

db = YasinQL(YasinConfig(data_dir="./api_data", num_shards=4), models=[Item])

@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.startup()
    try:
        yield
    finally:
        await db.shutdown()

app = FastAPI(lifespan=lifespan)

@app.post("/items")
async def create_item(item_id: int, title: str):
    pk = await db.repo(Item).insert(Item(id=item_id, title=title))
    return {"id": pk}
```

## High-Concurrency Telegram Bot

See [`examples/telegram_bot.py`](https://github.com/Vicious-Cycle/yasinql/blob/main/examples/telegram_bot.py) for a full `aiogram` + `uvloop` bot with a `/stress` command capable of `125,500 ops/s` across `50,000` concurrent tasks with zero `SQLITE_BUSY` errors.

## Online Backup & Replication

```python
# Online hot backup across all shards
await db.backup("./backups/snapshot_01")

# Integrity check across all shards
ok = await db.integrity_check()
```

## Migrations, Scatter-Gather & Transactions

```python
from yasinql import YasinConfig, YasinQL

# Automatically runs *.sql files in ./migrations across all shards on startup()
db = YasinQL(
    YasinConfig(data_dir="./api_data"),
    models=[Item],
    migrations_dir="./migrations",
)

# Scatter-gather queries across all shards
total = await db.repo(Item).count_all()
all_items = await db.repo(Item).find_all()

# Atomic synchronous transaction on a single shard
def update_title(tx):
    tx.execute("UPDATE items SET title = ? WHERE id = ?", ("Updated", 1))
    return tx.fetch_one("SELECT title FROM items WHERE id = ?", (1,))

row = await db.run_tx(shard_key="1", fn=update_title)
```
