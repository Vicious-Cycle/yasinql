# Practical Examples

## FastAPI Integration

```python
from contextlib import asynccontextmanager
from typing import ClassVar
from fastapi import FastAPI
from yasinql import YasinQL, Model, YasinConfig

class Item(Model):
    __tablename__: ClassVar[str] = "items"
    __shard_key__: ClassVar[str] = "id"
    id: int | None = None
    title: str

db = YasinQL(YasinConfig(data_dir="./api_data", shards=4), models=[Item])

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with db:
        yield

app = FastAPI(lifespan=lifespan)

@app.post("/items")
async def create_item(title: str):
    item_id = await db.repo(Item).insert(Item(title=title))
    return {"id": item_id}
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
