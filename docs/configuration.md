# Configuration (`YasinConfig`)

`YasinConfig` controls sharding, durability profiles, cache sizing, and backpressure.

## Durability Profiles

| Profile | `synchronous` | `wal_autocheckpoint` | Best For |
| :--- | :--- | :--- | :--- |
| `strict` | `FULL` | `1000` | Financial / critical durability |
| `balanced` | `NORMAL` | `0` (managed) | General web APIs & bots (default) |
| `turbo` | `OFF` | `0` (managed) | High-throughput ingestion / analytics |

## Common Options

```python
from yasinql import YasinConfig

config = YasinConfig(
    data_dir="./data",
    num_shards=4,
    durability="balanced",
    max_queue_size=250_000,
    l1_cache_size=50_000,
    mmap_size_bytes=268_435_456,
)
```

- `data_dir`: Directory where shard `.db` files and `.yasinql.lock` are stored.
- `num_shards`: Number of SQLite shards (`1` or more).
- `durability`: Durability profile (`"strict"`, `"balanced"`, or `"turbo"`).
- `max_queue_size`: Bounded write queue capacity per shard; raises `QueueFullError` when exceeded.
- `l1_cache_size`: Maximum entries in the SIEVE L1 cache (`0` disables caching).
- `mmap_size_bytes`: SQLite `mmap_size` per connection in bytes.

See [Core API Reference](reference/core.md) for all `YasinConfig` fields and validation rules.
