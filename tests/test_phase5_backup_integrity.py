from pathlib import Path
import apsw
import pytest

from yasinql import BaseModel, YasinConfig, YasinQL


class Item(BaseModel):
    __table__ = "items"
    __pk__ = "id"
    __shard_key__ = "id"

    id: int
    label: str


@pytest.mark.asyncio
async def test_online_backup_and_integrity_check(tmp_path: Path) -> None:
    data_dir = tmp_path / "live"
    backup_dir = tmp_path / "backup"

    cfg = YasinConfig(data_dir=data_dir, num_shards=2, linger_ms=0.5)
    db = YasinQL(cfg, models=[Item])
    await db.startup()
    try:
        items = db.repo(Item)
        await items.insert_many([Item(id=i, label=f"item_{i}") for i in range(1, 51)])

        checks = await db.integrity_check()
        assert checks == {"shard_000.db": "ok", "shard_001.db": "ok"}

        with pytest.raises(ValueError):
            await db.backup(data_dir)

        backed_up = await db.backup(backup_dir)
        assert len(backed_up) == 2

        total = 0
        for p in backed_up:
            conn = apsw.Connection(str(p), flags=apsw.SQLITE_OPEN_READONLY)
            try:
                assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                total += conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
            finally:
                conn.close()
        assert total == 50
    finally:
        await db.shutdown(timeout=10.0)
