import asyncio
import os
from pathlib import Path
import apsw
import pytest

from yasinql import ShardEngine, ShutdownError, YasinConfig


@pytest.mark.asyncio
async def test_graceful_shutdown_drains_all_accepted_writes(tmp_path: Path) -> None:
    config = YasinConfig(
        data_dir=tmp_path,
        linger_ms=2.0,
        max_batch_size=128,
        max_queue_size=5_000,
    )
    engine = ShardEngine(config)
    await engine.start()

    await engine.execute("CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, seq INTEGER)")

    accepted_tasks: list[asyncio.Task[int]] = []
    for i in range(600):
        accepted_tasks.append(
            asyncio.create_task(
                engine.insert("INSERT INTO events(seq) VALUES (?)", (i,))
            )
        )

    # Yield once so tasks submit to WriterActor, then trigger shutdown mid-flight
    await asyncio.sleep(0)
    shutdown_task = asyncio.create_task(engine.shutdown(timeout=10.0))

    # Any new write after shutdown begins must raise ShutdownError
    await asyncio.sleep(0)
    with pytest.raises(ShutdownError):
        await engine.insert("INSERT INTO events(seq) VALUES (?)", (9999,))

    results = await asyncio.gather(*accepted_tasks, return_exceptions=True)
    await shutdown_task

    committed_count = sum(1 for r in results if isinstance(r, int))
    rejected_count = sum(1 for r in results if isinstance(r, ShutdownError))
    assert committed_count + rejected_count == 600
    assert committed_count > 0

    # Verify 100% match on disk and WAL truncated to 0
    db_file = tmp_path / "shard_000.db"
    wal_file = tmp_path / "shard_000.db-wal"
    if wal_file.exists():
        assert os.path.getsize(wal_file) == 0

    conn = apsw.Connection(str(db_file), flags=apsw.SQLITE_OPEN_READONLY)
    try:
        disk_count = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        assert disk_count == committed_count
    finally:
        conn.close()
