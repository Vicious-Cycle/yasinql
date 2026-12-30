from __future__ import annotations

import asyncio
from typing import ClassVar

import apsw
import pytest

from yasinql import BaseModel, YasinConfig, YasinQL
from yasinql.engine.replication import ReplicationClient, ReplicationServer


class Order(BaseModel):
    __table__: ClassVar[str] = "orders"
    __pk__: ClassVar[str] = "id"
    __shard_key__: ClassVar[str] = "tenant"

    id: int
    tenant: str
    amount: int


@pytest.mark.asyncio
async def test_wal_replication_initial_snapshot_and_live_sync(tmp_path) -> None:
    primary_dir = tmp_path / "primary"
    replica_dir = tmp_path / "replica"

    cfg = YasinConfig(data_dir=primary_dir, num_shards=1, linger_ms=0.5)
    db = YasinQL(cfg, models=[Order])
    await db.startup()
    server = ReplicationServer(db._router, host="127.0.0.1", port=0, poll_interval_s=0.02)
    await server.start()

    client = ReplicationClient(replica_dir, host="127.0.0.1", port=server.port, shard_id=0)
    try:
        repo = db.repo(Order)
        await repo.insert(Order(id=1, tenant="t1", amount=100))
        await repo.insert(Order(id=2, tenant="t1", amount=250))

        await client.start()
        await client.wait_initial_sync(timeout=5.0)
        assert client.snapshots_applied == 1

        # Verify initial snapshot data on replica
        conn = apsw.Connection(str(client.db_path), flags=apsw.SQLITE_OPEN_READONLY)
        try:
            rows = conn.execute("SELECT id, amount FROM orders ORDER BY id").fetchall()
            assert rows == [(1, 100), (2, 250)]
        finally:
            conn.close()

        # Write more data on primary and verify WAL chunks are actually readable on replica
        await repo.insert(Order(id=3, tenant="t1", amount=500))
        await asyncio.sleep(0.15)
        assert server.stats.snapshots_sent >= 1
        assert server.stats.wal_chunks_sent >= 1
        assert client.wal_chunks_applied >= 1
        assert server.stats.bytes_sent > 0

        conn = apsw.Connection(str(client.db_path), flags=apsw.SQLITE_OPEN_READONLY)
        try:
            rows = conn.execute("SELECT id, amount FROM orders ORDER BY id").fetchall()
            assert rows == [(1, 100), (2, 250), (3, 500)]
        finally:
            conn.close()
    finally:
        await client.stop()
        await server.stop()
        await db.shutdown()
