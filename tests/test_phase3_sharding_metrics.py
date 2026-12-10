from pathlib import Path
import pytest

from yasinql import ShardRouter, YasinConfig
from yasinql.telemetry import collect_metrics


@pytest.mark.asyncio
async def test_deterministic_sharding_and_scatter_gather(tmp_path: Path) -> None:
    config = YasinConfig(data_dir=tmp_path, num_shards=4, linger_ms=0.5)
    router = ShardRouter(config)
    await router.start()
    try:
        # Routing must be deterministic across calls
        idx_a1 = router.shard_index("tenant_alpha")
        idx_a2 = router.shard_index("tenant_alpha")
        assert idx_a1 == idx_a2

        await router.scatter_gather(
            lambda s: s.execute("CREATE TABLE logs (tenant TEXT, msg TEXT)")
        )

        for i in range(40):
            key = f"tenant_{i}"
            await router.shard_for(key).insert(
                "INSERT INTO logs(tenant, msg) VALUES (?, ?)", (key, f"m{i}")
            )

        counts = await router.scatter_gather(
            lambda s: s.fetch_one("SELECT COUNT(*) FROM logs")
        )
        total = sum(c[0] for c in counts if c is not None)
        assert total == 40
        # With 40 distinct keys across 4 shards, more than 1 shard should be populated
        populated = sum(1 for c in counts if c is not None and c[0] > 0)
        assert populated >= 2

        m = collect_metrics(router)
        assert m["num_shards"] == 4
        assert m["ops_committed_total"] >= 44
    finally:
        await router.shutdown(timeout=10.0)
