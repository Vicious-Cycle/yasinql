import asyncio
from pathlib import Path
import apsw
import pytest

from yasinql import ShardEngine, YasinConfig


@pytest.mark.asyncio
async def test_optimistic_batch_isolates_single_constraint_error(tmp_path: Path) -> None:
    config = YasinConfig(
        data_dir=tmp_path,
        linger_ms=5.0,
        max_batch_size=512,
    )
    engine = ShardEngine(config)
    await engine.start()

    try:
        await engine.execute(
            """
            CREATE TABLE users (
                id INTEGER PRIMARY KEY,
                email TEXT NOT NULL UNIQUE
            )
            """
        )

        # Fire 500 concurrent inserts; index 42 duplicates index 0's email
        tasks = []
        for i in range(500):
            email = "dup@example.com" if i in (0, 42) else f"user_{i}@example.com"
            tasks.append(
                asyncio.create_task(
                    engine.insert(
                        "INSERT INTO users(id, email) VALUES (?, ?)",
                        (i + 1, email),
                    )
                )
            )

        results = await asyncio.gather(*tasks, return_exceptions=True)

        successes = [r for r in results if isinstance(r, int)]
        errors = [r for r in results if isinstance(r, Exception)]

        assert len(successes) == 499
        assert len(errors) == 1
        assert isinstance(errors[0], apsw.ConstraintError)

        metrics = engine.metrics()
        assert metrics["optimistic_fallback_total"] >= 1
        assert metrics["ops_committed_total"] >= 500  # 1 CREATE TABLE + 499 inserts
    finally:
        await engine.shutdown(timeout=5.0)
