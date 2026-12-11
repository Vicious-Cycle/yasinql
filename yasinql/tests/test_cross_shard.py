from __future__ import annotations

from pathlib import Path
from typing import ClassVar

import pytest

from yasinql import BaseModel, YasinConfig, YasinQL
from yasinql.engine.router import CrossShardStep


class Account(BaseModel):
    __table__: ClassVar[str] = "accounts"
    __shard_key__: ClassVar[str] = "id"

    name: str
    balance: int
    id: int | None = None


class Order(BaseModel):
    __table__: ClassVar[str] = "orders"
    __shard_key__: ClassVar[str] = "id"

    account_id: int
    amount: int
    id: int | None = None


def _distinct_keys(db: YasinQL) -> tuple[int, int]:
    """Find two integer keys that route to different shards."""
    router = db._router
    k1 = 1
    s1 = router.shard_index(k1)
    for k2 in range(2, 100):
        if router.shard_index(k2) != s1:
            return k1, k2
    raise AssertionError("Could not find two keys on distinct shards")


async def test_cross_shard_join(tmp_path: Path) -> None:
    db = YasinQL(
        config=YasinConfig(data_dir=tmp_path, num_shards=4, durability="balanced"),
        models=[Account, Order],
    )
    await db.startup()
    try:
        k_acc, k_ord = _distinct_keys(db)
        s_acc = db._router.shard_index(k_acc)
        s_ord = db._router.shard_index(k_ord)

        await db.repo(Account).insert(Account(id=k_acc, name="ali", balance=500))
        await db.repo(Order).insert(Order(id=k_ord, account_id=k_acc, amount=120))

        rows = await db.cross_shard_query(
            f"""
            SELECT a.name, o.amount
            FROM shard_{s_acc}.accounts a
            JOIN shard_{s_ord}.orders o ON o.account_id = a.id
            WHERE a.id = ?
            """,
            (k_acc,),
            shard_ids=[s_acc, s_ord],
        )
        assert rows == [{"name": "ali", "amount": 120}]
    finally:
        await db.shutdown()


async def test_cross_shard_transaction_commit_and_rollback(tmp_path: Path) -> None:
    db = YasinQL(
        config=YasinConfig(data_dir=tmp_path, num_shards=4, durability="balanced"),
        models=[Account],
    )
    await db.startup()
    try:
        k1, k2 = _distinct_keys(db)
        repo = db.repo(Account)
        await repo.insert(Account(id=k1, name="alice", balance=100))
        await repo.insert(Account(id=k2, name="bob", balance=50))

        # 1) Successful cross-shard transfer (alice -> bob: 30)
        await db.cross_shard_transaction([
            CrossShardStep(
                shard_key=k1,
                fn=lambda tx: tx.execute(
                    "UPDATE accounts SET balance = balance - ? WHERE id = ?", (30, k1)
                ),
                compensate=lambda tx: tx.execute(
                    "UPDATE accounts SET balance = balance + ? WHERE id = ?", (30, k1)
                ),
            ),
            CrossShardStep(
                shard_key=k2,
                fn=lambda tx: tx.execute(
                    "UPDATE accounts SET balance = balance + ? WHERE id = ?", (30, k2)
                ),
                compensate=lambda tx: tx.execute(
                    "UPDATE accounts SET balance = balance - ? WHERE id = ?", (30, k2)
                ),
            ),
        ])

        alice = await db.fetch_one(
            "SELECT balance FROM accounts WHERE id = ?", (k1,), shard_key=k1
        )
        bob = await db.fetch_one(
            "SELECT balance FROM accounts WHERE id = ?", (k2,), shard_key=k2
        )
        assert alice == (70,)
        assert bob == (80,)

        # 2) Failing step 2 must compensate step 1
        def _fail_step(_tx: object) -> None:
            raise RuntimeError("simulated network/shard failure")

        with pytest.raises(RuntimeError, match="simulated network/shard failure"):
            await db.cross_shard_transaction([
                CrossShardStep(
                    shard_key=k1,
                    fn=lambda tx: tx.execute(
                        "UPDATE accounts SET balance = balance - ? WHERE id = ?", (20, k1)
                    ),
                    compensate=lambda tx: tx.execute(
                        "UPDATE accounts SET balance = balance + ? WHERE id = ?", (20, k1)
                    ),
                ),
                CrossShardStep(
                    shard_key=k2,
                    fn=_fail_step,
                ),
            ])

        alice_after = await db.fetch_one(
            "SELECT balance FROM accounts WHERE id = ?", (k1,), shard_key=k1
        )
        bob_after = await db.fetch_one(
            "SELECT balance FROM accounts WHERE id = ?", (k2,), shard_key=k2
        )
        assert alice_after == (70,)
        assert bob_after == (80,)
    finally:
        await db.shutdown()
