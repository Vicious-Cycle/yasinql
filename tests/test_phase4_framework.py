from pathlib import Path
import pytest

from yasinql import (
    BaseModel,
    Index,
    MigrationChecksumError,
    SchemaError,
    SyncTx,
    YasinConfig,
    YasinQL,
)
from yasinql.framework.compiler import QueryCompiler


class User(BaseModel):
    __table__ = "users"
    __pk__ = "id"
    __shard_key__ = "tenant_id"
    __indexes__ = (
        Index("idx_users_tenant_email", ("tenant_id", "email"), unique=True),
    )

    id: int
    tenant_id: int
    email: str
    credits: int = 0


def test_compiler_rejects_sql_injection_identifiers() -> None:
    class BadModel(BaseModel):
        __table__ = "users; DROP TABLE users--"
        __pk__ = "id"
        __shard_key__ = "id"
        id: int

    with pytest.raises(SchemaError):
        QueryCompiler.compile(BadModel, num_shards=1)


@pytest.mark.asyncio
async def test_framework_crud_tx_and_migrations(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    mig_dir = tmp_path / "migrations"
    mig_dir.mkdir()
    (mig_dir / "0001_audit.sql").write_text(
        "CREATE TABLE audit_log (id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT NOT NULL)",
        encoding="utf-8",
    )

    cfg = YasinConfig(data_dir=data_dir, num_shards=4, linger_ms=0.5)
    db = YasinQL(cfg, models=[User], migrations_dir=mig_dir)
    await db.startup()
    try:
        users = db.repo(User)
        await users.insert(User(id=1, tenant_id=10, email="a@x.com", credits=100))
        await users.insert(User(id=2, tenant_id=10, email="b@x.com", credits=25))

        got = await users.get(1, shard_key=10)
        assert got is not None and got.email == "a@x.com"

        await users.upsert(User(id=2, tenant_id=10, email="b@x.com", credits=50))
        got2 = await users.get(2, shard_key=10)
        assert got2 is not None and got2.credits == 50

        updated = await users.update_fields(2, {"credits": 60}, shard_key=10)
        assert updated == 1
        got2_after = await users.get(2, shard_key=10)
        assert got2_after is not None and got2_after.credits == 60

        with pytest.raises(SchemaError):
            await users.update_fields(2, {"tenant_id": 99}, shard_key=10)

        with pytest.raises(SchemaError):
            await users.update_fields(2, {"nonexistent": 1}, shard_key=10)

        def transfer(tx: SyncTx) -> int:
            row = tx.fetch_one("SELECT credits FROM users WHERE id = ?", (1,))
            assert row is not None and row[0] >= 30
            tx.execute("UPDATE users SET credits = credits - 30 WHERE id = ?", (1,))
            tx.execute("UPDATE users SET credits = credits + 30 WHERE id = ?", (2,))
            tx.execute("INSERT INTO audit_log(note) VALUES (?)", ("transfer 30",))
            return row[0] - 30

        rem = await db.run_tx(shard_key=10, fn=transfer)
        assert rem == 70

        assert await users.count("credits >= ?", (70,), shard_key=10) == 2
        assert await users.count_all() == 2

        # Direct raw read via YasinQL.fetch_one / fetch_all
        audit_row = await db.fetch_one("SELECT note FROM audit_log", shard_key=10)
        assert audit_row == ("transfer 30",)

        all_users = await users.find_all("credits >= :min_c", {"min_c": 70})
        assert len(all_users) == 2

        with pytest.raises(SchemaError):
            await users.find("1=1; DROP TABLE users", shard_key=10)
    finally:
        await db.shutdown(timeout=10.0)

    # Tampering with an applied migration file must fail fast on next startup
    (mig_dir / "0001_audit.sql").write_text(
        "CREATE TABLE audit_log (id INTEGER PRIMARY KEY, note TEXT)",
        encoding="utf-8",
    )
    db2 = YasinQL(cfg, models=[User], migrations_dir=mig_dir)
    with pytest.raises(MigrationChecksumError):
        await db2.startup()
