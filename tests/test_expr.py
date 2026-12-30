from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from typing import ClassVar

import msgspec
import pytest

from yasinql import (
    BaseModel,
    Column,
    Expr,
    SchemaError,
    YasinConfig,
    YasinQL,
    and_,
    col,
    not_,
    or_,
)


class User(BaseModel):
    __table__: ClassVar[str] = "users"
    __shard_key__: ClassVar[str] = "id"

    name: str
    score: int = 0
    active: bool = True
    bio: str | None = None
    created_at: datetime | None = None
    birthday: date | None = None
    meta: dict[str, int] = msgspec.field(default_factory=dict)
    id: int | None = None


class Admin(User):
    role: str = "admin"


class Order(BaseModel):
    __table__: ClassVar[str] = "orders"
    __pk__: ClassVar[str] = "order_id"
    __shard_key__: ClassVar[str] = "tenant_id"

    order_id: int
    tenant_id: int
    amount: int
    note: str = ""


def test_column_descriptors_preserve_msgspec_struct() -> None:
    assert isinstance(User.score, Column)
    assert isinstance(Admin.score, Column)
    assert isinstance(Admin.role, Column)
    assert User.score.name == "score"

    fields = [f.name for f in msgspec.structs.fields(User)]
    assert fields == ["name", "score", "active", "bio", "created_at", "birthday", "meta", "id"]

    u = User(id=1, name="ali", score=42, meta={"lvl": 3})
    assert u.score == 42
    assert u.name == "ali"
    encoded = msgspec.json.encode(u)
    decoded = msgspec.json.decode(encoded, type=User)
    assert decoded == u

    a = Admin(id=2, name="reza", score=99, role="super")
    assert a.role == "super"
    assert a.score == 99


def test_expr_operators_and_safety() -> None:
    assert (User.score > 10).to_sql() == ('"score" > ?', (10,))
    assert (User.score >= 10).to_sql() == ('"score" >= ?', (10,))
    assert (User.score < 10).to_sql() == ('"score" < ?', (10,))
    assert (User.score <= 10).to_sql() == ('"score" <= ?', (10,))
    assert (User.name == "ali").to_sql() == ('"name" = ?', ("ali",))
    assert (User.name != "ali").to_sql() == ('"name" != ?', ("ali",))
    assert (User.bio == None).to_sql() == ('"bio" IS NULL', ())  # noqa: E711
    assert (User.bio != None).to_sql() == ('"bio" IS NOT NULL', ())  # noqa: E711
    assert User.bio.is_null().to_sql() == ('"bio" IS NULL', ())
    assert User.bio.is_not_null().to_sql() == ('"bio" IS NOT NULL', ())
    assert User.name.like("a%").to_sql() == ('"name" LIKE ?', ("a%",))
    assert User.score.between(10, 20).to_sql() == ('"score" BETWEEN ? AND ?', (10, 20))
    assert User.score.in_([1, 2, 3]).to_sql() == ('"score" IN (?, ?, ?)', (1, 2, 3))
    assert User.score.in_([]).to_sql() == ("1 = 0", ())
    assert User.score.not_in([1, 2]).to_sql() == ('"score" NOT IN (?, ?)', (1, 2))
    assert User.score.not_in([]).to_sql() == ("1 = 1", ())
    assert User.score.asc().to_sql() == '"score" ASC'
    assert User.score.desc().to_sql() == '"score" DESC'

    combined = ((User.score > 10) & (User.name == "ali")) | ~(User.active == False)  # noqa: E712
    assert isinstance(combined, Expr)
    sql, params = combined.to_sql()
    assert sql == '(("score" > ? AND "name" = ?) OR (NOT "active" = ?))'
    assert params == (10, "ali", False)

    assert and_(User.score > 1, User.score < 5).to_sql() == (
        '("score" > ? AND "score" < ?)',
        (1, 5),
    )
    assert or_(User.name == "a", User.name == "b").to_sql() == (
        '("name" = ? OR "name" = ?)',
        ("a", "b"),
    )
    assert not_(User.active == True).to_sql() == ('(NOT "active" = ?)', (True,))  # noqa: E712

    assert col("score").__gt__(5).to_sql() == ('"score" > ?', (5,))
    with pytest.raises(SchemaError):
        col("score; DROP TABLE users")

    with pytest.raises(TypeError):
        bool(User.score)
    with pytest.raises(TypeError):
        bool(User.score > 10)


@pytest.mark.asyncio
async def test_repository_expr_and_ergonomic_shard_key(tmp_path: Path) -> None:
    db = YasinQL(
        config=YasinConfig(data_dir=tmp_path, num_shards=4, l1_cache_size=64),
        models=[User, Order],
    )
    await db.startup()
    try:
        users = db.repo(User)
        orders = db.repo(Order)

        dt1 = datetime(2025, 1, 1, 12, 0, tzinfo=timezone.utc)
        dt2 = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

        # Insert users
        await users.insert(
            User(id=1, name="ali", score=10, active=True, bio=None, created_at=dt1, birthday=date(2000, 1, 1))
        )
        await users.insert(
            User(id=2, name="sara", score=30, active=True, bio="hi", created_at=dt2, birthday=date(1999, 5, 10))
        )
        await users.insert(
            User(id=3, name="DROP TABLE users; --", score=50, active=False, bio="safe", created_at=dt2)
        )
        await users.insert(
            User(id=4, name="reza", score=20, active=True, bio="ok", created_at=dt1)
        )

        # Default shard_key when __shard_key__ == __pk__
        u1 = await users.get(1)
        assert u1 is not None and u1.name == "ali"
        assert await users.update_fields(1, {"score": 15}) == 1
        u1_after = await users.get(1)
        assert u1_after is not None and u1_after.score == 15

        # Explicit shard_key still works
        u2 = await users.get(2, shard_key=2)
        assert u2 is not None and u2.name == "sara"

        # Non-matching __shard_key__ != __pk__ requires explicit shard_key
        await orders.insert(Order(order_id=100, tenant_id=7, amount=500))
        with pytest.raises(ValueError, match="shard_key is required"):
            await orders.get(100)
        with pytest.raises(ValueError, match="shard_key is required"):
            await orders.update_fields(100, {"amount": 600})
        with pytest.raises(ValueError, match="shard_key is required"):
            await orders.delete(100)
        o = await orders.get(100, shard_key=7)
        assert o is not None and o.amount == 500

        # select_all / find_all / count_all with Expr and serializers (datetime, bool, NULL, injection str)
        high = await users.select_all(User.score >= 20, order_by=User.score.desc())
        assert [u.score for u in high] == [50, 30, 20]

        recent = await users.select_all(User.created_at >= dt2)
        assert {u.id for u in recent} == {2, 3}

        no_bio = await users.find_all(User.bio.is_null())
        assert [u.id for u in no_bio] == [1]

        bday = await users.select_all(User.birthday == date(1999, 5, 10))
        assert [u.id for u in bday] == [2]

        inactive = await users.select_all(User.active == False)  # noqa: E712
        assert [u.id for u in inactive] == [3]

        inj = await users.select_all(User.name == "DROP TABLE users; --")
        assert len(inj) == 1 and inj[0].id == 3

        assert await users.count_all(User.score.between(15, 30)) == 3
        assert await users.count_all(User.id.in_([1, 3, 999])) == 2
        assert await users.count_all(User.id.in_([])) == 0

        # Single-shard select / find / count / stream
        assert await users.count(User.id == 1, shard_key=1) == 1
        found = await users.select(User.id == 1, User.score == 15, shard_key=1)
        assert len(found) == 1 and found[0].name == "ali"
        streamed = [u async for u in users.stream(User.score > 0, shard_key=1, order_by=User.id.asc())]
        assert any(u.id == 1 for u in streamed)

        # Backwards compatible raw where_sql
        raw = await users.find_all("score >= ?", (30,))
        assert {u.id for u in raw} == {2, 3}

        # Validation errors
        with pytest.raises(SchemaError, match="Unknown column"):
            await users.find_all(Order.amount > 10)
        with pytest.raises(SchemaError, match="Unknown order_by column"):
            await users.find_all(order_by=Order.amount.desc())
        with pytest.raises(ValueError, match="Cannot pass params"):
            await users.find_all(User.score > 10, (10,))

        # Delete without shard_key when __shard_key__ == __pk__
        assert await users.delete(1) == 1
        assert await users.get(1) is None
    finally:
        await db.shutdown()
