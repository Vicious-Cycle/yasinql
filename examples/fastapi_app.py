from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException

from yasinql import BaseModel, Index, QueueFullError, SyncTx, YasinConfig, YasinQL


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
    full_name: str
    credits: int = 0


db = YasinQL(
    config=YasinConfig(
        data_dir="./var/yasin_data",
        num_shards=8,
        durability="balanced",
        linger_ms=1.5,
        max_batch_size=512,
        max_queue_size=10_000,
        reader_pool_size=8,
    ),
    models=[User],
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.startup()
    try:
        yield
    finally:
        await db.shutdown(timeout=10.0)


app = FastAPI(lifespan=lifespan)
users = db.repo(User)


@app.post("/users")
async def create_user(user: User):
    try:
        await users.insert(user)
    except QueueFullError:
        raise HTTPException(status_code=503, detail="Database write queue saturated")
    return {"status": "committed", "id": user.id}


@app.get("/tenants/{tenant_id}/users/{user_id}")
async def get_user(tenant_id: int, user_id: int):
    user = await users.get(pk=user_id, shard_key=tenant_id)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")
    return user


@app.post("/tenants/{tenant_id}/transfer")
async def transfer_credits(tenant_id: int, from_id: int, to_id: int, amount: int):
    def _tx(tx: SyncTx) -> int:
        row = tx.fetch_one(
            "SELECT credits FROM users WHERE id = ? AND tenant_id = ?",
            (from_id, tenant_id),
        )
        if row is None or row[0] < amount:
            raise ValueError("Insufficient credits")
        tx.execute("UPDATE users SET credits = credits - ? WHERE id = ?", (amount, from_id))
        tx.execute("UPDATE users SET credits = credits + ? WHERE id = ?", (amount, to_id))
        return row[0] - amount

    try:
        remaining = await db.run_tx(shard_key=tenant_id, fn=_tx)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return {"remaining_credits": remaining}


@app.get("/_internal/db-metrics")
async def db_metrics():
    return await db.metrics()
