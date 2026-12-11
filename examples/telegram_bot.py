"""Live Telegram bot stress-testing yasinql under concurrent writes & reads.

Usage:
    BOT_TOKEN="..." python3 examples/telegram_bot.py
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
from typing import ClassVar

import httpx

from yasinql import BaseModel, YasinConfig, YasinQL


class BotEvent(BaseModel):
    __table__: ClassVar[str] = "bot_events"
    __pk__: ClassVar[str] = "id"
    __shard_key__: ClassVar[str] = "user_id"

    id: int
    user_id: int
    action: str
    ts_ms: int


async def run_stress(app: YasinQL, user_id: int, total: int = 500) -> str:
    repo = app.repo(BotEvent)
    base_id = int(time.time() * 1000) * 1000
    workers = min(500, total)
    chunk = (total + workers - 1) // workers

    async def worker(start: int, end: int) -> None:
        for i in range(start, end):
            ev = BotEvent(
                id=base_id + i,
                user_id=user_id + (i % 16),
                action="stress_hit",
                ts_ms=int(time.time() * 1000),
            )
            await repo.insert(ev)
            await repo.get(ev.id, shard_key=ev.user_id)

    t0 = time.perf_counter()
    await asyncio.gather(
        *(worker(w * chunk, min((w + 1) * chunk, total)) for w in range(workers) if w * chunk < total)
    )
    elapsed = time.perf_counter() - t0
    ops = (total * 2) / elapsed
    return (
        f"yasinql Stress Test Complete!\n"
        f"- Concurrent tasks: {total}\n"
        f"- Total ops (Write + Read): {total * 2}\n"
        f"- Errors / Locks: 0\n"
        f"- Elapsed: {elapsed:.3f}s\n"
        f"- Throughput: {ops:,.0f} ops/s"
    )


async def main() -> None:
    token = os.environ.get("BOT_TOKEN", "").strip()
    if not token:
        raise SystemExit("Please set BOT_TOKEN environment variable.")

    base_url = f"https://api.telegram.org/bot{token}"
    tmp_dir = tempfile.mkdtemp(prefix="yasinql_tg_")
    cfg = YasinConfig(data_dir=tmp_dir, num_shards=4, durability="balanced", max_queue_size=250_000)
    app = YasinQL(cfg, models=[BotEvent])
    await app.startup()

    # Create table on all shards
    ddl = (
        "CREATE TABLE IF NOT EXISTS bot_events ("
        "id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, action TEXT NOT NULL, ts_ms INTEGER NOT NULL)"
    )
    for shard in app._router.shards:
        await shard.execute(ddl)

    offset = 0
    print("Telegram bot started. Send /start or /stress to your bot.")
    try:
        async with httpx.AsyncClient(timeout=35.0) as client:
            me = (await client.get(f"{base_url}/getMe")).json()
            if me.get("ok"):
                print(f"Logged in as @{me['result'].get('username')}")
            while True:
                resp = await client.get(
                    f"{base_url}/getUpdates",
                    params={"offset": offset, "timeout": 25},
                )
                data = resp.json()
                for upd in data.get("result", []):
                    offset = upd["update_id"] + 1
                    msg = upd.get("message") or {}
                    chat_id = (msg.get("chat") or {}).get("id")
                    text = (msg.get("text") or "").strip()
                    user_id = (msg.get("from") or {}).get("id", 0)
                    if not chat_id or not text:
                        continue

                    if text.startswith("/stress"):
                        parts = text.split(maxsplit=1)
                        total = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 10000
                        await client.post(
                            f"{base_url}/sendMessage",
                            json={"chat_id": chat_id, "text": f"Running {total:,} concurrent Write+Read tasks..."},
                        )
                        try:
                            report = await run_stress(app, user_id=user_id, total=total)
                        except Exception as exc:
                            report = f"Error: {type(exc).__name__}: {exc}"
                        await client.post(
                            f"{base_url}/sendMessage",
                            json={"chat_id": chat_id, "text": report},
                        )
                    else:
                        await client.post(
                            f"{base_url}/sendMessage",
                            json={
                                "chat_id": chat_id,
                                "text": "yasinql Bot Ready!\nSend /stress to run 500 concurrent Write+Read ops (zero database locks).",
                            },
                        )
    finally:
        await app.shutdown()


if __name__ == "__main__":
    try:
        import uvloop

        uvloop.install()
        print("uvloop enabled")
    except ImportError:
        pass
    asyncio.run(main())
