from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import itertools
from pathlib import Path
import threading
from typing import Any, AsyncIterator, Sequence

import apsw

from yasinql.config import YasinConfig
from yasinql.engine.apsw_conn import open_reader_connection
from yasinql.exceptions import ShutdownError


class ReaderPool:
    """Shared ThreadPoolExecutor for parallel READONLY queries across all shards.

    Each worker thread caches one READONLY apsw.Connection per db_path in
    threading.local(), and all created connections are registered centrally so
    shutdown() closes every handle cleanly before WAL truncation.
    """

    def __init__(self, config: YasinConfig) -> None:
        self._config = config
        self._executor = ThreadPoolExecutor(
            max_workers=config.reader_pool_size,
            thread_name_prefix="yasinql-reader",
        )
        self._local = threading.local()
        self._registry_lock = threading.Lock()
        self._all_conns: list[apsw.Connection] = []
        self._inflight = 0
        self._inflight_lock = threading.Lock()
        self._closed = False

    @property
    def inflight(self) -> int:
        with self._inflight_lock:
            return self._inflight

    def _get_conn(self, db_path: Path) -> apsw.Connection:
        conns: dict[Path, apsw.Connection] | None = getattr(self._local, "conns", None)
        if conns is None:
            conns = {}
            self._local.conns = conns

        conn = conns.get(db_path)
        if conn is not None:
            return conn

        conn = open_reader_connection(
            db_path,
            cache_size_kb=self._config.reader_cache_kb,
            mmap_size_bytes=self._config.mmap_size_bytes,
            statement_cache_size=self._config.statement_cache_size,
            busy_timeout_ms=self._config.busy_timeout_ms,
        )
        with self._registry_lock:
            if self._closed:
                conn.close()
                raise ShutdownError("ReaderPool is closed.")
            self._all_conns.append(conn)
        conns[db_path] = conn
        return conn

    def _exec_fetch_one(
        self, db_path: Path, sql: str, params: Sequence[Any] | dict[str, Any]
    ) -> tuple[Any, ...] | None:
        with self._inflight_lock:
            self._inflight += 1
        try:
            conn = self._get_conn(db_path)
            return conn.execute(sql, params).fetchone()
        finally:
            with self._inflight_lock:
                self._inflight -= 1

    def _exec_fetch_all(
        self, db_path: Path, sql: str, params: Sequence[Any] | dict[str, Any]
    ) -> list[tuple[Any, ...]]:
        with self._inflight_lock:
            self._inflight += 1
        try:
            conn = self._get_conn(db_path)
            return conn.execute(sql, params).fetchall()
        finally:
            with self._inflight_lock:
                self._inflight -= 1

    async def fetch_one(
        self,
        db_path: Path,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
    ) -> tuple[Any, ...] | None:
        if self._closed:
            raise ShutdownError("ReaderPool is closed.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor, self._exec_fetch_one, db_path, sql, params
        )

    async def fetch_all(
        self,
        db_path: Path,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
    ) -> list[tuple[Any, ...]]:
        if self._closed:
            raise ShutdownError("ReaderPool is closed.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor, self._exec_fetch_all, db_path, sql, params
        )

    async def stream(
        self,
        db_path: Path,
        sql: str,
        params: Sequence[Any] | dict[str, Any] = (),
        *,
        chunk_size: int = 500,
    ) -> AsyncIterator[tuple[Any, ...]]:
        """Stream rows in bounded chunks without loading the full result into memory."""
        if self._closed:
            raise ShutdownError("ReaderPool is closed.")
        if chunk_size < 1:
            raise ValueError("chunk_size must be >= 1.")

        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[list[tuple[Any, ...]] | BaseException | None] = asyncio.Queue(
            maxsize=4
        )
        cancel_event = threading.Event()

        def _producer() -> None:
            with self._inflight_lock:
                self._inflight += 1
            try:
                conn = self._get_conn(db_path)
                cursor = conn.execute(sql, params)
                while not cancel_event.is_set():
                    rows = list(itertools.islice(cursor, chunk_size))
                    if not rows:
                        break
                    fut = asyncio.run_coroutine_threadsafe(queue.put(rows), loop)
                    fut.result()
                if not cancel_event.is_set():
                    asyncio.run_coroutine_threadsafe(queue.put(None), loop).result()
            except BaseException as exc:
                if not cancel_event.is_set():
                    try:
                        asyncio.run_coroutine_threadsafe(queue.put(exc), loop).result()
                    except Exception:
                        pass
            finally:
                with self._inflight_lock:
                    self._inflight -= 1

        worker = self._executor.submit(_producer)
        try:
            while True:
                item = await queue.get()
                if item is None:
                    break
                if isinstance(item, BaseException):
                    raise item
                for row in item:
                    yield row
        finally:
            cancel_event.set()
            # Unblock producer if queue was full on early break
            while not queue.empty():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
            await asyncio.wrap_future(worker)

    def shutdown(self) -> None:
        with self._registry_lock:
            self._closed = True
            conns = list(self._all_conns)
            self._all_conns.clear()

        self._executor.shutdown(wait=True, cancel_futures=False)
        for conn in conns:
            try:
                conn.close()
            except Exception:
                pass
