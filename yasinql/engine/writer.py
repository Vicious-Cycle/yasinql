from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from pathlib import Path
import threading
import time
from typing import Any, Callable, Sequence

import apsw

from yasinql.config import YasinConfig
from yasinql.engine.apsw_conn import open_writer_connection
from yasinql.engine.checkpoint import CheckpointManager
from yasinql.exceptions import FatalStorageError, QueueFullError, ShutdownError

_FATAL_APSW_CODES = frozenset(
    {
        apsw.SQLITE_IOERR,
        apsw.SQLITE_CORRUPT,
        apsw.SQLITE_FULL,
        apsw.SQLITE_CANTOPEN,
        apsw.SQLITE_READONLY,
    }
)


class SyncTx:
    """Synchronous transaction handle passed to user callbacks inside WriterActor.

    Callbacks executed via `run_tx` MUST be free of external Python side effects,
    because Optimistic Batching may replay them once in Savepoint Fallback mode
    if a sibling operation in the same batch fails.
    """

    __slots__ = ("_conn",)

    def __init__(self, conn: apsw.Connection) -> None:
        self._conn = conn

    def execute(self, sql: str, params: Sequence[Any] | dict[str, Any] = ()) -> int:
        cursor = self._conn.execute(sql, params)
        # Drain multi-statement scripts so APSW does not stop early on row-returning statements.
        if ";" in sql:
            for _ in cursor:
                pass
        return self._conn.changes()

    def insert(self, sql: str, params: Sequence[Any] | dict[str, Any] = ()) -> int:
        self._conn.execute(sql, params)
        return self._conn.last_insert_rowid()

    def executemany(
        self, sql: str, seq_of_params: Sequence[Sequence[Any] | dict[str, Any]]
    ) -> int:
        self._conn.executemany(sql, seq_of_params)
        return self._conn.changes()

    def fetch_one(
        self, sql: str, params: Sequence[Any] | dict[str, Any] = ()
    ) -> tuple[Any, ...] | None:
        cursor = self._conn.execute(sql, params)
        return cursor.fetchone()

    def fetch_all(
        self, sql: str, params: Sequence[Any] | dict[str, Any] = ()
    ) -> list[tuple[Any, ...]]:
        cursor = self._conn.execute(sql, params)
        return cursor.fetchall()


@dataclass(slots=True)
class WriteOp:
    kind: str  # "insert" | "execute" | "executemany" | "tx"
    sql_or_fn: Any
    params: Any
    future: asyncio.Future[Any]
    loop: asyncio.AbstractEventLoop


@dataclass(slots=True)
class WriterMetrics:
    queue_depth: int = 0
    batches_total: int = 0
    ops_committed_total: int = 0
    ops_failed_total: int = 0
    ops_cancelled_total: int = 0
    optimistic_fallback_total: int = 0
    last_batch_size: int = 0
    last_commit_ms: float = 0.0
    wal_bytes: int = 0


def _resolve_batch(outcomes: list[tuple[asyncio.Future[Any], bool, Any]]) -> None:
    for fut, ok, val in outcomes:
        if fut.done():
            continue
        if ok:
            fut.set_result(val)
        else:
            fut.set_exception(val)


def _is_fatal_apsw_error(exc: Exception) -> bool:
    if isinstance(exc, apsw.Error):
        return (exc.result & 0xFF) in _FATAL_APSW_CODES
    return False


def _run_single_op(conn: apsw.Connection, op: WriteOp) -> Any:
    if op.kind == "insert":
        conn.execute(op.sql_or_fn, op.params)
        return conn.last_insert_rowid()
    if op.kind == "execute":
        conn.execute(op.sql_or_fn, op.params)
        return conn.changes()
    if op.kind == "executemany":
        conn.executemany(op.sql_or_fn, op.params)
        return conn.changes()
    if op.kind == "tx":
        return op.sql_or_fn(SyncTx(conn))
    raise ValueError(f"Unknown WriteOp kind: {op.kind!r}")


def _is_plain_insert_sql(sql: Any) -> bool:
    if not isinstance(sql, str):
        return False
    upper_full = sql.upper()
    upper = upper_full.lstrip()[:40]
    return (
        upper.startswith("INSERT INTO ")
        and "CONFLICT" not in upper_full
        and "RETURNING" not in upper_full
    )


def execute_optimistic_batch(
    conn: apsw.Connection,
    batch: list[WriteOp],
    metrics: WriterMetrics,
) -> list[tuple[bool, Any]]:
    # 1) Fast Path: single BEGIN IMMEDIATE ... COMMIT without savepoints
    fast_results: list[tuple[bool, Any]] = []
    try:
        conn.execute("BEGIN IMMEDIATE")
        i = 0
        n = len(batch)
        while i < n:
            op = batch[i]
            if op.future.cancelled():
                fast_results.append((False, None))
                metrics.ops_cancelled_total += 1
                i += 1
                continue

            # Coalesce only consecutive plain-INSERT `execute` ops (never `insert` which needs exact per-row rowid).
            if op.kind == "execute" and _is_plain_insert_sql(op.sql_or_fn):
                sql = op.sql_or_fn
                j = i + 1
                params_list = [op.params]
                while j < n:
                    nxt = batch[j]
                    if nxt.future.cancelled() or nxt.kind != "execute" or nxt.sql_or_fn != sql:
                        break
                    params_list.append(nxt.params)
                    j += 1
                if len(params_list) >= 2:
                    conn.executemany(sql, params_list)
                    fast_results.extend((True, 1) for _ in params_list)
                    i = j
                    continue

            fast_results.append((True, _run_single_op(conn, op)))
            i += 1
        conn.execute("COMMIT")
        return fast_results
    except Exception as batch_exc:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        if _is_fatal_apsw_error(batch_exc):
            fatal = FatalStorageError(str(batch_exc))
            fatal.__cause__ = batch_exc
            return [(False, fatal) for _ in batch]
        # Single-op batch cannot be isolated further; do not replay failing run_tx twice.
        if len(batch) == 1:
            return [(False, batch_exc)]

    # 2) Selective Savepoint Fallback Path
    metrics.optimistic_fallback_total += 1
    isolated: list[tuple[bool, Any]] = []
    counted_cancelled = len(fast_results)
    try:
        conn.execute("BEGIN IMMEDIATE")
        for idx, op in enumerate(batch):
            if op.future.cancelled():
                isolated.append((False, None))
                if idx >= counted_cancelled:
                    metrics.ops_cancelled_total += 1
                continue
            sp = f"yql_sp_{idx}"
            conn.execute(f"SAVEPOINT {sp}")
            try:
                res = _run_single_op(conn, op)
                conn.execute(f"RELEASE SAVEPOINT {sp}")
                isolated.append((True, res))
            except Exception as item_exc:
                try:
                    conn.execute(f"ROLLBACK TO SAVEPOINT {sp}")
                    conn.execute(f"RELEASE SAVEPOINT {sp}")
                except Exception:
                    pass
                isolated.append((False, item_exc))
        conn.execute("COMMIT")
        return isolated
    except Exception as fatal_exc:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        err: Exception = fatal_exc
        if _is_fatal_apsw_error(fatal_exc):
            err = FatalStorageError(str(fatal_exc))
            err.__cause__ = fatal_exc
        return [(False, err) for _ in batch]


class WriterActor:
    """Dedicated single-writer OS thread per shard with Group Commit and Adaptive Linger."""

    def __init__(self, db_path: Path, config: YasinConfig) -> None:
        self.db_path = db_path
        self.config = config
        self._queue: deque[WriteOp] = deque()
        self._cond = threading.Condition()
        self._accepting = False
        self._stop = False
        self._thread: threading.Thread | None = None
        self._last_batch_size = 0
        self._metrics = WriterMetrics()
        self._checkpoint = CheckpointManager(
            db_path,
            soft_limit_mb=config.wal_soft_limit_mb,
            hard_limit_mb=config.wal_hard_limit_mb,
            check_interval_batches=config.checkpoint_check_interval_batches,
        )

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._accepting = True
        self._stop = False
        self._thread = threading.Thread(
            target=self._run_loop,
            name=f"yasinql-writer-{self.db_path.name}",
            daemon=False,
        )
        self._thread.start()

    def submit(self, op: WriteOp) -> None:
        with self._cond:
            if not self._accepting:
                raise ShutdownError("WriterActor is shutting down; writes rejected.")
            if len(self._queue) >= self.config.max_queue_size:
                raise QueueFullError(
                    f"Write queue capacity ({self.config.max_queue_size}) exceeded."
                )
            was_empty = len(self._queue) == 0
            self._queue.append(op)
            if was_empty:
                self._cond.notify()

    def stop_accepting(self) -> None:
        with self._cond:
            self._accepting = False

    def shutdown(self, timeout: float = 10.0) -> None:
        with self._cond:
            self._accepting = False
            self._stop = True
            self._cond.notify_all()

        if self._thread is not None:
            self._thread.join(timeout=timeout)
            if self._thread.is_alive():
                raise TimeoutError(
                    f"WriterActor for {self.db_path.name} did not drain within {timeout}s."
                )
            self._thread = None

    def metrics_snapshot(self) -> WriterMetrics:
        with self._cond:
            q_depth = len(self._queue)
        return WriterMetrics(
            queue_depth=q_depth,
            batches_total=self._metrics.batches_total,
            ops_committed_total=self._metrics.ops_committed_total,
            ops_failed_total=self._metrics.ops_failed_total,
            ops_cancelled_total=self._metrics.ops_cancelled_total,
            optimistic_fallback_total=self._metrics.optimistic_fallback_total,
            last_batch_size=self._metrics.last_batch_size,
            last_commit_ms=self._metrics.last_commit_ms,
            wal_bytes=self._checkpoint.last_wal_bytes,
        )

    def _drain_batch(self) -> list[WriteOp]:
        batch: list[WriteOp] = []
        max_batch = self.config.max_batch_size

        with self._cond:
            while not self._queue and not self._stop:
                self._cond.wait()

            if not self._queue and self._stop:
                return batch

            # True Adaptive Linger:
            # - When idle (1 item queued and previous batch was <= 1), execute immediately (0ms wait).
            # - Under load (>= 2 items queued or previous batch >= 2), coalesce up to linger_ms.
            should_linger = (
                self.config.linger_ms > 0
                and not self._stop
                and (len(self._queue) >= 2 or self._last_batch_size >= 2)
            )
            if should_linger and len(self._queue) < max_batch:
                deadline = time.monotonic() + (self.config.linger_ms / 1000.0)
                while len(self._queue) < max_batch and not self._stop:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._cond.wait(timeout=remaining)

            count = min(len(self._queue), max_batch)
            for _ in range(count):
                batch.append(self._queue.popleft())
            self._last_batch_size = count

        return batch

    def _run_loop(self) -> None:
        conn = open_writer_connection(
            self.db_path,
            synchronous=self.config.synchronous_pragma,
            cache_size_kb=self.config.writer_cache_kb,
            mmap_size_bytes=self.config.mmap_size_bytes,
            statement_cache_size=self.config.statement_cache_size,
            busy_timeout_ms=self.config.busy_timeout_ms,
        )
        try:
            while True:
                batch = self._drain_batch()
                if not batch:
                    if self._stop:
                        break
                    continue

                t0 = time.perf_counter()
                results = execute_optimistic_batch(conn, batch, self._metrics)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0

                self._metrics.batches_total += 1
                self._metrics.last_batch_size = len(batch)
                self._metrics.last_commit_ms = elapsed_ms

                by_loop: dict[asyncio.AbstractEventLoop, list[tuple[asyncio.Future[Any], bool, Any]]] = {}
                for op, (ok, val) in zip(batch, results):
                    if ok:
                        self._metrics.ops_committed_total += 1
                    elif val is not None:
                        self._metrics.ops_failed_total += 1
                    by_loop.setdefault(op.loop, []).append((op.future, ok, val))

                for loop, outcomes in by_loop.items():
                    if not loop.is_closed():
                        loop.call_soon_threadsafe(_resolve_batch, outcomes)

                self._checkpoint.maybe_checkpoint(conn)
        finally:
            try:
                self._checkpoint.truncate_on_shutdown(conn)
            except Exception:
                pass
            conn.close()
