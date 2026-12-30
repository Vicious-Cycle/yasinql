from pathlib import Path
import apsw


def _exec_pragmas(conn: apsw.Connection, statements: tuple[str, ...]) -> None:
    """Execute each PRAGMA separately so APSW never stops early on row-returning PRAGMAs."""
    for stmt in statements:
        cursor = conn.execute(stmt)
        # Drain any returned row (e.g. PRAGMA journal_mode = WAL;)
        for _ in cursor:
            pass


def open_writer_connection(
    db_path: Path | str,
    *,
    synchronous: str = "NORMAL",
    cache_size_kb: int = 65_536,
    mmap_size_bytes: int = 1_073_741_824,
    statement_cache_size: int = 512,
    busy_timeout_ms: int = 5_000,
) -> apsw.Connection:
    """Open an exclusive APSW writer connection with tuned WAL PRAGMAs."""
    conn = apsw.Connection(
        str(db_path),
        flags=apsw.SQLITE_OPEN_READWRITE | apsw.SQLITE_OPEN_CREATE,
        statementcachesize=statement_cache_size,
    )
    conn.set_busy_timeout(busy_timeout_ms)
    _exec_pragmas(
        conn,
        (
            "PRAGMA journal_mode = WAL",
            f"PRAGMA synchronous = {synchronous}",
            "PRAGMA temp_store = MEMORY",
            f"PRAGMA cache_size = -{cache_size_kb}",
            f"PRAGMA mmap_size = {mmap_size_bytes}",
            "PRAGMA foreign_keys = ON",
            "PRAGMA wal_autocheckpoint = 0",
        ),
    )
    return conn


def open_reader_connection(
    db_path: Path | str,
    *,
    cache_size_kb: int = 32_768,
    mmap_size_bytes: int = 1_073_741_824,
    statement_cache_size: int = 512,
    busy_timeout_ms: int = 5_000,
) -> apsw.Connection:
    """Open a strict READONLY APSW connection with query_only=ON and mmap."""
    conn = apsw.Connection(
        str(db_path),
        flags=apsw.SQLITE_OPEN_READONLY,
        statementcachesize=statement_cache_size,
    )
    conn.set_busy_timeout(busy_timeout_ms)
    _exec_pragmas(
        conn,
        (
            "PRAGMA query_only = ON",
            "PRAGMA temp_store = MEMORY",
            f"PRAGMA cache_size = -{cache_size_kb}",
            f"PRAGMA mmap_size = {mmap_size_bytes}",
        ),
    )
    return conn
