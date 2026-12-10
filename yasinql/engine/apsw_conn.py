from pathlib import Path
import apsw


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
    conn.execute(
        f"""
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = {synchronous};
        PRAGMA temp_store = MEMORY;
        PRAGMA cache_size = -{cache_size_kb};
        PRAGMA mmap_size = {mmap_size_bytes};
        PRAGMA foreign_keys = ON;
        PRAGMA wal_autocheckpoint = 0;
        """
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
    conn.execute(
        f"""
        PRAGMA query_only = ON;
        PRAGMA temp_store = MEMORY;
        PRAGMA cache_size = -{cache_size_kb};
        PRAGMA mmap_size = {mmap_size_bytes};
        """
    )
    return conn
