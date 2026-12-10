from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import re

from yasinql.engine.router import ShardRouter
from yasinql.engine.writer import SyncTx
from yasinql.exceptions import MigrationChecksumError, SchemaError

_MIGRATION_FILE_RE = re.compile(r"^(\d+)_([A-Za-z0-9_\-]+)\.sql$")

_CREATE_MIGRATIONS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS _yasinql_migrations (
    version     INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    checksum    TEXT NOT NULL,
    applied_at  TEXT NOT NULL
)
"""


@dataclass(frozen=True, slots=True)
class MigrationFile:
    version: int
    name: str
    sql: str
    checksum: str


class Migrator:
    """Versioned, SHA-256 verified SQL migration runner synchronized across all shards."""

    def __init__(self, migrations_dir: str | Path) -> None:
        self.migrations_dir = Path(migrations_dir)

    def load_migrations(self) -> list[MigrationFile]:
        if not self.migrations_dir.exists():
            return []
        if not self.migrations_dir.is_dir():
            raise SchemaError(f"migrations_dir {self.migrations_dir!s} is not a directory.")

        items: list[MigrationFile] = []
        seen_versions: set[int] = set()
        for entry in sorted(self.migrations_dir.iterdir()):
            if not entry.is_file() or entry.suffix != ".sql":
                continue
            match = _MIGRATION_FILE_RE.match(entry.name)
            if not match:
                raise SchemaError(
                    f"Invalid migration filename {entry.name!r}; expected NNNN_name.sql."
                )
            version = int(match.group(1))
            if version in seen_versions:
                raise SchemaError(f"Duplicate migration version {version}.")
            seen_versions.add(version)
            sql = entry.read_text(encoding="utf-8")
            checksum = hashlib.sha256(sql.encode("utf-8")).hexdigest()
            items.append(
                MigrationFile(
                    version=version,
                    name=entry.name,
                    sql=sql,
                    checksum=checksum,
                )
            )
        items.sort(key=lambda m: m.version)
        return items

    async def apply_all(self, router: ShardRouter) -> int:
        migrations = self.load_migrations()
        if not migrations:
            return 0

        async def _apply_to_shard(shard) -> int:
            def _tx(tx: SyncTx) -> int:
                tx.execute(_CREATE_MIGRATIONS_TABLE_SQL)
                rows = tx.fetch_all(
                    "SELECT version, checksum FROM _yasinql_migrations ORDER BY version"
                )
                applied = {int(v): str(c) for v, c in rows}
                count = 0
                for mig in migrations:
                    if mig.version in applied:
                        if applied[mig.version] != mig.checksum:
                            raise MigrationChecksumError(
                                f"Checksum mismatch for migration {mig.name!r} "
                                f"on {shard.shard_name}: expected {applied[mig.version]}, "
                                f"got {mig.checksum}."
                            )
                        continue
                    tx.execute(mig.sql)
                    now_iso = datetime.now(timezone.utc).isoformat()
                    tx.execute(
                        "INSERT INTO _yasinql_migrations(version, name, checksum, applied_at) "
                        "VALUES (?, ?, ?, ?)",
                        (mig.version, mig.name, mig.checksum, now_iso),
                    )
                    count += 1
                return count

            return await shard.run_tx(_tx)

        counts = await router.scatter_gather(_apply_to_shard)
        return max(counts) if counts else 0
