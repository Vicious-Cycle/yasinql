import os
from pathlib import Path
import apsw


class CheckpointManager:
    """Throttled WAL size monitor and controlled checkpoint runner."""

    def __init__(
        self,
        db_path: Path,
        *,
        soft_limit_mb: int,
        hard_limit_mb: int,
        check_interval_batches: int,
    ) -> None:
        self._wal_path = Path(f"{db_path}-wal")
        self._soft_limit_bytes = soft_limit_mb * 1024 * 1024
        self._hard_limit_bytes = hard_limit_mb * 1024 * 1024
        self._check_interval = check_interval_batches
        self._batches_since_check = 0
        self.last_wal_bytes = 0
        self.passive_checkpoints = 0
        self.restart_checkpoints = 0

    def maybe_checkpoint(self, conn: apsw.Connection, *, force: bool = False) -> None:
        self._batches_since_check += 1
        if not force and self._batches_since_check < self._check_interval:
            return
        self._batches_since_check = 0

        try:
            wal_bytes = os.path.getsize(self._wal_path)
        except OSError:
            self.last_wal_bytes = 0
            return

        self.last_wal_bytes = wal_bytes
        if wal_bytes < self._soft_limit_bytes:
            return

        conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        self.passive_checkpoints += 1

        if wal_bytes >= self._hard_limit_bytes:
            try:
                wal_after = os.path.getsize(self._wal_path)
            except OSError:
                wal_after = 0
            self.last_wal_bytes = wal_after
            if wal_after >= self._hard_limit_bytes:
                conn.execute("PRAGMA wal_checkpoint(RESTART)")
                self.restart_checkpoints += 1

    def truncate_on_shutdown(self, conn: apsw.Connection) -> None:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        try:
            self.last_wal_bytes = os.path.getsize(self._wal_path)
        except OSError:
            self.last_wal_bytes = 0
