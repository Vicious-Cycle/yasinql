import os
from pathlib import Path

from yasinql.exceptions import ProcessLockError

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]

try:
    import msvcrt  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - POSIX
    msvcrt = None  # type: ignore[assignment]


class ProcessLock:
    """Exclusive non-blocking lock on data_dir/.yasinql.lock to enforce single-process writer safety."""

    def __init__(self, data_dir: Path) -> None:
        self._lock_path = data_dir / ".yasinql.lock"
        self._fd: int | None = None

    def acquire(self) -> None:
        if self._fd is not None:
            return

        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(
            self._lock_path,
            os.O_CREAT | os.O_RDWR,
            0o644,
        )
        try:
            if fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    os.close(fd)
                    holder_pid = self._read_pid_safe()
                    pid_info = f" (held by PID {holder_pid})" if holder_pid else ""
                    raise ProcessLockError(
                        f"Database directory {self._lock_path.parent!s} is already locked "
                        f"by another yasinql process{pid_info}. Multi-worker processes cannot "
                        "share the same data_dir directly."
                    ) from exc
            elif msvcrt is not None:  # pragma: no cover - Windows fallback
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    os.close(fd)
                    holder_pid = self._read_pid_safe()
                    pid_info = f" (held by PID {holder_pid})" if holder_pid else ""
                    raise ProcessLockError(
                        f"Database directory {self._lock_path.parent!s} is already locked "
                        f"by another yasinql process{pid_info}. Multi-worker processes cannot "
                        "share the same data_dir directly."
                    ) from exc

            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            self._fd = fd
        except Exception:
            if self._fd is None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise

    def release(self) -> None:
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
            elif msvcrt is not None:  # pragma: no cover - Windows fallback
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        finally:
            os.close(fd)

    def _read_pid_safe(self) -> str:
        try:
            return self._lock_path.read_text(encoding="ascii").strip()
        except OSError:
            return ""
