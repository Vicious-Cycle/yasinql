import subprocess
import sys
from pathlib import Path
import pytest

from yasinql import ConfigError, ProcessLockError, YasinConfig
from yasinql.engine.lock import ProcessLock


def test_config_validation_rejects_bad_values(tmp_path: Path) -> None:
    with pytest.raises(ConfigError):
        YasinConfig(data_dir=tmp_path, durability="invalid")  # type: ignore[arg-type]

    with pytest.raises(ConfigError):
        YasinConfig(data_dir=tmp_path, linger_ms=-1.0)

    with pytest.raises(ConfigError):
        YasinConfig(data_dir=tmp_path, max_batch_size=0)

    with pytest.raises(ConfigError):
        YasinConfig(data_dir=tmp_path, wal_soft_limit_mb=128, wal_hard_limit_mb=64)


def test_config_durability_mapping(tmp_path: Path) -> None:
    assert YasinConfig(data_dir=tmp_path, durability="strict").synchronous_pragma == "FULL"
    assert YasinConfig(data_dir=tmp_path, durability="balanced").synchronous_pragma == "NORMAL"
    assert YasinConfig(data_dir=tmp_path, durability="turbo").synchronous_pragma == "OFF"


def test_process_lock_blocks_second_process(tmp_path: Path) -> None:
    lock = ProcessLock(tmp_path)
    lock.acquire()
    try:
        # Attempt to acquire the same lock from a separate OS process
        code = (
            "from pathlib import Path; "
            "from yasinql.engine.lock import ProcessLock; "
            f"ProcessLock(Path({str(tmp_path)!r})).acquire()"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode != 0
        assert "ProcessLockError" in proc.stderr
    finally:
        lock.release()

    # Re-acquiring after release must succeed
    lock2 = ProcessLock(tmp_path)
    lock2.acquire()
    lock2.release()
