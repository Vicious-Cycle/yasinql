from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from pathlib import Path
import struct
import tempfile
from typing import Literal

import apsw
import msgspec

from yasinql.engine.router import ShardRouter

_MAGIC = b"YSQL"
_PROTO_VERSION = 1
_WAL_HEADER_SIZE = 32


class ReplicationMessage(msgspec.Struct, tag=True):
    shard_id: int


class HelloMsg(ReplicationMessage):
    wal_offset: int
    salt1: int
    salt2: int


class SnapshotMsg(ReplicationMessage):
    data: bytes
    wal_offset: int
    salt1: int
    salt2: int


class WalFramesMsg(ReplicationMessage):
    offset: int
    salt1: int
    salt2: int
    frames: bytes
    wal_header: bytes = b""


class AckMsg(ReplicationMessage):
    wal_offset: int


AnyReplicationMsg = HelloMsg | SnapshotMsg | WalFramesMsg | AckMsg


def _read_wal_header(wal_path: Path) -> tuple[int, int, int, bytes] | None:
    """Return (file_size, salt1, salt2, raw_header) if WAL exists and has a valid 32-byte header."""
    if not wal_path.exists():
        return None
    size = wal_path.stat().st_size
    if size < _WAL_HEADER_SIZE:
        return None
    with wal_path.open("rb") as f:
        hdr = f.read(_WAL_HEADER_SIZE)
    if len(hdr) < _WAL_HEADER_SIZE:
        return None
    # SQLite WAL header: magic(4), format(4), page_size(4), seq(4), salt1(4), salt2(4), cksum1(4), cksum2(4)
    salt1, salt2 = struct.unpack(">II", hdr[16:24])
    return size, salt1, salt2, hdr


def _encode_frame(msg: ReplicationMessage) -> bytes:
    payload = msgspec.msgpack.encode(msg)
    return _MAGIC + struct.pack(">I", len(payload)) + payload


_MAX_FRAME_BYTES = 64 * 1024 * 1024  # 64 MiB cap against Memory DoS


async def _read_frame(reader: asyncio.StreamReader) -> AnyReplicationMsg | None:
    try:
        header = await reader.readexactly(8)
    except asyncio.IncompleteReadError:
        return None
    if header[:4] != _MAGIC:
        raise ValueError("Invalid replication frame magic.")
    (length,) = struct.unpack(">I", header[4:8])
    if length == 0 or length > _MAX_FRAME_BYTES:
        raise ValueError(
            f"Replication frame length {length} out of bounds (1..{_MAX_FRAME_BYTES})."
        )
    payload = await reader.readexactly(length)
    return msgspec.msgpack.decode(payload, type=AnyReplicationMsg)


@dataclass(slots=True)
class ReplicationStats:
    snapshots_sent: int = 0
    wal_chunks_sent: int = 0
    bytes_sent: int = 0


class ReplicationServer:
    """Async TCP server that streams SQLite snapshots and incremental WAL frames to Read-Replicas."""

    def __init__(
        self,
        router: ShardRouter,
        host: str = "127.0.0.1",
        port: int = 0,
        poll_interval_s: float = 0.05,
    ) -> None:
        self._router = router
        self._host = host
        self._port = port
        self._poll_interval_s = poll_interval_s
        self._server: asyncio.Server | None = None
        self._clients: set[asyncio.Task[None]] = set()
        self.stats = ReplicationStats()

    @property
    def port(self) -> int:
        if self._server is None or not self._server.sockets:
            return self._port
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._handle_client, self._host, self._port
        )

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
        for task in list(self._clients):
            task.cancel()
        if self._clients:
            await asyncio.gather(*self._clients, return_exceptions=True)
        self._clients.clear()
        if self._server is not None:
            await self._server.wait_closed()
            self._server = None

    def _export_snapshot_bytes(self, shard_id: int) -> bytes:
        shard = self._router.shards[shard_id]
        with tempfile.NamedTemporaryFile(suffix=".db", delete=True) as tmp:
            dst = apsw.Connection(tmp.name)
            try:
                src = apsw.Connection(str(shard.db_path), flags=apsw.SQLITE_OPEN_READONLY)
                try:
                    with dst.backup("main", src, "main") as b:
                        while not b.done:
                            b.step(128)
                finally:
                    src.close()
            finally:
                dst.close()
            return Path(tmp.name).read_bytes()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._clients.add(task)
        try:
            hello = await _read_frame(reader)
            if not isinstance(hello, HelloMsg):
                return
            shard_id = hello.shard_id
            if shard_id < 0 or shard_id >= len(self._router.shards):
                return

            wal_path = Path(f"{self._router.shards[shard_id].db_path}-wal")
            last_offset = hello.wal_offset
            last_salt1 = hello.salt1
            last_salt2 = hello.salt2

            # Send initial snapshot if replica has no state or WAL salt changed
            hdr = _read_wal_header(wal_path)
            if last_offset == 0 or hdr is None or hdr[1] != last_salt1 or hdr[2] != last_salt2:
                snap_bytes = await asyncio.to_thread(self._export_snapshot_bytes, shard_id)
                hdr_after = _read_wal_header(wal_path)
                s1, s2 = (hdr_after[1], hdr_after[2]) if hdr_after else (0, 0)
                msg = SnapshotMsg(
                    shard_id=shard_id,
                    data=snap_bytes,
                    wal_offset=_WAL_HEADER_SIZE if hdr_after else 0,
                    salt1=s1,
                    salt2=s2,
                )
                frame = _encode_frame(msg)
                writer.write(frame)
                await writer.drain()
                self.stats.snapshots_sent += 1
                self.stats.bytes_sent += len(frame)
                last_offset = msg.wal_offset
                last_salt1 = s1
                last_salt2 = s2

            # Stream incremental WAL frames
            while True:
                await asyncio.sleep(self._poll_interval_s)
                hdr = _read_wal_header(wal_path)
                if hdr is None:
                    continue
                size, s1, s2, raw_hdr = hdr
                if s1 != last_salt1 or s2 != last_salt2 or size < last_offset:
                    # WAL was truncated/reset; send a fresh snapshot
                    snap_bytes = await asyncio.to_thread(self._export_snapshot_bytes, shard_id)
                    msg = SnapshotMsg(
                        shard_id=shard_id,
                        data=snap_bytes,
                        wal_offset=_WAL_HEADER_SIZE,
                        salt1=s1,
                        salt2=s2,
                    )
                    frame = _encode_frame(msg)
                    writer.write(frame)
                    await writer.drain()
                    self.stats.snapshots_sent += 1
                    self.stats.bytes_sent += len(frame)
                    last_offset = _WAL_HEADER_SIZE
                    last_salt1 = s1
                    last_salt2 = s2
                    continue

                if size > last_offset:
                    with wal_path.open("rb") as f:
                        f.seek(last_offset)
                        chunk = f.read(size - last_offset)
                    if chunk:
                        msg_wal = WalFramesMsg(
                            shard_id=shard_id,
                            offset=last_offset,
                            salt1=s1,
                            salt2=s2,
                            frames=chunk,
                            wal_header=raw_hdr if last_offset == _WAL_HEADER_SIZE else b"",
                        )
                        frame = _encode_frame(msg_wal)
                        writer.write(frame)
                        await writer.drain()
                        self.stats.wal_chunks_sent += 1
                        self.stats.bytes_sent += len(frame)
                        last_offset += len(chunk)
        except (asyncio.CancelledError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            if task is not None:
                self._clients.discard(task)


class ReplicationClient:
    """Async Read-Replica client that applies snapshots and WAL frames from a Primary."""

    def __init__(
        self,
        replica_dir: str | Path,
        host: str,
        port: int,
        shard_id: int = 0,
    ) -> None:
        self._replica_dir = Path(replica_dir)
        self._replica_dir.mkdir(parents=True, exist_ok=True)
        self._host = host
        self._port = port
        self._shard_id = shard_id
        self.db_path = self._replica_dir / f"shard_{shard_id}.db"
        self._wal_path = Path(f"{self.db_path}-wal")
        self._task: asyncio.Task[None] | None = None
        self._synced_event = asyncio.Event()
        self.snapshots_applied = 0
        self.wal_chunks_applied = 0

    async def start(self) -> None:
        if self._task is not None:
            return
        self._task = asyncio.create_task(self._run(), name=f"replica-{self._shard_id}")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def wait_initial_sync(self, timeout: float = 5.0) -> None:
        await asyncio.wait_for(self._synced_event.wait(), timeout=timeout)

    def _apply_snapshot(self, msg: SnapshotMsg) -> None:
        tmp = self.db_path.with_suffix(".db.tmp")
        tmp.write_bytes(msg.data)
        tmp.replace(self.db_path)
        for sidecar in (self._wal_path, Path(f"{self.db_path}-shm")):
            if sidecar.exists():
                sidecar.unlink()
        self.snapshots_applied += 1

    def _apply_wal_frames(self, msg: WalFramesMsg) -> None:
        mode = "r+b" if self._wal_path.exists() else "w+b"
        with self._wal_path.open(mode) as f:
            if msg.wal_header:
                f.seek(0)
                f.write(msg.wal_header)
            f.seek(msg.offset)
            f.write(msg.frames)
            f.flush()
        self.wal_chunks_applied += 1

    async def _run(self) -> None:
        reader, writer = await asyncio.open_connection(self._host, self._port)
        try:
            hello = HelloMsg(shard_id=self._shard_id, wal_offset=0, salt1=0, salt2=0)
            writer.write(_encode_frame(hello))
            await writer.drain()

            while True:
                msg = await _read_frame(reader)
                if msg is None:
                    break
                if isinstance(msg, SnapshotMsg):
                    await asyncio.to_thread(self._apply_snapshot, msg)
                    self._synced_event.set()
                elif isinstance(msg, WalFramesMsg):
                    await asyncio.to_thread(self._apply_wal_frames, msg)
        except asyncio.CancelledError:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
