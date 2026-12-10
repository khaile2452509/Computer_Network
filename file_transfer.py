from __future__ import annotations

import asyncio
from collections.abc import Iterator
import hashlib
import os
from pathlib import Path
import random
import time
from typing import BinaryIO

from protocol import (
    Address, CHAT_STREAM, FILE_CHUNK_SIZE, MAX_FILE_SIZE, Message, MessageType, Packet,
    encode_message,
)
from reliable_udp import ReliableUDP, StreamKey

COMPLETION_TIMEOUT = 60.0
INCOMING_IDLE_TIMEOUT = 120.0
COMPLETED_RETENTION = 300.0


class FileMetadata:
    def __init__(
        self, file_id: int, filename: str, total_size: int, total_chunks: int,
        checksum: str, sender: str, receiver: str,
    ) -> None:
        self.file_id = file_id
        self.filename = filename
        self.total_size = total_size
        self.total_chunks = total_chunks
        self.checksum = checksum
        self.sender = sender
        self.receiver = receiver


class FileTransferManager:
    outgoing: dict[StreamKey, FileMetadata]
    incoming: dict[StreamKey, FileMetadata]
    staging: dict[StreamKey, BinaryIO]
    completed: dict[StreamKey, float]

    def __init__(self, transport: ReliableUDP, download_dir: Path) -> None:
        self.transport = transport
        self.download_dir = download_dir
        self.download_dir.mkdir(parents=True, exist_ok=True)
        self.outgoing = {}
        self.incoming = {}
        self.staging = {}
        self.completed = {}
        self.received_chunks: dict[StreamKey, int] = {}
        self.last_activity: dict[StreamKey, float] = {}
        self.waiters: dict[StreamKey, asyncio.Future] = {}

    def progress(self) -> list[dict]:
        rows = []
        for key, metadata in self.outgoing.items():
            sender = self.transport.senders.get(key)
            if sender is None:
                done = 0
            else:
                done = max(0, sender.buffer.base - 1)
            rows.append({"direction": "send", "file": metadata.filename, "peer": metadata.receiver,
                         "done": min(done, metadata.total_chunks), "total": metadata.total_chunks})
        for key, metadata in self.incoming.items():
            rows.append({"direction": "receive", "file": metadata.filename, "peer": metadata.sender,
                         "done": self.received_chunks.get(key, 0), "total": metadata.total_chunks})
        return rows

    def prepare_metadata(self, path: Path, sender: str, receiver: str) -> FileMetadata | None:
        total_size = path.stat().st_size
        if total_size > MAX_FILE_SIZE:
            print(f"File is larger than 50 MiB: {path}")
            return None
        return FileMetadata(
            file_id=random.randrange(CHAT_STREAM + 1, 2 ** 32),
            filename=path.name,
            total_size=total_size,
            total_chunks=count_chunks(total_size),
            checksum=sha256_of(path),
            sender=sender,
            receiver=receiver,
        )

    def iter_chunks(self, path: Path) -> Iterator[bytes]:
        with path.open("rb") as file:
            while chunk := file.read(FILE_CHUNK_SIZE):
                yield chunk

    async def send_file(
        self, peer: Address, session: int, path: Path, sender: str, receiver: str,
    ) -> str | None:
        metadata = await asyncio.to_thread(self.prepare_metadata, path, sender, receiver)
        if metadata is None:
            return "File is larger than 50 MiB"
        file_id = metadata.file_id
        key = (peer, session, file_id)
        self.outgoing[key] = metadata
        waiter = asyncio.get_running_loop().create_future()
        self.waiters[key] = waiter

        payload = encode_message(MessageType.FILE, metadata_to_fields(metadata))
        if payload is None:
            return "File name is too long"
        await self.transport.send(peer, session, file_id, MessageType.FILE, payload)

        stream = self.transport.get_sender(key)
        for number, chunk in enumerate(self.iter_chunks(path), start=1):
            if waiter.done():
                break
            await stream.wait_for_space()
            if stream.failed:
                break
            await self.transport.send(
                peer, session, file_id, MessageType.FILE_CHUNK, chunk,
                eof=number == metadata.total_chunks,
            )

        await stream.wait_drained()
        error = await self.wait_completed(key, COMPLETION_TIMEOUT)

        del self.outgoing[key]
        del self.waiters[key]
        self.completed[key] = time.monotonic()
        return error

    async def handle_metadata(self, peer: Address, session: int, fields: Message) -> None:
        file_id = fields["File_ID"]
        if not isinstance(file_id, int) or not 0 <= file_id <= 0xFFFFFFFF:
            print(f"Invalid File_ID from {peer}: {file_id}")
            return

        key = (peer, session, file_id)
        if key in self.incoming or key in self.completed:
            return

        error = metadata_error(fields)
        if error is None and not os.access(self.download_dir, os.W_OK):
            error = f"Cannot write to {self.download_dir}"
        if error is not None:
            await self.reject_incoming(key, f"Invalid metadata: {error}")
            return

        metadata = metadata_from_fields(fields)
        staging = self.temp_path(file_id).open("wb")

        self.incoming[key] = metadata
        self.staging[key] = staging
        self.received_chunks[key] = 0
        self.last_activity[key] = time.monotonic()

        if metadata.total_chunks == 0:
            await self.finish_receive(key)

    async def handle_chunk(
        self, peer: Address, packet: Packet, file_id: int, data: bytes,
    ) -> None:
        key = (peer, packet.session, file_id)
        staging = self.staging.get(key)
        if staging is None:
            return

        staging.write(data)

        self.received_chunks[key] += 1
        self.last_activity[key] = time.monotonic()
        if packet.eof or self.received_chunks[key] >= self.incoming[key].total_chunks:
            await self.finish_receive(key)

    async def finish_receive(self, key: StreamKey) -> None:
        metadata = self.incoming[key]
        self.staging[key].close()
        temp_path = self.temp_path(metadata.file_id)

        if self.received_chunks[key] != metadata.total_chunks:
            error = "Wrong chunk count"
        elif temp_path.stat().st_size != metadata.total_size:
            error = "Wrong file size"
        elif await asyncio.to_thread(sha256_of, temp_path) != metadata.checksum:
            error = "SHA-256 mismatch"
        else:
            error = None

        if error:
            await self.reject_incoming(key, error)
            return

        destination = self.unique_destination(metadata.filename)
        os.replace(temp_path, destination)
        self.forget_incoming(key)
        self.completed[key] = time.monotonic()
        print(f"Received file: {destination}")
        await self.send_file_ack(key, "OK")

    async def handle_file_ack(self, key: StreamKey, fields: Message) -> None:
        waiter = self.waiters.get(key)
        if waiter is not None and not waiter.done():
            waiter.set_result(fields)
        if key in self.incoming and fields.get("Status") != "OK":
            await self.abort_transfer(key, str(fields.get("Reason")))

    async def wait_completed(self, key: StreamKey, timeout: float) -> str | None:
        fields = await asyncio.wait_for(self.waiters[key], timeout)
        if fields.get("Status") != "OK":
            return f"Receiver rejected file: {fields.get('Reason')}"
        return None

    async def abort_transfer(self, key: StreamKey, reason: str) -> None:
        print(f"File transfer {key[2]} aborted: {reason}")

        if key in self.outgoing:
            del self.outgoing[key]
            self.waiters.pop(key, None)
            await self.transport.release_stream(key)
            return

        metadata = self.incoming.get(key)
        if metadata is not None:
            self.staging[key].close()
            self.temp_path(metadata.file_id).unlink(missing_ok=True)
            self.forget_incoming(key)
        self.completed[key] = time.monotonic()

    async def cleanup_expired(self, now: float) -> None:
        for key, last_activity in list(self.last_activity.items()):
            if now - last_activity > INCOMING_IDLE_TIMEOUT:
                await self.abort_transfer(key, "Sender stopped responding")

        for key, finished_at in list(self.completed.items()):
            if now - finished_at > COMPLETED_RETENTION:
                del self.completed[key]
                await self.transport.release_stream(key)

    async def abort_all(self, reason: str) -> None:
        for key in list(self.incoming):
            await self.abort_transfer(key, reason)
        for key in list(self.outgoing):
            await self.handle_file_ack(key, {"Status": "FAILED", "Reason": reason})

    async def reject_incoming(self, key: StreamKey, reason: str) -> None:
        await self.send_file_ack(key, "FAILED", reason)
        await self.abort_transfer(key, reason)

    async def send_file_ack(self, key: StreamKey, status: str, reason: str = "") -> None:
        peer, session, file_id = key
        payload = encode_message(
            MessageType.ACK_FILE, {"File_ID": file_id, "Status": status, "Reason": reason},
        )
        await self.transport.send(peer, session, file_id, MessageType.ACK_FILE, payload)

    def forget_incoming(self, key: StreamKey) -> None:
        del self.incoming[key]
        del self.staging[key]
        del self.received_chunks[key]
        del self.last_activity[key]

    def temp_path(self, file_id: int) -> Path:
        return self.download_dir / f".{file_id}.part"

    def unique_destination(self, filename: str) -> Path:
        destination = self.download_dir / filename
        number = 1
        while destination.exists():
            destination = self.download_dir / f"{Path(filename).stem} ({number}){Path(filename).suffix}"
            number += 1
        return destination


def count_chunks(total_size: int) -> int:
    return (total_size + FILE_CHUNK_SIZE - 1) // FILE_CHUNK_SIZE


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        while chunk := file.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def metadata_to_fields(metadata: FileMetadata) -> Message:
    return {
        "File_ID": metadata.file_id,
        "FileName": metadata.filename,
        "Total_size": metadata.total_size,
        "Total_Chunk": metadata.total_chunks,
        "CheckSum": metadata.checksum,
        "Sender": metadata.sender,
        "Receiver": metadata.receiver,
    }


def metadata_error(fields: Message) -> str | None:
    missing = [name for name in ("FileName", "Total_size", "Total_Chunk", "CheckSum", "Sender", "Receiver")
               if name not in fields]
    if missing:
        return f"Missing fields: {', '.join(missing)}"

    filename = fields["FileName"]
    total_size = fields["Total_size"]
    total_chunks = fields["Total_Chunk"]
    if (not isinstance(filename, str) or filename in ("", ".", "..")
            or "/" in filename or "\\" in filename or "\0" in filename):
        return f"Unsafe file name: {filename!r}"
    if not isinstance(total_size, int) or not 0 <= total_size <= MAX_FILE_SIZE:
        return f"Invalid file size: {total_size}"
    if total_chunks != count_chunks(total_size):
        return f"Invalid chunk count: {total_chunks}"
    return None


def metadata_from_fields(fields: Message) -> FileMetadata:
    filename = fields["FileName"]
    total_size = fields["Total_size"]
    total_chunks = fields["Total_Chunk"]
    return FileMetadata(
        file_id=fields["File_ID"],
        filename=filename,
        total_size=total_size,
        total_chunks=total_chunks,
        checksum=str(fields["CheckSum"]),
        sender=fields["Sender"],
        receiver=fields["Receiver"],
    )
