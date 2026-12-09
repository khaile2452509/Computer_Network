from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
import shlex
import socket
import time
import zlib

from file_transfer import FileTransferManager
from log_file import start_log_file
from protocol import (
    Address, CHAT_STREAM, CONTROL_STREAM, Message, MessageType, Packet, decode_message,
    encode_message, parse_addresses,
)
from reliable_udp import MessageAssembler, ReliableUDP
from security import PayloadCipher, load_key

AUTH_TIMEOUT = 10.0
LOGOUT_TIMEOUT = 2.0
HEARTBEAT_INTERVAL = 5.0
SERVER_TIMEOUT = 30.0


class CollaborationClient:
    transport: ReliableUDP
    files: FileTransferManager
    session_id: int | None
    username: str
    active_users: list[str]

    def __init__(self, servers: list[Address], download_dir: Path, key: bytes | None = None) -> None:
        self.servers = [(socket.gethostbyname(host), port) for host, port in servers]
        self.server_address = self.servers[0]
        self.download_dir = download_dir
        self.key = key or load_key()
        self.session_id = None
        self.username = ""
        self.active_users = []
        self.messages: list[Message] = []
        self.errors: list[Message] = []
        self.next_msg_id = 0
        self.last_server_seen = 0.0
        self.assembler = MessageAssembler()
        self.auth_waiter: asyncio.Future | None = None
        self.heartbeat_task: asyncio.Task | None = None

    async def connect(self, username: str, token: str) -> None:
        self.username = username
        start = zlib.crc32(username.encode()) % len(self.servers)
        for server in self.servers[start:] + self.servers[:start]:
            self.server_address = server
            fields = await self.authenticate(username, token)
            if fields["Status"] not in ("NO_ANSWER", "SERVER_FULL"):
                break

        if fields["Status"] == "NO_ANSWER":
            raise ConnectionError(f"No AUTH_ACK from servers {self.servers}")
        if fields["Status"] != "OK":
            raise PermissionError(f"Login failed: {fields['Status']}")

        self.session_id = fields["Session_ID"]
        self.last_server_seen = time.monotonic()
        self.heartbeat_task = asyncio.create_task(self.heartbeat_loop())

    async def authenticate(self, username: str, token: str) -> Message:
        self.transport = ReliableUDP(("0.0.0.0", 0), PayloadCipher(self.key), self.handle_delivery)
        self.files = FileTransferManager(self.transport, self.download_dir)
        await self.transport.start()

        self.auth_waiter = asyncio.get_running_loop().create_future()
        payload = encode_message(MessageType.AUTH, {"Username": username, "Token": token})
        await self.transport.send(self.server_address, 0, CONTROL_STREAM, MessageType.AUTH, payload)

        done, _ = await asyncio.wait({self.auth_waiter}, timeout=AUTH_TIMEOUT)
        fields = self.auth_waiter.result() if done else {"Status": "NO_ANSWER"}
        if fields["Status"] != "OK":
            await self.transport.close()
        return fields

    async def send_message(self, text: str, receiver: str = "ALL") -> None:
        session_id = self.require_session()
        self.next_msg_id += 1
        payload = encode_message(MessageType.MSG, {
            "Msg_ID": self.next_msg_id, "Sender": self.username, "Receiver": receiver, "Text": text,
        })
        if payload is None:
            raise ValueError("Message is too long")
        await self.transport.send(self.server_address, session_id, CHAT_STREAM, MessageType.MSG, payload)

    async def send_file(self, path: Path, receiver: str) -> None:
        session_id = self.require_session()
        await self.files.send_file(self.server_address, session_id, path, self.username, receiver)

    def require_session(self) -> int:
        if self.session_id is None:
            raise ConnectionError("Not connected")
        return self.session_id

    async def handle_delivery(
        self, packet: Packet, stream_id: int, data: bytes, peer: Address,
    ) -> None:
        if peer != self.server_address:
            return
        self.last_server_seen = time.monotonic()

        if packet.msg_type == MessageType.FILE_CHUNK:
            await self.files.handle_chunk(peer, packet, stream_id, data)
            return

        whole = self.assembler.add((peer, packet.session, stream_id), data, packet.eof)
        if whole is None:
            return
        fields = decode_message(packet.msg_type, whole)
        if fields is None:
            return

        if packet.msg_type == MessageType.AUTH_ACK:
            if self.auth_waiter is not None and not self.auth_waiter.done():
                self.auth_waiter.set_result(fields)
        elif packet.msg_type == MessageType.USER_LIST:
            self.active_users = fields["Users"]
        elif packet.msg_type == MessageType.MSG:
            self.messages.append(fields)
            label = "private" if fields["Receiver"] != "ALL" else "all"
            print(f"[{label}] {fields['Sender']}: {fields['Text']}")
        elif packet.msg_type == MessageType.FILE:
            await self.files.handle_metadata(peer, packet.session, fields)
        elif packet.msg_type == MessageType.ACK_FILE:
            await self.files.handle_file_ack((peer, packet.session, stream_id), fields)
        elif packet.msg_type == MessageType.ERROR:
            self.errors.append(fields)
            print(f"Server error {fields['Error_Code']}: {fields['Message']}")

    async def set_presence(self, online: bool) -> None:
        payload = encode_message(MessageType.PRESENCE, {"Online": online})
        await self.transport.send(
            self.server_address, self.require_session(), CONTROL_STREAM,
            MessageType.PRESENCE, payload,
        )

    async def heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            now = time.monotonic()
            if now - self.last_server_seen > SERVER_TIMEOUT:
                print("Lost connection to server")
                await self.disconnect(notify=False)
                return
            try:
                payload = encode_message(
                    MessageType.HEARTBEAT, {"Sender": self.username, "Timestamp": time.time()},
                )
                await self.transport.send(
                    self.server_address, self.require_session(), CONTROL_STREAM,
                    MessageType.HEARTBEAT, payload,
                )
                await self.files.cleanup_expired(now)
            except (ConnectionError, ValueError) as e:
                print(f"Heartbeat failed: {e}")

    async def disconnect(self, notify: bool = True) -> None:
        if self.session_id is None:
            return
        session_id, self.session_id = self.session_id, None

        task = self.heartbeat_task
        self.heartbeat_task = None
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        await self.files.abort_all("Client disconnected")
        if notify:
            payload = encode_message(MessageType.LOGOUT, {"Username": self.username})
            try:
                await self.transport.send(
                    self.server_address, session_id, CONTROL_STREAM, MessageType.LOGOUT, payload,
                )
                stream = self.transport.get_sender((self.server_address, session_id, CONTROL_STREAM))
                await asyncio.wait_for(stream.wait_drained(), LOGOUT_TIMEOUT)
            except (ConnectionError, ValueError, asyncio.TimeoutError):
                pass
        await self.transport.close()


async def run_file_send(client: CollaborationClient, path: Path, receiver: str) -> None:
    try:
        await client.send_file(path, receiver)
        print(f"Sent {path.name} to {receiver}")
    except Exception as e:
        print(f"Send failed: {e}")


async def main() -> None:
    parser = argparse.ArgumentParser(description="Reliable UDP collaboration client")
    parser.add_argument("username")
    parser.add_argument("token")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--servers", default="")
    parser.add_argument("--downloads", type=Path, default=Path("downloads"))
    args = parser.parse_args()
    start_log_file(f"client_{args.username}")

    servers = parse_addresses(args.servers) or [(args.host, args.port)]
    client = CollaborationClient(servers, args.downloads / args.username)
    await client.connect(args.username, args.token)
    print("Commands: <text> | /msg USER TEXT | /send USER PATH | /users | /quit")

    tasks = set()
    try:
        while client.session_id is not None:
            line = (await asyncio.to_thread(input)).strip()
            if not line:
                continue
            if not line.startswith("/"):
                await client.send_message(line)
                continue

            parts = shlex.split(line)
            if parts[0] == "/quit":
                break
            elif parts[0] == "/users":
                print("Online:", ", ".join(client.active_users))
            elif parts[0] == "/msg" and len(parts) >= 3:
                await client.send_message(" ".join(parts[2:]), parts[1])
            elif parts[0] == "/send" and len(parts) == 3:
                task = asyncio.create_task(run_file_send(client, Path(parts[2]), parts[1]))
                tasks.add(task)
                task.add_done_callback(tasks.discard)
            else:
                print("Unknown command")
    except EOFError:
        pass
    finally:
        await client.disconnect()
        await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
