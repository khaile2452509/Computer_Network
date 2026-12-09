from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
import shlex
import socket
import time

from file_transfer import FileTransferManager
from log_file import start_log_file
from protocol import (
    Address, CHAT_STREAM, CONTROL_STREAM, Message, MessageType, Packet, decode_message,
    encode_message,
)
from reliable_udp import MessageAssembler, ReliableUDP
from security import PayloadCipher, load_key

AUTH_TIMEOUT = 10.0
LOGOUT_TIMEOUT = 2.0
HEARTBEAT_INTERVAL = 5.0
SERVER_TIMEOUT = 30.0


class CollaborationClient:
    """A peer: logs in to the tracker, then chats and sends files directly to other peers."""

    def __init__(self, server_address: Address, download_dir: Path, key: bytes | None = None) -> None:
        host, port = server_address
        self.server_address = (socket.gethostbyname(host), port)
        self.download_dir = download_dir
        self.key = key or load_key()
        self.session_id: int | None = None
        self.username = ""
        self.active_users: list[str] = []
        self.peers: dict[str, Address] = {}
        self.messages: list[Message] = []
        self.errors: list[Message] = []
        self.next_msg_id = 0
        self.last_server_seen = 0.0
        self.assembler = MessageAssembler()
        self.heartbeat_task: asyncio.Task | None = None

    async def connect(self, username: str, token: str) -> None:
        self.username = username
        self.transport = ReliableUDP(("0.0.0.0", 0), PayloadCipher(self.key), self.handle_delivery)
        self.files = FileTransferManager(self.transport, self.download_dir)
        await self.transport.start()

        self.auth_waiter = asyncio.get_running_loop().create_future()
        payload = encode_message(MessageType.AUTH, {"Username": username, "Token": token})
        await self.transport.send(self.server_address, 0, CONTROL_STREAM, MessageType.AUTH, payload)

        done, _ = await asyncio.wait({self.auth_waiter}, timeout=AUTH_TIMEOUT)
        if not done:
            await self.transport.close()
            raise ConnectionError(f"No AUTH_ACK from server {self.server_address}")
        fields = self.auth_waiter.result()
        if fields["Status"] != "OK":
            await self.transport.close()
            raise PermissionError(f"Login failed: {fields['Status']}")

        self.session_id = fields["Session_ID"]
        self.last_server_seen = time.monotonic()
        self.heartbeat_task = asyncio.create_task(self.heartbeat_loop())

    async def send_message(self, text: str, receiver: str = "ALL", channel: str = "general") -> None:
        """Send straight to the receiver, or to every peer for ALL. The tracker never sees it."""
        session_id = self.require_session()
        self.next_msg_id += 1
        payload = encode_message(MessageType.MSG, {
            "Msg_ID": self.next_msg_id, "Sender": self.username, "Receiver": receiver,
            "Channel": channel, "Text": text,
        })
        if not payload:
            raise ValueError("Message is too long")

        if receiver == "ALL":
            targets = [address for name, address in self.peers.items() if name != self.username]
        elif receiver in self.peers:
            targets = [self.peers[receiver]]
        else:
            self.errors.append({"Error_Code": "USER_NOT_FOUND", "Message": f"{receiver} is not online"})
            print(f"Error USER_NOT_FOUND: {receiver} is not online")
            return
        for address in targets:
            await self.transport.send(address, session_id, CHAT_STREAM, MessageType.MSG, payload)

    async def send_file(self, path: Path, receiver: str) -> None:
        session_id = self.require_session()
        if receiver not in self.peers:
            raise ValueError(f"{receiver} is not online")
        await self.files.send_file(self.peers[receiver], session_id, path, self.username, receiver)

    def require_session(self) -> int:
        if self.session_id is None:
            raise ConnectionError("Not connected")
        return self.session_id

    async def handle_delivery(self, packet: Packet, stream_id: int, data: bytes, peer: Address) -> None:
        if peer == self.server_address:
            self.last_server_seen = time.monotonic()
            await self.handle_tracker_packet(packet, stream_id, data, peer)
        elif peer in self.peers.values():
            await self.handle_peer_packet(packet, stream_id, data, peer)

    async def handle_tracker_packet(self, packet: Packet, stream_id: int, data: bytes, peer: Address) -> None:
        fields = self.decode(packet, stream_id, data, peer)
        if fields is None:
            return
        if packet.msg_type == MessageType.AUTH_ACK and not self.auth_waiter.done():
            self.auth_waiter.set_result(fields)
        elif packet.msg_type == MessageType.USER_LIST:
            self.active_users = fields["Users"]
            peers = {name: tuple(address) for name, address in fields["Peers"].items()}
            for gone in set(self.peers.values()) - set(peers.values()):
                await self.transport.release_session(gone, self.session_id)
            self.peers = peers

    async def handle_peer_packet(self, packet: Packet, stream_id: int, data: bytes, peer: Address) -> None:
        if packet.msg_type == MessageType.FILE_CHUNK:
            await self.files.handle_chunk(peer, packet, stream_id, data)
            return
        fields = self.decode(packet, stream_id, data, peer)
        if fields is None:
            return

        if packet.msg_type == MessageType.ACK_FILE:
            await self.files.handle_file_ack((peer, packet.session, stream_id), fields)
        elif self.peers.get(fields.get("Sender")) != peer:
            return  # Sender name does not match the address the tracker registered for it.
        elif packet.msg_type == MessageType.MSG:
            self.messages.append(fields)
            label = "private" if fields["Receiver"] != "ALL" else "all"
            print(f"[{label}] {fields['Sender']}: {fields['Text']}")
        elif packet.msg_type == MessageType.FILE:
            await self.files.handle_metadata(peer, packet.session, fields)

    def decode(self, packet: Packet, stream_id: int, data: bytes, peer: Address) -> Message | None:
        whole = self.assembler.add((peer, packet.session, stream_id), data, packet.eof)
        return None if whole is None else decode_message(packet.msg_type, whole)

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
    parser.add_argument("--downloads", type=Path, default=Path("downloads"))
    args = parser.parse_args()
    start_log_file(f"client_{args.username}")

    client = CollaborationClient((args.host, args.port), args.downloads / args.username)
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
