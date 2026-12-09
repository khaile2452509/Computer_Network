from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import random
import shlex
import socket
import time

from file_transfer import FileTransferManager
from protocol import (
    Address, CHAT_STREAM, CONTROL_STREAM, Message, MessageType, Packet, decode_message, encode_message,
)
from reliable_udp import MessageAssembler, ReliableUDP
from security import PayloadCipher, load_key

HEARTBEAT_INTERVAL = 5.0
PEER_SILENCE = 15.0
TRACKER_EVERY = 3
TRACKER_TIMEOUT = 15.0
TRACKER_HOST = "tracker.local"


class CollaborationClient:

    def __init__(self, tracker_address: Address, download_dir: Path, key: bytes | None = None) -> None:
        host, port = tracker_address
        self.tracker_address = (socket.gethostbyname(host), port)
        self.download_dir = download_dir
        self.key = key or load_key()
        self.session_id: int | None = None
        self.tracker_session = ""
        self.username = ""
        self.away = False
        self.peers: dict[str, Address] = {}
        self.last_heard: dict[str, float] = {}
        self.remote_away: set[str] = set()
        self.refresh_task: asyncio.Task | None = None
        self.messages: list[Message] = []
        self.errors: list[Message] = []
        self.next_msg_id = 0
        self.assembler = MessageAssembler()
        self.heartbeat_task: asyncio.Task | None = None

    async def connect(self, username: str, token: str) -> None:
        self.username = username
        self.transport = ReliableUDP(("0.0.0.0", 0), PayloadCipher(self.key), self.handle_delivery)
        self.files = FileTransferManager(self.transport, self.download_dir)
        await self.transport.start()

        try:
            status, fields = await self.tracker("POST", "/login", {
                "username": username, "token": token, **self.my_address(),
            })
        except OSError as e:
            await self.transport.close()
            raise ConnectionError(f"Cannot reach tracker {self.tracker_address}: {e}") from None
        if status != 200:
            await self.transport.close()
            raise PermissionError(f"Login failed: {fields.get('error')}")

        self.tracker_session = fields["session"]
        self.session_id = random.randrange(1, 2 ** 32)
        await self.update_peers(fields)
        await self.send_heartbeat()
        self.heartbeat_task = asyncio.create_task(self.heartbeat_loop())

    def my_address(self) -> dict:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(self.tracker_address)
            ip = probe.getsockname()[0]
        return {"ip": ip, "port": self.transport.local_address[1]}

    async def tracker(self, method: str, path: str, fields: dict | None = None) -> tuple[int, dict]:
        return await asyncio.to_thread(self.tracker_request, method, path, fields or {})

    def tracker_request(self, method: str, path: str, fields: dict) -> tuple[int, dict]:
        body = json.dumps(fields).encode()
        head = (f"{method} {path} HTTP/1.1\r\nHost: {TRACKER_HOST}\r\n"
                f"Authorization: Bearer {self.tracker_session}\r\n"
                f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n")
        with socket.create_connection(self.tracker_address, timeout=TRACKER_TIMEOUT) as conn:
            conn.sendall(head.encode() + body)
            response = b""
            while chunk := conn.recv(4096):
                response += chunk
        if not response:
            raise ConnectionError("empty reply from tracker")
        status_line, _, rest = response.partition(b"\r\n")
        payload = rest.partition(b"\r\n\r\n")[2]
        fields = json.loads(payload) if payload.startswith(b"{") else {"error": payload.decode(errors="replace")}
        return int(status_line.split()[1]), fields

    async def update_peers(self, fields: Message) -> None:
        peers = {name: tuple(address) for name, address in fields["peers"].items()}
        for gone in set(self.peers.values()) - set(peers.values()):
            await self.transport.release_session(gone, self.session_id)
        self.peers = peers

    @property
    def active_users(self) -> list[str]:
        now = time.monotonic()
        return sorted(name for name in self.peers if name == self.username or (
            now - self.last_heard.get(name, -PEER_SILENCE) < PEER_SILENCE and name not in self.remote_away))

    async def heartbeat_loop(self) -> None:
        tick = 0
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            await self.send_heartbeat()
            tick += 1
            if tick % TRACKER_EVERY == 0:
                await self.submit_info()
            await self.files.cleanup_expired(time.monotonic())

    async def send_heartbeat(self) -> None:
        if self.session_id is None:
            return
        payload = encode_message(MessageType.HEARTBEAT, {"Sender": self.username, "Online": not self.away})
        for name, address in list(self.peers.items()):
            if name != self.username:
                await self.transport.send(address, self.session_id, CONTROL_STREAM, MessageType.HEARTBEAT, payload)

    def refresh_soon(self) -> None:
        if self.refresh_task is None or self.refresh_task.done():
            self.refresh_task = asyncio.create_task(self.greet_new_peers())

    async def greet_new_peers(self) -> None:
        await self.submit_info()
        await self.send_heartbeat()

    async def submit_info(self) -> None:
        try:
            status, fields = await self.tracker("POST", "/submit-info", {**self.my_address(), "online": not self.away})
        except OSError as e:
            print(f"Tracker unreachable, chatting with known peers continues: {e}")
            return
        if status == 401:
            print("Tracker session ended (logged in elsewhere or expired)")
            await self.disconnect(notify=False)
        elif status == 200:
            await self.update_peers(fields)

    async def set_presence(self, online: bool) -> None:
        self.away = not online
        await self.send_heartbeat()

    async def send_message(self, text: str, receiver: str = "ALL", channel: str = "general") -> None:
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
        if peer not in self.peers.values():
            if packet.msg_type == MessageType.HEARTBEAT:
                self.refresh_soon()
            return
        if packet.msg_type == MessageType.FILE_CHUNK:
            await self.files.handle_chunk(peer, packet, stream_id, data)
            return
        whole = self.assembler.add((peer, packet.session, stream_id), data, packet.eof)
        if whole is None:
            return
        fields = decode_message(packet.msg_type, whole)

        if packet.msg_type == MessageType.ACK_FILE:
            await self.files.handle_file_ack((peer, packet.session, stream_id), fields)
        elif self.peers.get(fields.get("Sender")) != peer:
            return
        elif packet.msg_type == MessageType.MSG:
            self.messages.append(fields)
            label = "private" if fields["Receiver"] != "ALL" else "all"
            print(f"[{label}] {fields['Sender']}: {fields['Text']}")
        elif packet.msg_type == MessageType.FILE:
            await self.files.handle_metadata(peer, packet.session, fields)
        elif packet.msg_type == MessageType.HEARTBEAT:
            self.last_heard[fields["Sender"]] = time.monotonic()
            if fields["Online"]:
                self.remote_away.discard(fields["Sender"])
            else:
                self.remote_away.add(fields["Sender"])

    async def disconnect(self, notify: bool = True) -> None:
        if self.session_id is None:
            return
        self.session_id = None

        task, self.heartbeat_task = self.heartbeat_task, None
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        await self.files.abort_all("Client disconnected")
        if notify:
            try:
                await self.tracker("POST", "/logout")
            except OSError as e:
                print(f"Logout not delivered: {e}")
        await self.transport.close()


async def run_file_send(client: CollaborationClient, path: Path, receiver: str) -> None:
    if receiver not in client.peers:
        print(f"Send failed: {receiver} is not online")
    elif not path.is_file():
        print(f"Send failed: file not found: {path}")
    else:
        await client.send_file(path, receiver)
        print(f"Sent {path.name} to {receiver}")


async def main() -> None:
    parser = argparse.ArgumentParser(description="P2P chat client (tracker reached through the proxy)")
    parser.add_argument("username")
    parser.add_argument("token")
    parser.add_argument("--host", default="127.0.0.1", help="proxy (load balancer) IP")
    parser.add_argument("--port", type=int, default=8080, help="proxy port")
    parser.add_argument("--downloads", type=Path, default=Path("downloads"))
    args = parser.parse_args()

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
