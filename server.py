from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
import random
import time

from log_file import start_log_file
from protocol import Address, CONTROL_STREAM, Message, MessageType, Packet, decode_message, encode_message
from reliable_udp import MessageAssembler, ReliableUDP
from security import PayloadCipher, load_key, verify_token

MAX_CLIENTS = 20
SESSION_TIMEOUT = 30.0
EXPIRE_INTERVAL = 1.0
FAILED_LOGIN_RETENTION = 30.0


@dataclass
class UserSession:
    username: str
    session_id: int
    address: Address
    last_seen: float


class TrackerServer:
    """Tracker: logs peers in and tells everyone who is online and at which IP:port."""

    def __init__(self, host: str, port: int, key: bytes | None = None) -> None:
        self.transport = ReliableUDP((host, port), PayloadCipher(key or load_key()), self.handle_delivery)
        self.sessions: dict[int, UserSession] = {}
        self.users: dict[str, int] = {}
        self.away: set[str] = set()
        self.assembler = MessageAssembler()
        self.failed_logins: dict[Address, float] = {}
        self.expire_task: asyncio.Task | None = None

    async def start(self) -> None:
        await self.transport.start()
        self.expire_task = asyncio.create_task(self.expire_sessions())
        print(f"Tracker listening on {self.transport.local_address}")

    async def handle_delivery(self, packet: Packet, stream_id: int, data: bytes, peer: Address) -> None:
        whole = self.assembler.add((peer, packet.session, stream_id), data, packet.eof)
        if whole is None:
            return
        fields = decode_message(packet.msg_type, whole)

        if packet.session == 0:
            if packet.msg_type == MessageType.AUTH:
                await self.handle_auth(peer, fields)
            return

        session = self.sessions.get(packet.session)
        if session is None or session.address != peer:
            await self.transport.release_session(peer, packet.session)
            return
        session.last_seen = time.monotonic()

        if packet.msg_type == MessageType.HEARTBEAT:
            await self.send_to(session, MessageType.HEARTBEAT, {"Sender": "server", "Timestamp": time.time()})
        elif packet.msg_type == MessageType.PRESENCE:
            if fields["Online"]:
                self.away.discard(session.username)
            else:
                self.away.add(session.username)
            await self.broadcast_user_list()
        elif packet.msg_type == MessageType.LOGOUT:
            await self.handle_logout(packet.session)

    async def handle_auth(self, peer: Address, fields: Message) -> None:
        """The peer registers with its UDP address: the source of this AUTH packet."""
        username, token = fields["Username"], fields["Token"]
        session_id = 0
        status = "OK"

        if not isinstance(username, str) or not isinstance(token, str) or not verify_token(username, token):
            status = "INVALID_CREDENTIALS"
        elif username in self.users:
            existing = self.sessions[self.users[username]]
            if existing.address == peer:
                session_id = existing.session_id
            else:
                status = "ALREADY_ONLINE"
        elif len(self.sessions) >= MAX_CLIENTS:
            status = "SERVER_FULL"
        else:
            session_id = self.new_session_id()
            self.sessions[session_id] = UserSession(username, session_id, peer, time.monotonic())
            self.users[username] = session_id

        if status != "OK":
            self.failed_logins[peer] = time.monotonic()
        reply = encode_message(
            MessageType.AUTH_ACK, {"Username": str(username), "Session_ID": session_id, "Status": status},
        )
        await self.transport.send(peer, 0, CONTROL_STREAM, MessageType.AUTH_ACK, reply)
        if status == "OK":
            print(f"{username} logged in from {peer}")
            await self.broadcast_user_list()

    def new_session_id(self) -> int:
        while True:
            session_id = random.randrange(1, 2 ** 32)
            if session_id not in self.sessions:
                return session_id

    async def handle_logout(self, session_id: int) -> None:
        session = self.sessions.pop(session_id, None)
        if session is None:
            return
        del self.users[session.username]
        self.away.discard(session.username)
        await self.transport.release_session(session.address, session_id)
        await self.transport.release_session(session.address, 0)
        print(f"{session.username} logged out")
        await self.broadcast_user_list()

    async def broadcast_user_list(self) -> None:
        """Users: who to show as online. Peers: where to reach every logged-in user, away included."""
        fields = {
            "Users": sorted(set(self.users) - self.away),
            "Peers": {s.username: list(s.address) for s in self.sessions.values()},
            "Timestamp": time.time(),
        }
        for session in list(self.sessions.values()):
            await self.send_to(session, MessageType.USER_LIST, fields)

    async def expire_sessions(self) -> None:
        while True:
            await asyncio.sleep(EXPIRE_INTERVAL)
            now = time.monotonic()
            try:
                for session_id, session in list(self.sessions.items()):
                    if now - session.last_seen > SESSION_TIMEOUT:
                        print(f"{session.username} timed out")
                        await self.handle_logout(session_id)

                for peer, failed_at in list(self.failed_logins.items()):
                    if now - failed_at > FAILED_LOGIN_RETENTION:
                        del self.failed_logins[peer]
                        await self.transport.release_session(peer, 0)
            except Exception as e:
                print(f"Expiry error: {e}")

    async def send_to(self, session: UserSession, msg_type: MessageType, fields: Message) -> None:
        payload = encode_message(msg_type, fields)
        try:
            await self.transport.send(session.address, session.session_id, CONTROL_STREAM, msg_type, payload)
        except (ConnectionError, ValueError) as e:
            print(f"Cannot reach {session.username}: {e}")

    async def stop(self) -> None:
        if self.expire_task:
            self.expire_task.cancel()
            await asyncio.gather(self.expire_task, return_exceptions=True)
        await self.transport.close()


async def main() -> None:
    parser = argparse.ArgumentParser(description="Tracker server for the P2P chat")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=9000)
    args = parser.parse_args()
    start_log_file(f"server_{args.port}")

    server = TrackerServer(args.host, args.port)
    await server.start()
    try:
        await asyncio.Event().wait()
    finally:
        await server.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
