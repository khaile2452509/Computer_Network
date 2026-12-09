from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
import random
import time

from log_file import start_log_file
from protocol import (
    Address, CHAT_STREAM, CONTROL_STREAM, Message, MessageType, Packet, decode_message,
    encode_message, parse_addresses,
)
from reliable_udp import MessageAssembler, ReliableUDP, StreamKey
from security import PayloadCipher, load_key, verify_token

MAX_CLIENTS = 20
SESSION_TIMEOUT = 30.0
EXPIRE_INTERVAL = 1.0
STREAM_RETENTION = 30.0
PEER_SYNC_INTERVAL = 5.0


@dataclass
class UserSession:
    username: str
    session_id: int
    address: Address
    last_seen: float
    seen_messages: set = field(default_factory=set)


@dataclass
class PeerLink:
    session: UserSession
    incarnation: int
    users: set[str] = field(default_factory=set)
    logged_in: set[str] = field(default_factory=set)


class CollaborationServer:
    transport: ReliableUDP
    sessions: dict[int, UserSession]
    users: dict[str, int]

    def __init__(
        self, host: str, port: int, key: bytes | None = None, peers: list[Address] | None = None,
    ) -> None:
        cipher = PayloadCipher(key or load_key())
        self.peers: set[Address] = set(peers or [])
        self.incarnation = random.randrange(1, 2 ** 32)
        self.links: dict[Address, PeerLink] = {}
        self.peer_incarnations: dict[Address, int] = {}
        self.last_peer_sync = 0.0
        self.transport = ReliableUDP((host, port), cipher, self.handle_delivery)
        self.sessions = {}
        self.users = {}
        self.away: set[str] = set()
        self.assembler = MessageAssembler()
        self.routes: dict[tuple[int, int], int] = {}
        self.finished_streams: dict[StreamKey, float] = {}
        self.failed_logins: dict[Address, float] = {}
        self.expire_task: asyncio.Task | None = None

    @property
    def address(self) -> Address:
        return self.transport.local_address

    async def start(self) -> None:
        await self.transport.start()
        self.expire_task = asyncio.create_task(self.expire_sessions())
        print(f"Server listening on {self.address}")

    async def handle_delivery(
        self, packet: Packet, stream_id: int, data: bytes, peer: Address,
    ) -> None:
        msg_type = packet.msg_type

        if peer in self.peers:
            await self.handle_peer(packet, stream_id, data, peer)
            return

        if packet.session == 0:
            if msg_type == MessageType.AUTH:
                fields = self.decode(packet, stream_id, data, peer)
                if fields is not None:
                    await self.handle_auth(peer, fields)
            return

        session = self.sessions.get(packet.session)
        if session is None or session.address != peer:
            await self.transport.release_session(peer, packet.session)
            return
        session.last_seen = time.monotonic()

        if msg_type in (MessageType.FILE_CHUNK, MessageType.ACK_FILE):
            await self.relay_file(packet, stream_id, data, peer)
            return

        fields = self.decode(packet, stream_id, data, peer)
        if fields is None:
            return
        if msg_type == MessageType.MSG:
            await self.route_message(packet.session, fields)
        elif msg_type == MessageType.FILE:
            fields["Sender"] = session.username
            await self.open_file_route(session.session_id, stream_id, fields)
        elif msg_type == MessageType.HEARTBEAT:
            await self.handle_heartbeat(packet.session, fields)
        elif msg_type == MessageType.LOGOUT:
            await self.handle_logout(packet.session)
        elif msg_type == MessageType.PRESENCE:
            await self.handle_presence(session, fields)

    def decode(self, packet: Packet, stream_id: int, data: bytes, peer: Address) -> Message | None:
        whole = self.assembler.add((peer, packet.session, stream_id), data, packet.eof)
        if whole is None:
            return None
        return decode_message(packet.msg_type, whole)

    async def handle_auth(self, peer: Address, fields: Message) -> None:
        username, token = fields["Username"], fields["Token"]
        session_id = 0
        status = "OK"

        if not isinstance(username, str) or not isinstance(token, str) or username == "ALL":
            status = "INVALID_CREDENTIALS"
        elif not verify_token(username, token):
            status = "INVALID_CREDENTIALS"
        elif username in self.users:
            existing = self.sessions[self.users[username]]
            if existing.address == peer:
                session_id = existing.session_id
            else:
                status = "ALREADY_ONLINE"
        elif self.remote_link(username) is not None:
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
            if session_id not in self.sessions and self.endpoint(session_id) is None \
                    and session_id != self.incarnation:
                return session_id

    async def handle_logout(self, session_id: int) -> None:
        session = self.sessions.pop(session_id, None)
        if session is None:
            return
        del self.users[session.username]
        self.away.discard(session.username)

        for route_session, file_id in list(self.routes):
            if route_session == session_id:
                await self.end_file_route(session_id, file_id, f"{session.username} disconnected")

        await self.transport.release_session(session.address, session_id)
        await self.transport.release_session(session.address, 0)
        print(f"{session.username} logged out")
        await self.broadcast_user_list()

    async def handle_presence(self, session: UserSession, fields: Message) -> None:
        if fields["Online"]:
            self.away.discard(session.username)
        else:
            self.away.add(session.username)
        await self.broadcast_user_list()

    async def broadcast_user_list(self, sync_peers: bool = True) -> None:
        visible = set(self.users) - self.away
        for link in self.links.values():
            visible |= link.users
        payload = encode_message(
            MessageType.USER_LIST, {"Users": sorted(visible), "Timestamp": time.time()},
        )
        for session in list(self.sessions.values()):
            await self.send_to(session, CONTROL_STREAM, MessageType.USER_LIST, payload)
        if sync_peers:
            for link in list(self.links.values()):
                await self.sync_peer(link.session)

    async def route_message(self, session_id: int, fields: Message) -> None:
        session = self.sessions[session_id]
        if fields["Msg_ID"] in session.seen_messages:
            return
        session.seen_messages.add(fields["Msg_ID"])

        fields["Sender"] = session.username
        payload = encode_message(MessageType.MSG, fields)
        receiver = fields["Receiver"]

        if receiver == "ALL":
            targets = [s for s in self.sessions.values() if s.session_id != session_id]
            targets += [link.session for link in self.links.values()]
        elif receiver in self.users:
            targets = [self.sessions[self.users[receiver]]]
        elif (link := self.remote_link(receiver)) is not None:
            targets = [link.session]
        else:
            await self.send_error(session.address, session_id, "USER_NOT_FOUND", f"{receiver} is not online")
            return

        for target in targets:
            await self.send_to(target, CHAT_STREAM, MessageType.MSG, payload)

    async def open_file_route(
        self, source_id: int, file_id: int, fields: Message, from_peer: bool = False,
    ) -> None:
        source = self.endpoint(source_id)
        receiver_id = self.users.get(fields["Receiver"])
        if receiver_id is None and not from_peer:
            link = self.remote_link(fields["Receiver"])
            receiver_id = link.incarnation if link is not None else None
        if source is None or file_id != fields["File_ID"] or (source_id, file_id) in self.routes:
            return

        error = None
        if receiver_id is None:
            error = f"{fields['Receiver']} is not online"
        elif receiver_id == source_id:
            error = "Cannot send a file to yourself"
        elif (receiver_id, file_id) in self.routes:
            error = "File_ID is already in use"
        if error:
            await self.send_file_failure(source, file_id, error)
            return

        self.routes[(source_id, file_id)] = receiver_id
        self.routes[(receiver_id, file_id)] = source_id
        payload = encode_message(MessageType.FILE, fields)
        await self.send_to(self.endpoint(receiver_id), file_id, MessageType.FILE, payload)

    async def relay_file(
        self, packet: Packet, file_id: int, data: bytes, peer: Address,
    ) -> None:
        target_id = self.routes.get((packet.session, file_id))
        target = self.endpoint(target_id) if target_id is not None else None
        if target is None:
            return

        try:
            await self.transport.send(
                target.address, target.session_id, file_id, packet.msg_type, data, eof=packet.eof,
            )
        except (ConnectionError, ValueError) as e:
            await self.end_file_route(packet.session, file_id, f"Relay failed: {e}")
            return

        if packet.msg_type == MessageType.ACK_FILE and packet.eof:
            await self.end_file_route(packet.session, file_id)

    async def end_file_route(self, session_id: int, file_id: int, failure: str | None = None) -> None:
        other_id = self.routes.pop((session_id, file_id), None)
        if other_id is None:
            return
        self.routes.pop((other_id, file_id), None)

        for side_id in (session_id, other_id):
            session = self.endpoint(side_id)
            if session is None:
                continue
            self.finished_streams[(session.address, side_id, file_id)] = time.monotonic()
            self.finished_streams[(session.address, session.session_id, file_id)] = time.monotonic()
            if failure:
                await self.send_file_failure(session, file_id, failure)

    async def send_file_failure(self, session: UserSession, file_id: int, reason: str) -> None:
        payload = encode_message(
            MessageType.ACK_FILE, {"File_ID": file_id, "Status": "FAILED", "Reason": reason},
        )
        await self.send_to(session, file_id, MessageType.ACK_FILE, payload)

    async def handle_heartbeat(self, session_id: int, fields: Message) -> None:
        payload = encode_message(
            MessageType.HEARTBEAT, {"Sender": "server", "Timestamp": time.time()},
        )
        await self.send_to(self.sessions[session_id], CONTROL_STREAM, MessageType.HEARTBEAT, payload)

    async def expire_sessions(self) -> None:
        while True:
            await asyncio.sleep(EXPIRE_INTERVAL)
            now = time.monotonic()
            try:
                for session_id, session in list(self.sessions.items()):
                    if now - session.last_seen > SESSION_TIMEOUT:
                        print(f"{session.username} timed out")
                        await self.handle_logout(session_id)

                for key, finished_at in list(self.finished_streams.items()):
                    if now - finished_at > STREAM_RETENTION:
                        del self.finished_streams[key]
                        await self.transport.release_stream(key)

                for peer, failed_at in list(self.failed_logins.items()):
                    if now - failed_at > STREAM_RETENTION:
                        del self.failed_logins[peer]
                        await self.transport.release_session(peer, 0)

                if now - self.last_peer_sync >= PEER_SYNC_INTERVAL:
                    self.last_peer_sync = now
                    await self.sync_peers(now)
            except Exception as e:
                print(f"Expiry error: {e}")

    def endpoint(self, endpoint_id: int) -> UserSession | None:
        if endpoint_id in self.sessions:
            return self.sessions[endpoint_id]
        for link in self.links.values():
            if link.incarnation == endpoint_id:
                return link.session
        return None

    def remote_link(self, username: str) -> PeerLink | None:
        for link in self.links.values():
            if username in link.logged_in:
                return link
        return None

    async def handle_peer(self, packet: Packet, stream_id: int, data: bytes, peer: Address) -> None:
        link = self.links.get(peer)
        if link is None or link.incarnation != packet.session:
            await self.drop_link(peer, "restarted")
            old = self.peer_incarnations.get(peer)
            if old is not None and old != packet.session:
                await self.transport.release_session(peer, self.incarnation)
                await self.transport.release_session(peer, old)
            self.peer_incarnations[peer] = packet.session
            session = UserSession(f"server {peer[0]}:{peer[1]}", self.incarnation, peer, time.monotonic())
            link = PeerLink(session, packet.session)
            self.links[peer] = link
            print(f"Peer {peer} connected")
            await self.sync_peer(link.session)
        link.session.last_seen = time.monotonic()

        if packet.msg_type in (MessageType.FILE_CHUNK, MessageType.ACK_FILE):
            await self.relay_file(packet, stream_id, data, peer)
            return

        fields = self.decode(packet, stream_id, data, peer)
        if fields is None:
            return
        if packet.msg_type == MessageType.USER_LIST:
            link.users = set(fields["Users"])
            link.logged_in = set(fields["All"])
            await self.broadcast_user_list(sync_peers=False)
        elif packet.msg_type == MessageType.MSG:
            await self.deliver_local(fields)
        elif packet.msg_type == MessageType.FILE:
            await self.open_file_route(link.incarnation, stream_id, fields, from_peer=True)

    async def deliver_local(self, fields: Message) -> None:
        receiver = fields["Receiver"]
        if receiver == "ALL":
            targets = list(self.sessions.values())
        elif receiver in self.users:
            targets = [self.sessions[self.users[receiver]]]
        else:
            return
        payload = encode_message(MessageType.MSG, fields)
        for target in targets:
            await self.send_to(target, CHAT_STREAM, MessageType.MSG, payload)

    async def sync_peer(self, session: UserSession) -> None:
        payload = encode_message(MessageType.USER_LIST, {
            "Users": sorted(set(self.users) - self.away), "All": sorted(self.users),
            "Timestamp": time.time(),
        })
        await self.send_to(session, CONTROL_STREAM, MessageType.USER_LIST, payload)

    async def sync_peers(self, now: float) -> None:
        for address in self.peers:
            link = self.links.get(address)
            if link is not None and now - link.session.last_seen > SESSION_TIMEOUT:
                await self.drop_link(address, "timed out")
                link = None
            sender = self.transport.senders.get((address, self.incarnation, CONTROL_STREAM))
            if sender is not None and not sender.buffer.is_empty():
                continue
            session = link.session if link is not None else \
                UserSession(f"server {address[0]}:{address[1]}", self.incarnation, address, now)
            await self.sync_peer(session)

    async def drop_link(self, address: Address, reason: str) -> None:
        link = self.links.pop(address, None)
        if link is None:
            return
        print(f"Peer {address} {reason}")
        for side_id, file_id in list(self.routes):
            if side_id == link.incarnation:
                await self.end_file_route(side_id, file_id, f"Peer server {reason}")
        await self.broadcast_user_list(sync_peers=False)

    async def send_error(self, peer: Address, session_id: int, code: str, message: str) -> None:
        payload = encode_message(MessageType.ERROR, {"Error_Code": code, "Message": message})
        await self.transport.send(peer, session_id, CONTROL_STREAM, MessageType.ERROR, payload)

    async def send_to(
        self, session: UserSession, stream_id: int, msg_type: MessageType, payload: bytes,
    ) -> None:
        try:
            await self.transport.send(session.address, session.session_id, stream_id, msg_type, payload)
        except (ConnectionError, ValueError) as e:
            print(f"Cannot reach {session.username}: {e}")

    async def stop(self) -> None:
        if self.expire_task:
            self.expire_task.cancel()
            await asyncio.gather(self.expire_task, return_exceptions=True)
            self.expire_task = None
        await self.transport.close()


async def main() -> None:
    parser = argparse.ArgumentParser(description="Reliable UDP collaboration server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--peers", default="")
    args = parser.parse_args()
    start_log_file(f"server_{args.port}")

    server = CollaborationServer(args.host, args.port, peers=parse_addresses(args.peers))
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
