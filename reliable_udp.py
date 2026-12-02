from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import io
from socket import AF_INET, SOCK_DGRAM, socket
import struct
import time

from buffers import ReceiverBuffer, SenderBuffer
from control import CubicController, FlowController, RtoEstimator
from protocol import (
    Address, HEADER_SIZE, MAX_PAYLOAD_SIZE, BUFFER_SIZE, MessageType, Packet,
    decode_stream_payload, encode_stream_payload, pack_packet, unpack_packet,
)
from security import PayloadCipher

StreamKey = tuple[Address, int, int]
DeliveryHandler = Callable[[Packet, int, bytes, Address], Awaitable[None]]

WINDOW_SIZE = 256
STREAM_CAPACITY = BUFFER_SIZE
STREAM_ID_SIZE = 4
INITIAL_RTO = 1.0
MAX_RETRIES = 10
TIMER_TICK = 0.005
WAIT_POLL = 0.005


class ReliableSender:
    buffer: SenderBuffer
    flow: FlowController
    congestion: CubicController
    timer: RtoEstimator

    def __init__(
        self, transport: ReliableUDP, key: StreamKey, window_size: int,
        capacity: int, congestion: CubicController,
    ) -> None:
        self.transport = transport
        self.peer, self.session, self.stream_id = key
        self.window_size = window_size
        self.capacity = capacity
        self.buffer = SenderBuffer(window_size, capacity)
        self.flow = FlowController(initial_rwnd=window_size)
        self.congestion = congestion
        self.timer = RtoEstimator(INITIAL_RTO)
        self.next_sequence = 0
        self.failed = False

    async def enqueue(self, msg_type: MessageType, data: bytes, eof: bool) -> None:
        self.raise_if_failed()
        budget = self.transport.fragment_budget()
        fragments = [data[i:i + budget] for i in range(0, len(data), budget)] or [b""]
        if self.next_sequence + len(fragments) > self.capacity:
            raise ValueError(f"Stream {self.stream_id} is out of sequence numbers")

        for index, fragment in enumerate(fragments):
            payload = encode_stream_payload(self.stream_id, fragment)
            is_last = index == len(fragments) - 1
            self.buffer.enqueue(Packet(
                msg_type, self.session, self.next_sequence, len(payload), 0, payload,
                eof=eof and is_last,
            ))
            self.next_sequence += 1

    async def send_ready(self, now: float) -> None:
        if self.failed:
            return
        window = self.flow.get_effective_window(self.window_size, self.congestion.cwnd)

        to_send = []
        for entry in self.buffer.get_sendable(window):
            self.buffer.mark_sent(entry.packet.sequence, now, self.timer.rto)
            to_send.append(entry.packet)

        for packet in to_send:
            await self.transport.send_packet(packet, self.peer)

    async def handle_ack(self, packet: Packet, now: float) -> None:
        self.flow.on_ack_received(packet, now)

        sequence = packet.sequence
        entry = self.buffer.send_buffer.get(sequence)
        if entry is None or entry.sent_at is None:
            return
        del self.buffer.send_buffer[sequence]

        if not entry.retransmitted:
            self.timer.observe_rtt(now - entry.sent_at)
        self.congestion.on_ack(now)

        if sequence == self.buffer.base:
            self.buffer.slide_window()
        else:
            self.buffer.acked_out_of_order.add(sequence)

        await self.send_ready(now)

    async def handle_timeouts(self, now: float) -> None:
        expired = self.buffer.get_expired(now)
        if not expired:
            return

        self.congestion.on_loss()

        to_send = []
        for entry in expired:
            entry.retries += 1
            entry.retransmitted = True
            rto = min(self.timer.rto * 2 ** entry.retries, RtoEstimator.MAX_RTO)
            self.buffer.mark_sent(entry.packet.sequence, now, rto)
            to_send.append(entry.packet)

        for packet in to_send:
            await self.transport.send_packet(packet, self.peer)

    async def probe_window(self, now: float) -> None:
        if self.failed or not self.flow.should_send_probe(now):
            return
        payload = encode_stream_payload(self.stream_id, b"")
        probe = Packet(
            MessageType.HEARTBEAT, self.session, self.buffer.base, len(payload), 0, payload,
        )
        self.flow.on_probe_sent(now)
        await self.transport.send_packet(probe, self.peer)

    async def wait_for_space(self) -> None:
        while len(self.buffer.send_buffer) >= self.window_size and not self.failed:
            await asyncio.sleep(WAIT_POLL)
        self.raise_if_failed()

    async def wait_drained(self) -> None:
        while not self.buffer.is_empty() and not self.failed:
            await asyncio.sleep(WAIT_POLL)
        self.raise_if_failed()

    def raise_if_failed(self) -> None:
        if self.failed:
            raise ConnectionError(f"Stream {self.stream_id} to {self.peer} failed")

class ReliableReceiver:
    buffer: ReceiverBuffer

    def __init__(
        self, transport: ReliableUDP, key: StreamKey, window_size: int,
        capacity: int, on_delivery: DeliveryHandler,
    ) -> None:
        self.transport = transport
        self.peer, self.session, self.stream_id = key
        self.capacity = capacity
        self.on_delivery = on_delivery
        self.buffer = ReceiverBuffer(window_size, capacity)
        self.flow = FlowController(receiver_buffer=self.buffer)
        self.pending: dict[int, tuple[Packet, bytes]] = {}
        self.next_delivery = 0
        self.highest_sequence = 0

        self.buffer.staging.close()
        self.buffer.staging = DiscardWriter()

    async def handle_packet(self, packet: Packet, fragment: bytes) -> None:
        sequence = packet.sequence
        if sequence >= self.capacity:
            return
        if self.buffer.is_duplicate(sequence):
            await self.send_ack(sequence)
            return
        if not self.buffer.in_window(sequence):
            return

        self.pending[sequence] = (packet, fragment)
        self.buffer.store(sequence, fragment)
        self.highest_sequence = max(self.highest_sequence, sequence)
        await self.send_ack(sequence)
        await self.deliver_ready()

    async def send_ack(self, sequence: int) -> None:
        ack = self.flow.make_ack_packet(
            MessageType.ACK, self.session, sequence, sequence,
            payload=encode_stream_payload(self.stream_id, b""),
            receiver_buffer=self.buffer,
        )
        await self.transport.send_packet(ack, self.peer)

    async def deliver_ready(self) -> None:
        while self.next_delivery < self.buffer.base:
            packet, fragment = self.pending.pop(self.next_delivery)
            self.next_delivery += 1
            await self.on_delivery(packet, self.stream_id, fragment, self.peer)

    async def advertise_window(self) -> None:
        update = self.flow.make_ack_packet(
            MessageType.HEARTBEAT, self.session, self.highest_sequence, self.highest_sequence,
            payload=encode_stream_payload(self.stream_id, b""),
            receiver_buffer=self.buffer,
        )
        await self.transport.send_packet(update, self.peer)


class ReliableUDP:
    sock: socket
    senders: dict[StreamKey, ReliableSender]
    receivers: dict[StreamKey, ReliableReceiver]
    congestion: dict[tuple[Address, int], CubicController]

    def __init__(
        self, local_address: Address, cipher: PayloadCipher | None,
        on_delivery: DeliveryHandler,
    ) -> None:
        self.local_address = local_address
        self.cipher = cipher
        self.on_delivery = on_delivery
        self.sock = socket(AF_INET, SOCK_DGRAM)
        self.sock.setblocking(False)
        self.senders = {}
        self.receivers = {}
        self.congestion = {}
        self.tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        self.sock.bind(self.local_address)
        self.local_address = self.sock.getsockname()
        self.tasks = [
            asyncio.create_task(self.receive_loop()),
            asyncio.create_task(self.timer_loop()),
        ]

    async def send(
        self, peer: Address, session: int, stream_id: int,
        msg_type: MessageType, data: bytes, *, eof: bool = True,
    ) -> None:
        sender = self.get_sender((peer, session, stream_id))
        await sender.enqueue(msg_type, data, eof)
        await sender.send_ready(time.monotonic())

    def get_sender(self, key: StreamKey) -> ReliableSender:
        if key not in self.senders:
            peer, session, _ = key
            congestion = self.congestion.setdefault((peer, session), CubicController())
            self.senders[key] = ReliableSender(self, key, WINDOW_SIZE, STREAM_CAPACITY, congestion)
        return self.senders[key]

    def fragment_budget(self) -> int:
        overhead = self.cipher.encrypted_size(0) if self.cipher else 0
        return MAX_PAYLOAD_SIZE - STREAM_ID_SIZE - overhead

    async def send_packet(self, packet: Packet, peer: Address) -> None:
        payload = packet.payload
        if self.cipher:
            payload = self.cipher.encrypt(payload, associated_data(packet))
        wire_packet = Packet(
            packet.msg_type, packet.session, packet.sequence, len(payload), 0, payload,
            packet.ack, packet.eof, packet.rcv_buffer_size,
        )
        try:
            await asyncio.get_running_loop().sock_sendto(self.sock, pack_packet(wire_packet), peer)
        except OSError as e:
            print(f"Send to {peer} failed: {e}")

    async def receive_loop(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            try:
                datagram, peer = await loop.sock_recvfrom(self.sock, 65535)
                packet = unpack_packet(datagram)
                if packet is None or packet.length != len(packet.payload):
                    continue
                if self.cipher:
                    packet.payload = self.cipher.decrypt(packet.payload, associated_data(packet))
                await self.dispatch_packet(packet, peer)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"Dropped packet: {e}")

    async def dispatch_packet(self, packet: Packet, peer: Address) -> None:
        decoded = decode_stream_payload(packet.payload)
        if decoded is None:
            return
        stream_id, fragment = decoded
        key = (peer, packet.session, stream_id)
        now = time.monotonic()
        sender = self.senders.get(key)
        receiver = self.receivers.get(key)

        if packet.msg_type == MessageType.HEARTBEAT and not fragment:
            if packet.ack and sender:
                sender.flow.on_ack_received(packet, now)
                await sender.send_ready(now)
            elif not packet.ack and receiver:
                await receiver.advertise_window()
        elif packet.ack:
            if sender:
                await sender.handle_ack(packet, now)
        else:
            if receiver is None:
                receiver = ReliableReceiver(self, key, WINDOW_SIZE, STREAM_CAPACITY, self.on_delivery)
                self.receivers[key] = receiver
            await receiver.handle_packet(packet, fragment)

    async def timer_loop(self) -> None:
        while True:
            now = time.monotonic()
            for sender in list(self.senders.values()):
                try:
                    await sender.handle_timeouts(now)
                    await sender.probe_window(now)
                    await sender.send_ready(now)
                except Exception as e:
                    print(f"Timer error on stream {sender.stream_id}: {e}")
            await asyncio.sleep(TIMER_TICK)

    async def release_stream(self, key: StreamKey) -> None:
        sender = self.senders.pop(key, None)
        self.receivers.pop(key, None)

    async def release_session(self, peer: Address, session: int) -> None:
        for key in list(self.senders) + list(self.receivers):
            if key[0] == peer and key[1] == session:
                await self.release_stream(key)
        self.congestion.pop((peer, session), None)

    async def close(self) -> None:
        for sender in self.senders.values():
            sender.failed = True
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks = []
        self.sock.close()


class MessageAssembler:
    def __init__(self) -> None:
        self.parts: dict[StreamKey, bytes] = {}

    def add(self, key: StreamKey, fragment: bytes, eof: bool) -> bytes | None:
        data = self.parts.pop(key, b"") + fragment
        if eof:
            return data
        self.parts[key] = data
        return None


class DiscardWriter(io.BytesIO):
    def write(self, data) -> int:
        return len(data)


def packet_size(packet: Packet) -> int:
    return HEADER_SIZE + len(packet.payload)


def associated_data(packet: Packet) -> bytes:
    return struct.pack(
        "!HBBII", packet.msg_type, packet.ack, packet.eof, packet.session, packet.sequence,
    )