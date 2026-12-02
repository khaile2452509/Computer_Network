from __future__ import annotations

from enum import Enum
import tempfile
from typing import IO
from protocol import Packet, BUFFER_SIZE


class SendEntry:
    packet: Packet
    sent_at: float | None
    deadline: float | None
    retries: int
    retransmitted: bool
    def __init__(self, packet: Packet) -> None:
        self.packet = packet
        self.sent_at = None
        self.deadline = None
        self.retries = 0
        self.retransmitted = False

class SenderBuffer:
    window_size: int
    total_chunks: int
    base: int
    next_seq: int
    send_buffer: dict[int, SendEntry]
    acked_out_of_order: set[int]
    buffer_size: int
    

    def __init__(self, window_size: int, total_chunks: int) -> None:
        if not 0 <= total_chunks <= BUFFER_SIZE:
            print(f"Total chunks out of range: {total_chunks}")
            return
        if not 0 <= window_size <= BUFFER_SIZE:
            print(f"Window size out of range: {window_size}")
            return
        self.window_size = window_size
        self.total_chunks = total_chunks
        self.base = 0
        self.next_seq = 0
        self.send_buffer = {}
        self.acked_out_of_order = set()
        self.buffer_size = BUFFER_SIZE

    def enqueue(self, packet: Packet) -> None:
        self.send_buffer[packet.sequence] = SendEntry(packet=packet)

    def get_sendable(self, effective_window: int) -> list[SendEntry]:
        available_entries = []
        while self.next_seq >= self.base and self.next_seq < min(self.base + effective_window, self.total_chunks):
            entry = self.send_buffer.get(self.next_seq)
            if entry is None:
                break
            available_entries.append(entry)
            self.next_seq += 1
        return available_entries

    def mark_sent(self, sequence: int, now: float, rto: float) -> None:
        entry = self.send_buffer[sequence]
        entry.sent_at = now
        entry.deadline = now + rto

    def slide_window(self) -> None:
        self.base += 1
        while self.base in self.acked_out_of_order:
            self.acked_out_of_order.remove(self.base)
            self.base += 1

    def get_expired(self, now: float) -> list[SendEntry]:
        expired_entries = []
        for seq, entry in self.send_buffer.items():
            if entry.deadline is not None and entry.deadline <= now:
                expired_entries.append(entry)
        return expired_entries

    def is_empty(self) -> bool:
        return self.send_buffer == {}


class ReceiverBuffer:
    window_size: int
    total_chunks: int
    base: int
    recv_buffer: dict[int, bytes]
    staging: IO[bytes]
    size: int
    
    def __init__(
        self, window_size: int, total_chunks: int,
    ) -> None:
        if not 0 <= window_size <= BUFFER_SIZE:
            print(f"Window size out of range: {window_size}")
            return
        if not 0 <= total_chunks <= BUFFER_SIZE:
            print(f"Total chunks out of range: {total_chunks}")
            return
        self.window_size = window_size
        self.total_chunks = total_chunks
        self.base = 0
        self.recv_buffer = {}
        self.staging = tempfile.TemporaryFile(mode="w+b")
        self.size = BUFFER_SIZE

        
    def in_window(self, sequence: int) -> bool:
        if self.base + self.window_size > self.total_chunks:
            return self.base <= sequence < self.total_chunks
        return self.base <= sequence < self.base + self.window_size

    def is_duplicate(self, sequence: int) -> bool:
        left = self.base - self.window_size
        if left < 0:
            left = 0
        return left <= sequence < self.base

    def store(self, sequence: int, payload: bytes) -> None:
        if not self.is_duplicate(sequence) and self.in_window(sequence):
            self.recv_buffer[sequence] = payload
            while self.base in self.recv_buffer:
                next_payload = self.recv_buffer.pop(self.base)
                self.staging.write(next_payload)
                self.base += 1

    def available_slots(self) -> int:
        if self.size - len(self.recv_buffer) > 65535:
            return 65535
        return self.size - len(self.recv_buffer)