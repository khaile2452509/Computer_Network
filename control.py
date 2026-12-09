"""Flow control per stream; congestion control and pacing per peer."""
from __future__ import annotations

import os
import time
from protocol import BUFFER_SIZE, MessageType, Packet
from buffers import ReceiverBuffer

MAX_RWND = 65535
PROBE_INTERVAL = 2.0

def clamp_rwnd(value: int) -> int:
    return max(0, min(value, MAX_RWND))


class FlowController:
    peer_rwnd: int
    zero_window_probing: bool
    probe_deadline: float
    last_ack_seq: int
    receiver_buffer: ReceiverBuffer | None

    def __init__(
        self,
        receiver_buffer: ReceiverBuffer | None = None,
        initial_rwnd: int = BUFFER_SIZE,
    ) -> None:
        self.peer_rwnd = clamp_rwnd(initial_rwnd)
        self.zero_window_probing = False
        self.probe_deadline = 0.0
        self.last_ack_seq = -1
        self.receiver_buffer = receiver_buffer

    def get_advertised_window(self, receiver_buffer: ReceiverBuffer | None = None) -> int:
        buf = self.receiver_buffer if receiver_buffer is None else receiver_buffer
        if buf is None:
            return clamp_rwnd(BUFFER_SIZE)
        return clamp_rwnd(buf.window_size - len(buf.recv_buffer))

    def make_ack_packet(
        self,
        msg_type: MessageType,
        session_id: int,
        sequence: int,
        ack_seq: int = 0,
        payload: bytes = b"",
        receiver_buffer: ReceiverBuffer | None = None,
        stream_id: int = 0,
    ) -> Packet:
        return Packet(
            msg_type=msg_type,
            session=session_id,
            sequence=sequence,
            stream_id=stream_id,
            length=len(payload),
            checksum=0,
            payload=payload,
            ack=True,
            eof=False,
            rcv_buffer_size=self.get_advertised_window(receiver_buffer),
        )

    def on_ack_received(self, ack_packet: Packet, now: float | None) -> None:
        if not ack_packet.ack or ack_packet.sequence < self.last_ack_seq:
            return

        current_time = time.monotonic() if now is None else now
        self.last_ack_seq = ack_packet.sequence
        self.peer_rwnd = clamp_rwnd(ack_packet.rcv_buffer_size)

        if self.peer_rwnd > 0:
            self.zero_window_probing = False
            self.probe_deadline = 0.0
        elif not self.zero_window_probing:
            self.zero_window_probing = True
            self.probe_deadline = current_time + PROBE_INTERVAL

    def get_effective_window(self, configured_window: int = BUFFER_SIZE, cwnd: float | None = None ) -> int:
        if self.peer_rwnd == 0 or configured_window <= 0:
            return 0
        limit = min(configured_window, self.peer_rwnd)
        if cwnd is not None:
            limit = min(limit, int(cwnd))
        return max(0, limit)

    def should_send_probe(self, now: float) -> bool:
        return self.zero_window_probing and now >= self.probe_deadline

    def on_probe_sent(self, now: float) -> None:
        self.probe_deadline = now + PROBE_INTERVAL
    
class CubicController:
    C = 0.4
    BETA = 0.7
    cwnd: float  
    ssthresh: float
    w_max: float
    t_epoch: float

    def __init__(self) -> None:
        self.cwnd = 1.0
        self.ssthresh = float('inf')
        self.w_max = 0.0
        self.t_epoch = -1

    def on_ack(self, now: float) -> None:
        if self.cwnd < self.ssthresh:
            self.cwnd = self.cwnd + 1.0
            return

        if self.t_epoch == -1:
            self.t_epoch = now
        target = self.calculate_target(now)
        self.cwnd += (target - self.cwnd) / self.cwnd
    def on_loss(self) -> None:
        self.w_max = self.cwnd
        self.ssthresh = max(2.0, self.cwnd * self.BETA)
        self.cwnd = 1.0
        self.t_epoch = -1
    def calculate_cubic_cwnd(self, t: float) -> float:
        k = self.calculatek()
        return self.w_max + self.C * ((t - k) ** 3)

    def calculatek(self) -> float:
        return ((self.w_max - self.w_max * self.BETA) / self.C) ** (1 / 3)

    def calculate_target(self, now: float) -> float:
        t = now - self.t_epoch
        cubic_target = self.calculate_cubic_cwnd(t)
        target = 0
        if cubic_target < self.cwnd:
            target = self.cwnd
        else:
            if cubic_target > 1.5 * self.cwnd:
                target = self.cwnd * 1.5
            else:
                target = cubic_target
        return target
