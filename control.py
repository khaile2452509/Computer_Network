"""Flow control per stream; congestion control and pacing per peer."""
from __future__ import annotations

import os
import time
from typing import TYPE_CHECKING

from protocol import BUFFER_SIZE, MessageType, Packet

if TYPE_CHECKING:
    from buffers import ReceiverBuffer

MAX_RWND = 65535


def _clamp_rwnd(value: int) -> int:
    return max(0, min(value, MAX_RWND))


class FlowController:
    """Per-stream receive-window advertisement and zero-window probing."""

    peer_rwnd: int
    zero_window_probing: bool
    base_probe_interval: float
    probe_interval: float
    probe_deadline: float
    max_probe_interval: float
    last_ack_seq: int
    receiver_buffer: ReceiverBuffer | None

    def __init__(
        self,
        receiver_buffer: ReceiverBuffer | None = None,
        initial_rwnd: int = BUFFER_SIZE,
        base_probe_interval: float = 0.5,
        max_probe_interval: float = 8.0,
    ) -> None:
        self.peer_rwnd = _clamp_rwnd(initial_rwnd)
        self.zero_window_probing = False
        self.base_probe_interval = base_probe_interval
        self.probe_interval = base_probe_interval
        self.probe_deadline = 0.0
        self.max_probe_interval = max_probe_interval
        self.last_ack_seq = -1
        self.receiver_buffer = receiver_buffer

    def get_advertised_window(self, receiver_buffer: ReceiverBuffer | None = None) -> int:
        buf = self.receiver_buffer if receiver_buffer is None else receiver_buffer
        if buf is None:
            return _clamp_rwnd(BUFFER_SIZE)
        # Advertise free slots inside the sliding window rather than total_chunks.
        return _clamp_rwnd(buf.window_size - len(buf.recv_buffer))

    def make_ack_packet(
        self,
        msg_type: MessageType,
        session_id: int,
        sequence: int,
        ack_seq: int = 0,
        payload: bytes = b"",
        receiver_buffer: ReceiverBuffer | None = None,
    ) -> Packet:
        return Packet(
            msg_type=msg_type,
            session=session_id,
            sequence=sequence,
            length=len(payload),
            checksum=0,
            payload=payload,
            ack=True,
            eof=False,
            rcv_buffer_size=self.get_advertised_window(receiver_buffer),
        )

    def on_ack_received(self, ack_packet: Packet, now: float | None = None) -> None:
        # shortcut: ignores ACKs with seq < last_ack_seq; out-of-order reopen waits for probe or higher seq.
        if not ack_packet.ack or ack_packet.sequence < self.last_ack_seq:
            return

        current_time = time.monotonic() if now is None else now
        self.last_ack_seq = ack_packet.sequence
        self.peer_rwnd = _clamp_rwnd(ack_packet.rcv_buffer_size)

        if self.peer_rwnd > 0:
            self.zero_window_probing = False
            self.probe_deadline = 0.0
            self.probe_interval = self.base_probe_interval
        elif not self.zero_window_probing:
            self.zero_window_probing = True
            self.probe_interval = self.base_probe_interval
            self.probe_deadline = current_time + self.probe_interval

    def get_effective_window(
        self,
        configured_window: int = BUFFER_SIZE,
        cwnd: float | None = None,
    ) -> int:
        if self.peer_rwnd == 0 or configured_window <= 0:
            return 0
        limit = min(configured_window, self.peer_rwnd)
        if cwnd is not None:
            limit = min(limit, int(cwnd))
        return max(0, limit)

    def should_send_probe(self, now: float) -> bool:
        return self.zero_window_probing and now >= self.probe_deadline

    def on_probe_sent(self, now: float) -> None:
        self.probe_deadline = now + self.probe_interval
        self.probe_interval = min(self.probe_interval * 2.0, self.max_probe_interval)
    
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
class RtoEstimator:
    MIN_RTO = 0.2
    MAX_RTO = 10.0
    srtt: float | None
    rttvar: float | None
    rto: float

    def __init__(self, initial_rto: float) -> None:
        self.srtt = None
        self.rttvar = None
        self.rto = initial_rto

    def observe_rtt(self, sample: float) -> None:
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - sample)
            self.srtt = 0.875 * self.srtt + 0.125 * sample
        self.rto = min(max(self.srtt + 4 * self.rttvar, self.MIN_RTO), self.MAX_RTO)

    def on_timeout(self) -> None:
        self.rto = min(self.rto * 2, self.MAX_RTO)