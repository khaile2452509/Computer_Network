from __future__ import annotations

from enum import IntEnum
from typing import Any
import json
import random
import socket
import struct

MAX_DATAGRAM_SIZE = 1200
HEADER_FORMAT = "!HBBIIHHH"
HEADER_SIZE = 18
MAX_PAYLOAD_SIZE = 1100
FILE_CHUNK_SIZE = 1024
MAX_FILE_SIZE = 50 * 1024 * 1024
Address = tuple[str, int]
Message = dict[str, Any]
BUFFER_SIZE = 51201
CONTROL_STREAM = 0
CHAT_STREAM = 1

class MessageType(IntEnum):
    AUTH = 0x0101
    AUTH_ACK = 0x0102
    HEARTBEAT = 0x0103
    LOGOUT = 0x0104
    USER_LIST = 0x0105
    PRESENCE = 0x0106
    MSG = 0x0201
    FILE = 0x0301
    FILE_CHUNK = 0x0302
    ACK = 0x0401
    ACK_FILE = 0x0402
    ERROR = 0x0FFF

class Packet:
    msg_type: MessageType
    ack: bool
    eof: bool
    session: int
    sequence: int
    length: int
    checksum: int
    rcv_buffer_size: int
    payload: bytes
    def __init__(
        self, msg_type: MessageType, session: int, sequence: int, length: int, checksum: int,
        payload: bytes, ack: bool = False, eof: bool = False, rcv_buffer_size: int = 0,
    ) -> None:
        if not isinstance(msg_type, MessageType):
            print (f"Invalid message type: {msg_type}")
            return
        if not 0 <= session <= 0xFFFFFFFF:
            print (f"Session ID out of range: {session}")
            return
        if not 0 <= sequence <= 0xFFFFFFFF:
            print (f"Sequence number out of range: {sequence}")
            return
        if not 0 <= length <= 0xFFFF:
            print (f"Length out of range: {length}")
            return
        if not 0 <= checksum <= 0xFFFF:
            print (f"Checksum out of range: {checksum}")
            return
        if not 0 <= rcv_buffer_size <= 0xFFFF:
            print (f"Receive buffer size out of range: {rcv_buffer_size}")
            return
        self.msg_type = msg_type
        self.ack = ack
        self.eof = eof
        self.session = session
        self.sequence = sequence
        self.length = length
        self.checksum = checksum
        self.rcv_buffer_size = rcv_buffer_size
        self.payload = payload
        
def pack_packet(packet: Packet) -> bytes:
    if len(packet.payload) > MAX_PAYLOAD_SIZE:
        print(f"Payload size exceeds limit: {len(packet.payload)} > {MAX_PAYLOAD_SIZE}")
        return b""
    if HEADER_SIZE + len(packet.payload) > MAX_DATAGRAM_SIZE:
        print(f"Payload size exceeds limit: {len(packet.payload)} > {MAX_PAYLOAD_SIZE}")
        return b""  
    header = struct.Struct(HEADER_FORMAT)
    header_no_checksum = header.pack(packet.msg_type, packet.ack, packet.eof, packet.session,
                                    packet.sequence, packet.length, packet.checksum, packet.rcv_buffer_size)
    packet_no_checksum = header_no_checksum + packet.payload
    checksum = calculate_checksum(packet_no_checksum)
    header_has_checksum = header.pack(packet.msg_type, packet.ack, packet.eof, packet.session,
                                        packet.sequence, packet.length, checksum, packet.rcv_buffer_size)
    return header_has_checksum + packet.payload 

def unpack_packet(datagram: bytes) -> Packet:
    if len(datagram) < HEADER_SIZE:
        print(f"Datagram size is too small: {len(datagram)} < {HEADER_SIZE}")
        return
    if len(datagram) > MAX_DATAGRAM_SIZE:
        print(f"Datagram size exceeds limit: {len(datagram)} > {MAX_DATAGRAM_SIZE}")
        return
    header = struct.Struct(HEADER_FORMAT)
    msg_type, ack, eof, session, sequence, length, checksum, rcv_buffer_size = header.unpack(datagram[:HEADER_SIZE])
    zerofying_checksum = bytearray(datagram)
    zerofying_checksum[14:16] = b"\x00\x00"
    if calculate_checksum(bytes(zerofying_checksum)) != checksum:
        print("Malformed packet!")
        return 
    payload = datagram[HEADER_SIZE:]
    return Packet(MessageType(msg_type), session, sequence, length, checksum, payload, ack, eof, rcv_buffer_size)


def calculate_checksum(data: bytes) -> int:
    if len(data) % 2 != 0:
        data += b"\x00"
    total = 0
    for i in range(0, len(data), 2):
        total += (data[i] << 8 | data[i + 1])
        total = (total & 0xFFFF) + (total >> 16)
    return (~total) & 0xFFFF


def encode_message(msg_type: MessageType, fields: Message) -> bytes:
    if not isinstance(msg_type, MessageType):
        print(f"Invalid message type: {msg_type}")
        return b""
    payload = json.dumps(fields, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(payload) > MAX_PAYLOAD_SIZE:
        print(f"Payload size exceeds limit: {len(payload)} > {MAX_PAYLOAD_SIZE}")
        return b""
    return payload

def decode_message(msg_type: MessageType, payload: bytes) -> Message:
    if not isinstance(msg_type, MessageType):
        print(f"Invalid message type: {msg_type}")
        return
    fields = json.loads(payload.decode("utf-8"))
    return fields


def encode_stream_payload(stream_id: int, fragment: bytes) -> bytes:
    if not 0 <= stream_id <= 0xFFFFFFFF:
        print(f"Stream ID out of range: {stream_id}")
        return b""
    if 4 + len(fragment) > MAX_PAYLOAD_SIZE:
        print(f"Payload size exceeds limit: {len(fragment)} > {MAX_PAYLOAD_SIZE}")
        return b""
    return struct.pack("!I", stream_id) + fragment


def decode_stream_payload(payload: bytes) -> tuple[int, bytes]:
    if len(payload) < 4:
        print(f"Payload size is too small: {len(payload)} < 4")
        return
    stream_id = struct.unpack("!I", payload[:4])[0]
    fragment = payload[4:]
    if len(fragment) > MAX_PAYLOAD_SIZE:
        print(f"Payload size exceeds limit: {len(fragment)} > {MAX_PAYLOAD_SIZE}")
        return
    return stream_id, fragment


def parse_addresses(text: str) -> list[Address]:
    addresses = []
    for item in filter(None, text.split(",")):
        host, port = item.rsplit(":", 1)
        addresses.append((socket.gethostbyname(host), int(port)))
    return addresses
