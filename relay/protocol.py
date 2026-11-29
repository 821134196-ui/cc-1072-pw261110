"""Framed wire protocol, all frames carried over loopback TCP.

Every frame starts with a fixed 10-byte header: ``magic u16, arg1 u32, arg2 u32``
(big-endian).  DATA frames append ``arg2`` payload bytes.  Nothing is ever
delivered to a receiver as a partial segment: a frame is only acted on once
its full payload has been read.

Frame catalogue
---------------
DATA  (seg_id, payload_len, payload)  server -> receiver, one whole segment
ACK   (ack_id, 0)                     receiver -> server, acks every id <= ack_id
GAP   (next_id, lost_count)           server -> receiver, discontinuity marker:
                                          ``lost_count`` segments before next_id
                                          will never be delivered on this stream
HELLO (resume_id, client_id)          receiver -> server, (re-)connect handshake
BYE   (final_id, 0)                   server -> receiver, upstream finished;
                                          segments in [expected, final_id] that
                                          were never signalled are tail losses
"""

from __future__ import annotations

import asyncio
import struct

MAGIC_DATA = 0xD7A1
MAGIC_ACK = 0xACED
MAGIC_GAP = 0x6A19
MAGIC_HELLO = 0x4E11
MAGIC_BYE = 0xB1E0

HEADER = struct.Struct(">HII")
HEADER_SIZE = HEADER.size

CLIENT_FAST = 1
CLIENT_SLOW = 2


def payload_for(seg_id: int, size: int) -> bytes:
    """Deterministic, verifiable payload for a segment (no randomness needed)."""
    return bytes(((seg_id * 131 + i * 17) & 0xFF) for i in range(size))


def verify_payload(seg_id: int, payload: bytes) -> bool:
    """Recompute the expected pattern; used by receivers to detect splicing."""
    return payload == payload_for(seg_id, len(payload))


def _frame(magic: int, arg1: int = 0, arg2: int = 0) -> bytes:
    return HEADER.pack(magic, arg1, arg2)


def data_frame(seg_id: int, payload: bytes) -> tuple[bytes, bytes]:
    """Return (header, payload) so the payload bytes themselves are never copied."""
    return _frame(MAGIC_DATA, seg_id, len(payload)), payload


def ack_frame(ack_id: int) -> bytes:
    return _frame(MAGIC_ACK, ack_id, 0)


def gap_frame(next_id: int, lost_count: int) -> bytes:
    return _frame(MAGIC_GAP, next_id, lost_count)


def hello_frame(resume_id: int, client_id: int) -> bytes:
    return _frame(MAGIC_HELLO, resume_id, client_id)


def bye_frame(final_id: int) -> bytes:
    return _frame(MAGIC_BYE, final_id, 0)


async def write_frame(writer: asyncio.StreamWriter, *parts: bytes) -> None:
    """Write one frame (header plus optional payload) without merging copies."""
    writer.writelines([p for p in parts if p])
    await writer.drain()


async def read_frame(reader: asyncio.StreamReader):
    """Read one whole frame.

    Returns ``(magic, arg1, arg2, payload)`` with ``payload`` None for every
    frame except DATA.  Raises asyncio.IncompleteReadError on clean EOF, so a
    half-read header/payload is never mistaken for a complete segment.
    """
    header = await reader.readexactly(HEADER_SIZE)
    magic, arg1, arg2 = HEADER.unpack(header)
    if magic != MAGIC_DATA:
        return magic, arg1, arg2, None
    payload = await reader.readexactly(arg2)
    return magic, arg1, arg2, payload
