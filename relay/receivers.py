"""Fast and slow receivers, connected to the forwarder over loopback TCP.

The slow receiver implements the required failure sequence:

1. connect with HELLO(resume=0) and read whole segments, ACKing each one,
   until ``stall_after`` segments have been delivered;
2. *stall at a segment header*: read only the 10-byte header of the next
   frame and then stop reading entirely -- the frame's payload (and every
   later frame) stays inside the socket buffers and the relay's send window;
3. stop sending ACKs (the protocol acknowledgements are paused) for
   ``stall_seconds`` while the upstream keeps producing segments;
4. close the half-read connection and reconnect with
   HELLO(resume=last_delivered+1); the relay resumes at the next complete
   segment it still holds, preceding it with a GAP for everything lost.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass, field

from . import protocol as p


@dataclass
class ReceiverStats:
    name: str
    received: list[int] = field(default_factory=list)
    gaps: list[tuple[int, int]] = field(default_factory=list)  # (next_id, count)
    acks_sent: list[int] = field(default_factory=list)
    hellos: list[int] = field(default_factory=list)
    byes: list[int] = field(default_factory=list)
    timestamps: dict[int, float] = field(default_factory=dict)
    events: list[str] = field(default_factory=list)
    corrupt: list[int] = field(default_factory=list)
    stalls: list[dict] = field(default_factory=list)
    t_start: float = 0.0
    t_end: float = 0.0
    stall_abs: float = 0.0       # monotonic time the header-only stall began
    reconnect_abs: float = 0.0   # monotonic time the HELLO #2 connection opened

    @property
    def duration(self) -> float:
        return self.t_end - self.t_start

    def lost_ids(self, total_segments: int) -> list[int]:
        """Reconstruct the exact lost segment ids from gaps + final BYE."""
        lost: set[int] = set()
        delivered = set(self.received)
        for next_id, count in self.gaps:
            for sid in range(next_id - count, next_id):
                lost.add(sid)
        if self.byes:
            final_id = self.byes[-1]
            for sid in range(final_id + 1):
                if sid not in delivered:
                    lost.add(sid)
        return sorted(sid for sid in lost if sid < total_segments)


def _check_payload(seg_id: int, payload: bytes, stats: ReceiverStats) -> None:
    if not p.verify_payload(seg_id, payload):
        stats.corrupt.append(seg_id)


async def _send_ack(writer: asyncio.StreamWriter, ack_id: int,
                    stats: ReceiverStats) -> None:
    await p.write_frame(writer, p.ack_frame(ack_id))
    stats.acks_sent.append(ack_id)


async def run_fast(downstream_port: int) -> ReceiverStats:
    """Always reads and always ACKs; must never be slowed by the slow peer."""
    stats = ReceiverStats(name="fast")
    reader, writer = await asyncio.open_connection("127.0.0.1", downstream_port)
    stats.t_start = time.monotonic()
    try:
        await p.write_frame(writer, p.hello_frame(0, p.CLIENT_FAST))
        stats.hellos.append(0)
        while True:
            magic, arg1, arg2, payload = await p.read_frame(reader)
            if magic == p.MAGIC_DATA:
                assert payload is not None
                _check_payload(arg1, payload, stats)
                stats.received.append(arg1)
                stats.timestamps[arg1] = time.monotonic()
                await _send_ack(writer, arg1, stats)
            elif magic == p.MAGIC_GAP:
                stats.gaps.append((arg1, arg2))
            elif magic == p.MAGIC_BYE:
                stats.byes.append(arg1)
                break
        stats.t_end = time.monotonic()
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
    return stats


async def run_slow(downstream_port: int, stall_after: int, stall_seconds: float,
                   reconnect_delay: float, metrics_slow_events: list[str] | None = None
                   ) -> ReceiverStats:
    stats = ReceiverStats(name="slow")
    last_delivered = -1

    def log(msg: str) -> None:
        line = f"t={time.monotonic() - stats.t_start:6.3f}s {msg}"
        stats.events.append(line)
        if metrics_slow_events is not None:
            metrics_slow_events.append(line)

    stats.t_start = time.monotonic()
    reader, writer = await asyncio.open_connection("127.0.0.1", downstream_port)
    try:
        await p.write_frame(writer, p.hello_frame(0, p.CLIENT_SLOW))
        stats.hellos.append(0)
        log(f"HELLO #1 resume=0 (fresh connection)")

        # Phase 1: normal reading until the configured stall point.
        while len(stats.received) < stall_after:
            magic, arg1, arg2, payload = await p.read_frame(reader)
            if magic == p.MAGIC_DATA:
                assert payload is not None
                _check_payload(arg1, payload, stats)
                stats.received.append(arg1)
                stats.timestamps[arg1] = time.monotonic()
                last_delivered = arg1
                await _send_ack(writer, arg1, stats)
            elif magic == p.MAGIC_GAP:
                stats.gaps.append((arg1, arg2))
            elif magic == p.MAGIC_BYE:
                stats.byes.append(arg1)
                stats.t_end = time.monotonic()
                return stats

        # Phase 2: stall *at a segment header* -- read the header only.
        header = await reader.readexactly(p.HEADER_SIZE)
        magic, arg1, arg2 = p.HEADER.unpack(header)
        assert magic == p.MAGIC_DATA, "stall point must be the head of a DATA frame"
        stalled_id = arg1
        stats.stall_abs = time.monotonic()
        stats.stalls.append({
            "seg_id": stalled_id,
            "header_read": True,
            "payload_read": False,
            "at_time": time.monotonic() - stats.t_start,
        })
        log(f"stalled at header of segment {stalled_id} "
            f"(payload {arg2}B intentionally NOT read); ACKs paused")

        # Phase 3: protocol acknowledgements paused; upstream keeps flowing.
        await asyncio.sleep(stall_seconds)
        log(f"resume decision: segment {stalled_id} is a stale partial frame; "
            f"closing connection instead of reading the rest")

        # Phase 4: abandon the half-read frame and reconnect cleanly.
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()

    await asyncio.sleep(reconnect_delay)
    resume_id = last_delivered + 1
    reader, writer = await asyncio.open_connection("127.0.0.1", downstream_port)
    stats.reconnect_abs = time.monotonic()
    try:
        await p.write_frame(writer, p.hello_frame(resume_id, p.CLIENT_SLOW))
        stats.hellos.append(resume_id)
        log(f"HELLO #2 resume={resume_id} (new connection; no bytes from the "
            f"old socket can be spliced in)")

        while True:
            magic, arg1, arg2, payload = await p.read_frame(reader)
            if magic == p.MAGIC_DATA:
                assert payload is not None
                # Splicing check: this id must never be the half-read one
                # unless it is re-delivered as a brand-new complete frame.
                _check_payload(arg1, payload, stats)
                stats.received.append(arg1)
                stats.timestamps[arg1] = time.monotonic()
                last_delivered = arg1
                await _send_ack(writer, arg1, stats)
            elif magic == p.MAGIC_GAP:
                stats.gaps.append((arg1, arg2))
                log(f"GAP: {arg2} segment(s) lost, stream continues at id {arg1}")
            elif magic == p.MAGIC_BYE:
                stats.byes.append(arg1)
                break
        stats.t_end = time.monotonic()
        log(f"BYE final_id={arg1}; done")
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
    return stats
