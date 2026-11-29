"""Deterministic media-segment source, connected over loopback TCP."""

from __future__ import annotations

import asyncio
import contextlib

from . import protocol as p


async def run_source(upstream_port: int, segment_count: int, segment_size: int,
                     interval: float) -> None:
    """Push ``segment_count`` DATA frames with ids 0..N-1, then half-close."""
    reader, writer = await asyncio.open_connection("127.0.0.1", upstream_port)
    try:
        for seg_id in range(segment_count):
            payload = p.payload_for(seg_id, segment_size)
            header, body = p.data_frame(seg_id, payload)
            await p.write_frame(writer, header, body)
            if interval:
                await asyncio.sleep(interval)
        # Flush then signal end-of-stream so the forwarder learns final_id.
        await writer.drain()
        writer.write_eof()
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
