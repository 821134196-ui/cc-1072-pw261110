"""Bounded buffers used by the two relay modes.

SharedCache -- "shared read-only buffer" mode.
    A single deque of whole segments shared by every downstream connection.
    Connections hold references to the same immutable ``bytes`` payloads;
    eviction is whole-segment only, so nobody can ever be handed half a
    segment.

CopyQueue -- "per-connection copy" mode.
    One private deque per downstream connection.  Every enqueue duplicates the
    payload (``bytes(payload)``), so memory grows with the fan-out.  A segment
    that would overflow the byte cap is dropped whole (never split); the queue
    is a strictly ordered mix of ``Segment`` and ``GapMarker`` items.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Segment:
    seg_id: int
    payload: bytes  # immutable -> safe to share by reference

    @property
    def size(self) -> int:
        return len(self.payload)


@dataclass(frozen=True)
class GapMarker:
    """Stream-position marker: ``count`` segments before ``next_id`` are lost."""

    next_id: int
    count: int


class SharedCache:
    def __init__(self, byte_cap: int):
        self._byte_cap = byte_cap
        self._segments: deque[Segment] = deque()
        self._total_bytes = 0
        self._peak_bytes = 0
        self._peak_segments = 0
        self.evicted: list[int] = []  # ids forced out by the byte cap

    @property
    def byte_cap(self) -> int:
        return self._byte_cap

    @property
    def total_bytes(self) -> int:
        return self._total_bytes

    @property
    def peak_bytes(self) -> int:
        return self._peak_bytes

    @property
    def peak_segments(self) -> int:
        return self._peak_segments

    @property
    def current_segments(self) -> int:
        return len(self._segments)

    def min_id(self) -> int | None:
        return self._segments[0].seg_id if self._segments else None

    def has(self, seg_id: int) -> bool:
        return any(s.seg_id == seg_id for s in self._segments)

    def get(self, seg_id: int) -> Segment | None:
        for s in self._segments:
            if s.seg_id == seg_id:
                return s
        return None

    def put(self, segment: Segment) -> list[int]:
        """Insert a whole segment and evict whole oldest segments if needed.

        Returns the list of evicted segment ids (empty when nothing was lost).
        """
        self._segments.append(segment)
        self._total_bytes += segment.size
        evicted: list[int] = []
        while self._segments and self._total_bytes > self._byte_cap:
            old = self._segments.popleft()
            self._total_bytes -= old.size
            evicted.append(old.seg_id)
            self.evicted.append(old.seg_id)
        if self._total_bytes > self._peak_bytes:
            self._peak_bytes = self._total_bytes
        if len(self._segments) > self._peak_segments:
            self._peak_segments = len(self._segments)
        return evicted

    def snapshot_ids(self) -> list[int]:
        return [s.seg_id for s in self._segments]


class CopyQueue:
    """Private per-connection FIFO of ``Segment`` / ``GapMarker`` items."""

    def __init__(self, byte_cap: int, client_name: str):
        self._byte_cap = byte_cap
        self._client_name = client_name
        self._items: deque[Segment | GapMarker] = deque()
        self._total_bytes = 0  # Segment payload bytes only
        self._peak_bytes = 0
        self._peak_segments = 0
        self.dropped: list[int] = []  # ids refused because the queue was full

    @property
    def byte_cap(self) -> int:
        return self._byte_cap

    @property
    def total_bytes(self) -> int:
        return self._total_bytes

    @property
    def peak_bytes(self) -> int:
        return self._peak_bytes

    @property
    def peak_segments(self) -> int:
        return self._peak_segments

    def fits(self, size: int) -> bool:
        return self._total_bytes + size <= self._byte_cap

    def enqueue_copy(self, seg_id: int, payload: bytes) -> bool:
        """Duplicate ``payload`` into the private queue.

        Returns False (segment dropped whole) when it would overflow the cap.
        A ``bytearray`` copy is forced on purpose: ``bytes(payload)`` is
        optimized by CPython to return the same immutable object, which would
        silently turn the "copy" mode into another zero-copy share.
        """
        size = len(payload)
        if not self.fits(size):
            self.dropped.append(seg_id)
            return False
        private = bytes(bytearray(payload))  # guaranteed distinct buffer
        assert size == 0 or private is not payload
        self._items.append(Segment(seg_id, private))
        self._total_bytes += size
        if self._total_bytes > self._peak_bytes:
            self._peak_bytes = self._total_bytes
        if self.segment_count() > self._peak_segments:
            self._peak_segments = self.segment_count()
        return True

    def enqueue_gap(self, marker: GapMarker) -> None:
        self._items.append(marker)

    def head(self) -> Segment | GapMarker | None:
        """Peek at the front item without removing it."""
        return self._items[0] if self._items else None

    def dequeue(self) -> Segment | GapMarker | None:
        if not self._items:
            return None
        item = self._items.popleft()
        if isinstance(item, Segment):
            self._total_bytes -= item.size
        return item

    def segment_count(self) -> int:
        return sum(1 for i in self._items if isinstance(i, Segment))

    def __bool__(self) -> bool:
        return bool(self._items)
