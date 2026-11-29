"""The loopback forwarder.

Two TCP listeners on 127.0.0.1: an *upstream* port (one media source pushes
whole DATA frames) and a *downstream* port (receivers connect with HELLO).

Two buffering modes, selected at construction:

* ``shared`` -- one :class:`~relay.cache.SharedCache`; sessions only hold
  references to the same immutable payloads inside a per-connection send
  window.  Eviction is whole-segment; a session that missed an evicted range
  gets a GAP marker and continues at the next complete segment.

* ``copy`` -- one :class:`~relay.cache.CopyQueue` per connection; every
  segment is byte-copied into each queue and dropped whole when the private
  queue is full, again signalled with GAP.

Pipeline decoupling (why the slow peer cannot block anyone else)
----------------------------------------------------------------
The upstream handler only reads whole frames and puts them on a bounded
``asyncio.Queue``.  A separate *distributor* task drains that queue and feeds
the cache / per-connection queues.  Each session runs its own *reader* (ACKs)
and *pump* (the sole writer of its socket).  When the slow receiver stops
reading, only its own pump blocks on socket backpressure; the fast receiver
keeps ACKing, which keeps freeing its window, which keeps the distributor
draining the upstream queue -- so neither the fast receiver nor the source is
ever held up by the slow one.  The queue can only fill when *all* downstreams
stall; then backpressure reaches the source, which is correct behaviour.
"""

from __future__ import annotations

import asyncio
import contextlib

from . import protocol as p
from .cache import CopyQueue, GapMarker, Segment, SharedCache

MODE_SHARED = "shared"
MODE_COPY = "copy"

SAMPLE_INTERVAL = 0.005  # 5 ms global buffer-peak sampler
_INGRESS_EOF = object()  # sentinel: upstream finished, drain then finalize


class Metrics:
    """Everything the harness measures for one relay run."""

    def __init__(self, mode: str):
        self.mode = mode
        self.delivered: dict[str, list[int]] = {"fast": [], "slow": []}
        self.delivery_order: dict[str, list[int]] = {"fast": [], "slow": []}
        self.gaps: dict[str, list[tuple[int, int]]] = {"fast": [], "slow": []}
        self.acks: dict[str, list[int]] = {"fast": [], "slow": []}
        self.hellos: dict[str, list[int]] = {"fast": [], "slow": []}
        self.byes: dict[str, list[int]] = {"fast": [], "slow": []}
        self.cache_evicted: list[int] = []
        self.queue_dropped: dict[str, list[int]] = {"fast": [], "slow": []}
        # buffer measurements
        self.cache_peak_bytes = 0
        self.cache_peak_segments = 0
        self.per_session_peak_bytes: dict[str, int] = {"fast": 0, "slow": 0}
        self.per_session_peak_segments: dict[str, int] = {"fast": 0, "slow": 0}
        self.global_peak_bytes = 0
        self.global_peak_segments = 0
        self.total_copied_bytes = 0
        # receiver-side timeline (filled in by the receivers)
        self.slow_events: list[str] = []

    def as_dict(self) -> dict:
        return dict(self.__dict__)


class _BaseSession:
    """Per-connection state; the pump is the sole writer of the socket."""

    def __init__(self, name: str, client_id: int, reader, writer, metrics: Metrics,
                 window_segments: int, expected_id: int):
        self.name = name
        self.client_id = client_id
        self.reader = reader
        self.writer = writer
        self.metrics = metrics
        self.window_segments = window_segments
        self.expected_id = expected_id  # next id this stream must deliver/gap
        self.gap_from: int | None = None  # first id of an unresolved gap
        self.inflight: list[Segment] = []  # sent, not yet acked
        # Edge-triggered wake event.  Producers call _notify() (set) after any
        # state change; the pump consumes it via wait_ready(), which loops so
        # that a false predicate ALWAYS awaits (never returns early), which is
        # what prevents the busy-spin.
        self._wake = asyncio.Event()
        self.pump_task: asyncio.Task | None = None
        self.closed = False
        self.final_id: int | None = None

    def note_inflight(self) -> None:
        total = sum(s.size for s in self.inflight)
        if total > self.metrics.per_session_peak_bytes[self.name]:
            self.metrics.per_session_peak_bytes[self.name] = total
        if len(self.inflight) > self.metrics.per_session_peak_segments[self.name]:
            self.metrics.per_session_peak_segments[self.name] = len(self.inflight)

    def handle_ack(self, ack_id: int) -> None:
        before = len(self.inflight)
        self.inflight = [s for s in self.inflight if s.seg_id > ack_id]
        if len(self.inflight) != before:
            self.metrics.acks[self.name].append(ack_id)
        # An ACK frees a window slot; the pump may now be able to send.
        # This is the wakeup a window-blocked pump is waiting for.
        self._notify()

    def _notify(self) -> None:
        # Safe to call from synchronous code (ACK handler, distributor).
        # Setting an already-set event is a no-op; wait_ready() loops on the
        # actual predicate, so a notification with no waiter is never lost.
        self._wake.set()

    async def send_data(self, seg: Segment) -> None:
        header, payload = p.data_frame(seg.seg_id, seg.payload)
        await p.write_frame(self.writer, header, payload)
        self.inflight.append(seg)
        self.note_inflight()
        self.metrics.delivered[self.name].append(seg.seg_id)
        self.metrics.delivery_order[self.name].append(seg.seg_id)

    async def send_gap(self, next_id: int, count: int) -> None:
        if count <= 0:
            return
        await p.write_frame(self.writer, p.gap_frame(next_id, count))
        self.metrics.gaps[self.name].append((next_id, count))

    async def send_bye(self) -> None:
        assert self.final_id is not None
        await p.write_frame(self.writer, p.bye_frame(self.final_id))
        self.metrics.byes[self.name].append(self.final_id)

    async def reader_loop(self) -> None:
        """Consume client frames; only ACK is meaningful on a live session."""
        try:
            while True:
                magic, arg1, _arg2, _payload = await p.read_frame(self.reader)
                if magic == p.MAGIC_ACK:
                    self.handle_ack(arg1)
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            # Peer went away (e.g. the slow receiver reconnecting).  The pump
            # is torn down with the session; any half-written frame dies with
            # this socket and can never appear on the new connection.
            self.closed = True
            self._notify()

    async def run(self) -> None:
        """Handler entry point: reader + pump share one socket, one writer."""
        self.pump_task = asyncio.create_task(self._pump())
        try:
            await self.reader_loop()
        finally:
            self.closed = True
            self._notify()
            self.pump_task.cancel()
            with contextlib.suppress(Exception):
                await self.pump_task
            with contextlib.suppress(Exception):
                self.writer.close()
                await self.writer.wait_closed()

    async def wait_ready(self) -> None:
        """Block until this session's pump predicate becomes true.

        Loop-and-wait: while the predicate is false, clear the event and
        await it.  The ``await`` always yields control to the event loop (so
        the ACK reader can run), and a _notify() landing after the clear sets
        the event again -- neither a lost wakeup nor a busy-spin is possible.
        """
        while not self._ready():
            self._wake.clear()
            if self._ready():
                return
            await self._wake.wait()

    def _ready(self) -> bool:  # pragma: no cover - overridden
        raise NotImplementedError


class _SharedSession(_BaseSession):
    def __init__(self, *args, cache: SharedCache, **kwargs):
        super().__init__(*args, **kwargs)
        self.cache = cache

    def _first_cached_above(self, seg_id: int) -> Segment | None:
        for sid in self.cache.snapshot_ids():
            if sid > seg_id:
                return self.cache.get(sid)
        return None

    def _ready(self) -> bool:
        if len(self.inflight) >= self.window_segments:
            return False
        if self.cache.has(self.expected_id) or self._first_cached_above(self.expected_id):
            return True
        return self.final_id is not None

    async def _pump(self) -> None:
        try:
            while True:
                if self.closed:
                    return
                if len(self.inflight) >= self.window_segments:
                    await self.wait_ready()
                    continue
                seg = self.cache.get(self.expected_id)
                if seg is not None:
                    if self.gap_from is not None:
                        await self.send_gap(seg.seg_id, seg.seg_id - self.gap_from)
                        self.gap_from = None
                    await self.send_data(seg)
                    self.expected_id = seg.seg_id + 1
                    continue
                later = self._first_cached_above(self.expected_id)
                if later is not None:
                    # Whole missing range -> one GAP, then resume at the next
                    # complete segment.  Partial/old bytes are never re-sent.
                    base = self.gap_from if self.gap_from is not None else self.expected_id
                    await self.send_gap(later.seg_id, later.seg_id - base)
                    self.gap_from = None
                    self.expected_id = later.seg_id
                    continue
                if self.final_id is not None:
                    base = self.gap_from if self.gap_from is not None else self.expected_id
                    if base <= self.final_id:
                        await self.send_gap(self.final_id + 1, self.final_id - base + 1)
                        self.gap_from = None
                    await self.send_bye()
                    return
                await self.wait_ready()
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            return


class _CopySession(_BaseSession):
    def __init__(self, *args, byte_cap: int, **kwargs):
        super().__init__(*args, **kwargs)
        self.queue = CopyQueue(byte_cap, self.name)

    def _ready(self) -> bool:
        # The data window still applies after finalize; final_id only makes
        # the empty-queue path (flush GAP/BYE) runnable, never lets a queued
        # data segment skip the window -- otherwise the pump busy-spins.
        if not self.queue:
            return self.final_id is not None
        head = self.queue.head()
        if isinstance(head, GapMarker):
            return True  # control frames bypass the data window
        # A queued data segment is sendable exactly when the window has room.
        return len(self.inflight) < self.window_segments

    def offer(self, seg_id: int, payload: bytes) -> None:
        """Called by the distributor for every fresh whole segment."""
        if seg_id > self.expected_id and self.gap_from is None:
            self.gap_from = self.expected_id  # produced while disconnected
        if self.queue.enqueue_copy(seg_id, payload):
            if self.gap_from is not None:
                # FIFO order: GAP marker immediately before the segment that
                # ends the gap, so the stream can never silently jump ids.
                self.queue.enqueue_gap(GapMarker(seg_id, seg_id - self.gap_from))
                self.gap_from = None
            self.expected_id = seg_id + 1
            self.metrics.total_copied_bytes += len(payload)
        else:
            if self.gap_from is None:
                self.gap_from = seg_id
            self.metrics.queue_dropped[self.name].append(seg_id)
        self._notify()

    def finalize_peaks(self) -> None:
        qb = self.queue.peak_bytes
        ib = sum(s.size for s in self.inflight)
        if qb + ib > self.metrics.per_session_peak_bytes[self.name]:
            self.metrics.per_session_peak_bytes[self.name] = qb + ib
        qs = self.queue.peak_segments
        if qs + len(self.inflight) > self.metrics.per_session_peak_segments[self.name]:
            self.metrics.per_session_peak_segments[self.name] = qs + len(self.inflight)

    async def _pump(self) -> None:
        try:
            while True:
                if self.closed:
                    return
                if not self.queue:
                    if self.final_id is not None:
                        if self.gap_from is not None:
                            await self.send_gap(
                                self.final_id + 1, self.final_id - self.gap_from + 1
                            )
                            self.gap_from = None
                        await self.send_bye()
                        return
                    await self.wait_ready()
                    continue
                # Peek without dequeuing: a data segment stays put while the
                # window is full, so no stale "queued but unsendable" state can
                # confuse the readiness check / wake event.
                head = self.queue.head()
                if isinstance(head, GapMarker):
                    self.queue.dequeue()  # control frames bypass the window
                    await self.send_gap(head.next_id, head.count)
                    continue
                if len(self.inflight) >= self.window_segments:
                    await self.wait_ready()  # an ACK will wake us
                    continue
                item = self.queue.dequeue()
                await self.send_data(item)
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            return


class Forwarder:
    def __init__(self, mode: str, cache_cap_bytes: int, window_segments: int):
        assert mode in (MODE_SHARED, MODE_COPY)
        self.mode = mode
        self.cache_cap_bytes = cache_cap_bytes
        self.window_segments = window_segments
        self.metrics = Metrics(mode=mode)
        self._up_server: asyncio.AbstractServer | None = None
        self._down_server: asyncio.AbstractServer | None = None
        self._sessions: dict[int, _BaseSession] = {}
        self._cache: SharedCache | None = (
            SharedCache(cache_cap_bytes) if mode == MODE_SHARED else None
        )
        self._final_id: int | None = None
        self._max_seen_id = -1
        self._sampler: asyncio.Task | None = None
        self._distributor: asyncio.Task | None = None
        # Bounded decoupling queue: deep enough to keep a fast window fed plus
        # one cache's worth of slack, small enough to bound relay memory.
        self._ingress: asyncio.Queue[Segment] = asyncio.Queue(
            maxsize=window_segments * 2 + max(2, cache_cap_bytes // 4096)
        )

    @property
    def upstream_port(self) -> int:
        return self._up_server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

    @property
    def downstream_port(self) -> int:
        return self._down_server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

    async def start(self) -> tuple[int, int]:
        self._up_server = await asyncio.start_server(self._handle_upstream, "127.0.0.1", 0)
        self._down_server = await asyncio.start_server(
            self._handle_downstream, "127.0.0.1", 0
        )
        self._distributor = asyncio.create_task(self._distribute())
        self._sampler = asyncio.create_task(self._sample_peaks())
        return self.upstream_port, self.downstream_port

    async def stop(self) -> None:
        if self._sampler:
            self._sampler.cancel()
        for s in list(self._sessions.values()):
            s.closed = True
            s._notify()
        if self._up_server:
            self._up_server.close()
        if self._down_server:
            self._down_server.close()
        for s in list(self._sessions.values()):
            if s.pump_task:
                s.pump_task.cancel()
            with contextlib.suppress(Exception):
                s.writer.close()
        if self._up_server:
            await self._up_server.wait_closed()
        if self._down_server:
            await self._down_server.wait_closed()
        if self._distributor:
            self._distributor.cancel()
            with contextlib.suppress(Exception):
                await self._distributor

    # ------------------------------------------------------------- peak sampling
    async def _sample_peaks(self) -> None:
        try:
            while True:
                await asyncio.sleep(SAMPLE_INTERVAL)
                if self.mode == MODE_SHARED:
                    assert self._cache is not None
                    bytes_total = self._cache.total_bytes  # unique shared bytes
                    seg_total = self._cache.current_segments
                else:
                    bytes_total = 0
                    seg_total = 0
                    for s in self._sessions.values():
                        assert isinstance(s, _CopySession)
                        s.finalize_peaks()
                        bytes_total += s.queue.total_bytes + sum(
                            x.size for x in s.inflight
                        )
                        seg_total += s.queue.segment_count() + len(s.inflight)
                if bytes_total > self.metrics.global_peak_bytes:
                    self.metrics.global_peak_bytes = bytes_total
                if seg_total > self.metrics.global_peak_segments:
                    self.metrics.global_peak_segments = seg_total
        except asyncio.CancelledError:
            return

    # ------------------------------------------------------------------ upstream
    async def _handle_upstream(self, reader, writer) -> None:
        """Only reads whole frames; never touches downstream sockets."""
        try:
            while True:
                try:
                    magic, seg_id, _size, payload = await p.read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                if magic != p.MAGIC_DATA or payload is None:
                    continue
                # Backpressure here can only happen if ALL downstreams stall.
                await self._ingress.put(Segment(seg_id, payload))
        finally:
            # EOF marker: distributor drains everything queued, then finalizes.
            await self._ingress.put(_INGRESS_EOF)  # type: ignore[arg-type]
            with contextlib.suppress(Exception):
                writer.close()

    async def _distribute(self) -> None:
        """Single consumer of the ingress queue -> cache or private copies."""
        try:
            while True:
                item = await self._ingress.get()
                if item is _INGRESS_EOF:
                    break
                segment = item
                self._max_seen_id = max(self._max_seen_id, segment.seg_id)
                if self.mode == MODE_SHARED:
                    evicted = self._cache.put(segment)  # type: ignore[union-attr]
                    if evicted:
                        self.metrics.cache_evicted.extend(evicted)
                    self.metrics.cache_peak_bytes = self._cache.peak_bytes  # type: ignore[union-attr]
                    self.metrics.cache_peak_segments = self._cache.peak_segments  # type: ignore[union-attr]
                else:
                    for session in list(self._sessions.values()):
                        assert isinstance(session, _CopySession)
                        session.offer(segment.seg_id, segment.payload)
                for session in list(self._sessions.values()):
                    session._notify()
        except asyncio.CancelledError:
            return
        # Upstream finished and every queued segment has been distributed.
        self._final_id = self._max_seen_id
        for session in list(self._sessions.values()):
            session.final_id = self._final_id
            session._notify()

    # ---------------------------------------------------------------- downstream
    async def _handle_downstream(self, reader, writer) -> None:
        try:
            magic, resume_id, client_id, _ = await p.read_frame(reader)
        except asyncio.IncompleteReadError:
            writer.close()
            return
        if magic != p.MAGIC_HELLO or client_id not in (p.CLIENT_FAST, p.CLIENT_SLOW):
            writer.close()
            return

        name = "fast" if client_id == p.CLIENT_FAST else "slow"
        self.metrics.hellos[name].append(resume_id)

        old = self._sessions.pop(client_id, None)
        if old is not None:
            # Reconnect: retire the old socket and any half-written frame on it.
            old.closed = True
            old._notify()
            if old.pump_task:
                old.pump_task.cancel()
            with contextlib.suppress(Exception):
                old.writer.close()
            if isinstance(old, _CopySession):
                old.finalize_peaks()

        if self.mode == MODE_SHARED:
            expected, gap_from = self._resume_shared(resume_id)
            session: _BaseSession = _SharedSession(
                name, client_id, reader, writer, self.metrics,
                self.window_segments, expected_id=expected,
                cache=self._cache,  # type: ignore[arg-type]
            )
        else:
            session = _CopySession(
                name, client_id, reader, writer, self.metrics,
                self.window_segments, expected_id=resume_id,
                byte_cap=self.cache_cap_bytes,
            )
            # A fresh private queue cannot contain anything below resume_id.
            # Mark the resume point as the start of a potential gap: it is
            # closed by a GAP marker in front of the next delivered segment,
            # or flushed as a tail GAP at BYE if no further segment arrives.
            gap_from = resume_id
        session.gap_from = gap_from
        if self._final_id is not None:
            session.final_id = self._final_id
        self._sessions[client_id] = session
        try:
            await session.run()
        except (asyncio.CancelledError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            if isinstance(session, _CopySession):
                session.finalize_peaks()
            if self._sessions.get(client_id) is session:
                self._sessions.pop(client_id, None)
            with contextlib.suppress(Exception):
                writer.close()

    def _resume_shared(self, resume_id: int) -> tuple[int, int | None]:
        """Reconnect rule: start at the next *complete* segment in the cache.

        Everything below the cache's current head has been evicted; the missing
        range becomes a GAP instead of being spliced onto the new stream.
        Returns ``(expected_id, gap_from)`` where gap_from is set when the
        resume point itself is already gone.
        """
        head = self._cache.min_id() if self._cache else None
        if head is None:
            floor = max(self.metrics.cache_evicted, default=-1) + 1
            expected = max(resume_id, floor)
        else:
            expected = max(resume_id, head)
        return expected, (resume_id if expected > resume_id else None)
