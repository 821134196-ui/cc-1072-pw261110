# Loopback Media-Segment Relay

A media-segment forwarder that sends and receives whole segments over **real
loopback TCP** (`127.0.0.1`), with one fast and one slow receiver sharing a
single upstream. It implements the same relay twice, switching only the
buffering strategy, and measures the difference.

## What it demonstrates

* A **fast receiver** (always reads, always ACKs) and a **slow receiver** share
  one upstream. When the slow side stalls, the fast side is never slowed down.
* When the buffer fills, the slow side is allowed to **catch up from the next
  complete segment**: the missing range is announced with a `GAP` marker.
  Eviction/drop is always **whole-segment** — a stale, half-read segment on a
  dead connection can never be spliced together with a new segment.
* The slow receiver performs the required failure sequence:
  1. read segments normally, ACKing each;
  2. **stall at a segment header** — read only the 10-byte frame header, never
     the payload;
  3. **pause protocol acknowledgements** while the upstream keeps producing;
  4. close the half-read connection and **reconnect with `HELLO(resume_id)`**.
* Two buffering modes are measured against each other:
  * `shared` — one read-only `bytes` cache; connections hold references
    (zero-copy), eviction is whole-segment from the tail.
  * `copy` — a private per-connection queue; every segment is byte-copied on
    enqueue and dropped whole when the private cap is exceeded.

## Architecture

```
 media source ──TCP(loopback)──> [upstream handler] ──> bounded ingress Queue
                                        │ (only reads whole frames)
                                        ▼
                                  [distributor task]
                       shared: SharedCache.put()   /   copy: per-session offer()
                                        │
            ┌───────────────────────────┴───────────────────────────┐
            ▼                                                         ▼
   fast session: reader(ACK) + pump(sole writer)            slow session: same pair
        independent sockets; a blocked slow pump never touches the fast one
```

The upstream handler is deliberately decoupled from downstream delivery: it
only reads whole frames and puts them on a bounded queue. A separate
distributor task feeds the cache or the per-connection queues. Each session has
its own reader (ACKs) and pump (the only writer of its socket). A blocked slow
socket therefore stalls only its own pump; the fast receiver keeps ACKing,
which keeps freeing its window, so neither the fast receiver nor the source is
held up by the slow peer.

Wakeups use an edge-triggered `asyncio.Event` with a loop-and-wait predicate
(`wait_ready`): while the predicate is false the pump always truly awaits, so
there is no busy-spin and no lost wakeup.

## Wire protocol (`relay/protocol.py`)

Fixed 10-byte big-endian header `>HII` (`magic, arg1, arg2`); `DATA` appends
`arg2` payload bytes. A frame is only acted on once fully read, so a partial
header/payload at EOF raises rather than masquerading as a segment.

| Frame  | Direction        | Meaning |
|--------|------------------|---------|
| DATA   | server → client  | one whole segment `(seg_id, payload)` |
| ACK    | client → server  | acks every id ≤ `ack_id`, frees a window slot |
| GAP    | server → client  | `count` segments before `next_id` are permanently lost |
| HELLO  | client → server  | (re-)connect, resume at `resume_id` |
| BYE    | server → client  | upstream finished after `final_id` |

## Running

```bash
# text report for both modes (all sockets are real loopback TCP)
python3 -m relay

# machine-readable metrics too
python3 -m relay --json metrics.json

# knobs
python3 -m relay --segments 60 --segment-size 4096 --source-interval 0.02 \
                 --cache-cap-segments 8 --window-segments 2 \
                 --stall-after 6 --stall-seconds 0.3
```

Tests use only the standard library (`unittest`):

```bash
python3 -m unittest discover -t . -s relay/tests
```

## How to read the measurements

For each mode the report prints:

* **slow LOST segment ids** — reconstructed exactly from `GAP` markers and the
  final `BYE`; delivered + lost always partitions the full id set (asserted).
* **fast received order** — must be `0..N-1` with no gaps, plus inter-arrival
  timings *during* the slow stall to prove it kept pace with the source.
* **buffer peaks** — shared cache bytes/segments (one physical copy, reference
  shared) versus duplicated per-connection bytes/segments, and a 5 ms sampled
  global peak for each mode.

Typical shape with the default config (60 × 4 KiB segments, 8-segment cap,
300 ms ACK pause):

| metric                         | shared | per-connection copy |
|--------------------------------|-------:|--------------------:|
| slow segments lost             | 8      | 16 |
| fast segments received         | 60     | 60 |
| global buffer peak             | 32 KiB / 8 seg | 40 KiB / 10 seg |
| duplicated payload bytes       | 0 (refs) | grows with fan-out and queue depth |

The shared cache loses fewer slow-side segments (it can re-serve any still
cached id on reconnect) and holds one physical copy; the copy mode doubles
memory with the fan-out and cannot recover a segment that was never enqueued
into the new private queue, which is why it loses more.

## Correctness invariants (asserted in `relay/harness.py`)

1. no payload corruption → no byte-level splice of a stale partial frame;
2. every receiver sees strictly increasing, unique ids;
3. the fast receiver gets every segment in order and never sees a GAP;
4. the stalled segment is read header-only and is never spliced onto the new
   connection (re-delivery, if any, is a complete re-framed segment);
5. slow delivered + lost partition the full segment set, disjoint;
6. the fast receiver keeps receiving while the slow side is stalled.

## Module layout

| File | Responsibility |
|------|----------------|
| `relay/protocol.py`  | framed codec, deterministic verifiable payloads |
| `relay/cache.py`     | `SharedCache` (zero-copy) and `CopyQueue` (private copies) |
| `relay/forwarder.py` | TCP listeners, ingress queue, distributor, session pumps, metrics |
| `relay/source.py`    | deterministic segment producer |
| `relay/receivers.py` | fast client and the stall/ACK-pause/reconnect slow client |
| `relay/harness.py`   | runs both modes, collects metrics, checks invariants |
| `relay/__main__.py`  | CLI |
