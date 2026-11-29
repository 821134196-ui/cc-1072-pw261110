"""Experiment harness: run both buffering modes and collect the measurements.

For each mode a brand-new forwarder, source and both receivers are started on
real loopback TCP sockets (127.0.0.1, ephemeral ports), and the run yields:

* which exact segments the slow receiver lost (reconstructed from GAP/BYE),
* the order the fast receiver got everything in (with stall-window timing),
* buffer peaks: shared-cache bytes/segments vs. duplicated per-connection
  bytes/segments, including the global sampled peak in each mode,
* hard correctness invariants (no corruption, monotonic order, no splicing).
"""

from __future__ import annotations

import asyncio
import statistics
from dataclasses import asdict, dataclass, field

from . import forwarder as fwd
from . import receivers as rcv
from .source import run_source


@dataclass
class RunConfig:
    segment_count: int = 60
    segment_size: int = 4096
    source_interval: float = 0.02          # 20 ms between segments (~1.2s total)
    cache_cap_segments: int = 8            # shared cache / per-connection cap
    window_segments: int = 2               # per-connection send window
    stall_after: int = 6                   # slow receiver stalls after 6 DATA
    stall_seconds: float = 0.3             # header-only stall, ACKs paused
    reconnect_delay: float = 0.03


@dataclass
class ModeResult:
    mode: str
    config: RunConfig
    fast: rcv.ReceiverStats
    slow: rcv.ReceiverStats
    relay_metrics: dict
    slow_lost: list[int] = field(default_factory=list)
    fast_during_stall: list[int] = field(default_factory=list)
    fast_gap_ms_during_stall: list[float] = field(default_factory=list)
    invariants: list[tuple[str, bool, str]] = field(default_factory=list)


async def run_mode(mode: str, cfg: RunConfig) -> ModeResult:
    cap_bytes = cfg.cache_cap_segments * cfg.segment_size
    relay = fwd.Forwarder(mode, cache_cap_bytes=cap_bytes,
                          window_segments=cfg.window_segments)
    up_port, down_port = await relay.start()
    try:
        source_task = asyncio.create_task(
            run_source(up_port, cfg.segment_count, cfg.segment_size,
                       cfg.source_interval)
        )
        fast_task = asyncio.create_task(rcv.run_fast(down_port))
        slow_task = asyncio.create_task(
            rcv.run_slow(
                down_port, cfg.stall_after, cfg.stall_seconds,
                cfg.reconnect_delay, relay.metrics.slow_events,
            )
        )
        fast, slow = await asyncio.gather(fast_task, slow_task)
        await source_task
        # Let the relay process upstream EOF / final BYE flushes.
        await asyncio.sleep(0.1)
    finally:
        await relay.stop()

    result = ModeResult(
        mode=mode, config=cfg, fast=fast, slow=slow,
        relay_metrics=relay.metrics.as_dict(),
    )
    result.slow_lost = slow.lost_ids(cfg.segment_count)
    result.fast_during_stall = [
        sid for sid, ts in fast.timestamps.items()
        if slow.stall_abs <= ts <= slow.reconnect_abs
    ]
    ordered = sorted(fast.timestamps, key=lambda s: fast.timestamps[s])
    for a, b in zip(ordered, ordered[1:]):
        if slow.stall_abs <= fast.timestamps[b] <= slow.reconnect_abs:
            result.fast_gap_ms_during_stall.append(
                (fast.timestamps[b] - fast.timestamps[a]) * 1000.0
            )
    _check_invariants(result, cfg)
    return result


def _check_invariants(result: ModeResult, cfg: RunConfig) -> None:
    inv = result.invariants

    def check(name: str, ok: bool, detail: str = "") -> None:
        inv.append((name, ok, detail))

    # 1. payloads intact -> no splice of a stale partial frame into new data
    check("no payload corruption (no byte-level splicing)",
          not result.fast.corrupt and not result.slow.corrupt,
          f"corrupt={result.fast.corrupt + result.slow.corrupt}")

    # 2. every receiver sees strictly increasing segment ids, no duplicates
    for stats in (result.fast, result.slow):
        check(f"{stats.name}: strictly increasing ids, no duplicates",
              stats.received == sorted(set(stats.received)),
              f"received={stats.received}")

    # 3. fast receiver got every segment and was never gapped
    check("fast receiver got every segment in order",
          result.fast.received == list(range(cfg.segment_count)),
          f"first missing = {sorted(set(range(cfg.segment_count)) - set(result.fast.received))[:5]}")
    check("fast receiver never saw a GAP",
          not result.fast.gaps, f"gaps={result.fast.gaps}")

    # 4. the half-read stalled segment cannot have been delivered half-size.
    #    Re-delivery as a brand-new complete frame is fine; what must never
    #    happen is a spliced/partial payload, which the corrupt list guards.
    stall_ids = [s["seg_id"] for s in result.slow.stalls]
    check("stalled segment: header-only read never spliced onto new stream",
          all(s["header_read"] and not s["payload_read"] for s in result.slow.stalls)
          and not result.slow.corrupt and not result.fast.corrupt,
          f"stalls={stall_ids} corrupt={result.slow.corrupt}")

    # 5. loss accounting: delivered + lost == full set, disjoint
    delivered = set(result.slow.received)
    lost = set(result.slow_lost)
    check("slow: delivered and lost partition the segment set",
          delivered.isdisjoint(lost)
          and delivered | lost == set(range(cfg.segment_count)),
          f"unaccounted={sorted(set(range(cfg.segment_count)) - delivered - lost)}")

    # 6. fast kept pacing during the slow stall (segments kept arriving)
    check("fast kept receiving while slow was stalled/ACK-paused",
          len(result.fast_during_stall) >= 2,
          f"ids during stall={result.fast_during_stall}")


async def run_all(cfg: RunConfig) -> list[ModeResult]:
    return [await run_mode(fwd.MODE_SHARED, cfg),
            await run_mode(fwd.MODE_COPY, cfg)]


def summarize(results: list[ModeResult]) -> str:
    cfg = results[0].config
    lines: list[str] = []
    lines.append("=" * 78)
    lines.append("LOOPBACK MEDIA-SEGMENT RELAY — MEASUREMENT REPORT")
    lines.append(
        f"segments={cfg.segment_count} x {cfg.segment_size}B, "
        f"source every {cfg.source_interval * 1000:.0f}ms | "
        f"cap={cfg.cache_cap_segments} seg ({cfg.cache_cap_segments * cfg.segment_size}B), "
        f"window={cfg.window_segments} seg"
    )
    lines.append(
        f"slow receiver: read {cfg.stall_after} seg -> stall at next segment's "
        f"HEADER only -> pause ACKs {cfg.stall_seconds * 1000:.0f}ms -> "
        f"reconnect HELLO(resume)"
    )
    lines.append("=" * 78)

    for r in results:
        lines.append("")
        lines.append(f"### MODE: {r.mode.upper()} BUFFER")
        lines.append("-" * 78)
        lines.append("SLOW RECEIVER TIMELINE")
        lines.extend(f"  {e}" for e in r.slow.events)
        lines.append("")
        lines.append(f"  slow segments received ({len(r.slow.received)}): "
                     f"{r.slow.received}")
        lines.append(f"  slow GAP markers (next_id,count): {r.slow.gaps}")
        lines.append(f"  slow LOST segment ids ({len(r.slow_lost)}): {r.slow_lost}")
        lines.append(f"  slow HELLO resumes: {r.slow.hellos}  BYE: {r.slow.byes}")
        lines.append("")
        lines.append("FAST RECEIVER")
        lines.append(f"  received order ({len(r.fast.received)}): "
                     f"{r.fast.received}")
        lines.append(f"  gaps: {r.fast.gaps}  total duration: "
                     f"{r.fast.duration * 1000:.1f} ms")
        lines.append(f"  segments delivered while slow was stalled "
                     f"({len(r.fast_during_stall)}): {r.fast_during_stall}")
        if r.fast_gap_ms_during_stall:
            lines.append(
                "  fast inter-arrival during slow stall: "
                f"median={statistics.median(r.fast_gap_ms_during_stall):.1f}ms "
                f"max={max(r.fast_gap_ms_during_stall):.1f}ms "
                f"(source interval={cfg.source_interval * 1000:.0f}ms)"
            )
        lines.append("")
        lines.append("BUFFER PEAKS")
        m = r.relay_metrics
        if r.mode == fwd.MODE_SHARED:
            lines.append(f"  shared cache peak: {m['cache_peak_bytes']} B / "
                         f"{m['cache_peak_segments']} segments (one copy, refs shared)")
            lines.append(f"  cache evicted ids: {m['cache_evicted']}")
        else:
            lines.append(f"  total duplicated payload bytes (all private copies): "
                         f"{m['total_copied_bytes']} B "
                         f"(= {m['total_copied_bytes'] // cfg.segment_size} segment copies)")
            lines.append(f"  fast queue drops: {m['queue_dropped']['fast']}")
            lines.append(f"  slow queue drops: {m['queue_dropped']['slow']}")
        lines.append(f"  GLOBAL peak (sampled every 5ms): "
                     f"{m['global_peak_bytes']} B / {m['global_peak_segments']} segments")
        for name in ("fast", "slow"):
            lines.append(
                f"  per-connection peak [{name}]: "
                f"{m['per_session_peak_bytes'][name]} B / "
                f"{m['per_session_peak_segments'][name]} segments "
                f"(inflight window + {'cache refs' if r.mode == fwd.MODE_SHARED else 'private queue'})"
            )
        lines.append("")
        lines.append("INVARIANTS")
        for name, ok, detail in r.invariants:
            mark = "PASS" if ok else "FAIL"
            lines.append(f"  [{mark}] {name}" + (f"  -- {detail}" if detail and not ok else ""))

    # side-by-side comparison
    if len(results) == 2:
        a, b = results
        lines.append("")
        lines.append("### SIDE-BY-SIDE COMPARISON")
        lines.append("-" * 78)
        lines.append(f"{'metric':40s} {'shared':>14s} {'per-conn copy':>14s}")
        rows = [
            ("slow lost segment count",
             len(a.slow_lost), len(b.slow_lost)),
            ("fast segments received",
             len(a.fast.received), len(b.fast.received)),
            ("fast total duration (ms)",
             f"{a.fast.duration * 1000:.1f}", f"{b.fast.duration * 1000:.1f}"),
            ("global buffer peak (B)",
             a.relay_metrics["global_peak_bytes"],
             b.relay_metrics["global_peak_bytes"]),
            ("global buffer peak (segments)",
             a.relay_metrics["global_peak_segments"],
             b.relay_metrics["global_peak_segments"]),
            ("payload bytes held/copied at peak",
             a.relay_metrics["cache_peak_bytes"],
             b.relay_metrics["global_peak_bytes"]),
        ]
        for label, x, y in rows:
            lines.append(f"{label:40s} {str(x):>14s} {str(y):>14s}")
        lines.append("=" * 78)
    return "\n".join(lines)


def results_to_json(results: list[ModeResult]) -> dict:
    def stats_to_dict(s: rcv.ReceiverStats) -> dict:
        d = asdict(s)
        d["timestamps"] = {str(k): v for k, v in s.timestamps.items()}
        return d

    return {
        "results": [
            {
                "mode": r.mode,
                "config": asdict(r.config),
                "fast": stats_to_dict(r.fast),
                "slow": stats_to_dict(r.slow),
                "slow_lost": r.slow_lost,
                "fast_during_stall": r.fast_during_stall,
                "fast_gap_ms_during_stall": r.fast_gap_ms_during_stall,
                "relay_metrics": r.relay_metrics,
                "invariants": [{"name": n, "ok": ok, "detail": d}
                               for n, ok, d in r.invariants],
            }
            for r in results
        ]
    }
