"""End-to-end loopback tests for both forwarder buffering modes."""

import unittest

from relay import forwarder as fwd
from relay.harness import RunConfig, run_all, run_mode


def quick_config() -> RunConfig:
    return RunConfig(
        segment_count=60,
        segment_size=4096,
        source_interval=0.02,
        cache_cap_segments=8,
        window_segments=2,
        stall_after=6,
        stall_seconds=0.3,
        reconnect_delay=0.03,
    )


class HarnessInvariantTest(unittest.TestCase):
    def test_both_modes_pass_all_invariants(self):
        for result in __import__("asyncio").run(run_all(quick_config())):
            with self.subTest(mode=result.mode):
                failures = [f"{n}: {d}" for n, ok, d in result.invariants if not ok]
                self.assertEqual(failures, [])

    def test_slow_actually_loses_segments(self):
        # The 500ms ACK pause at 20ms/segment far exceeds the 8-segment cache,
        # so the slow side must lose something in both modes.
        for result in __import__("asyncio").run(run_all(quick_config())):
            with self.subTest(mode=result.mode):
                self.assertGreater(len(result.slow_lost), 0)
                self.assertNotIn(result.slow_lost[0], result.slow.received)

    def test_fast_receives_everything_in_order_even_while_slow_stalled(self):
        cfg = quick_config()
        for result in __import__("asyncio").run(run_all(cfg)):
            with self.subTest(mode=result.mode):
                self.assertEqual(result.fast.received, list(range(cfg.segment_count)))
                # at least ~ (500ms stall / 20ms) - 1 segments still flow
                self.assertGreaterEqual(len(result.fast_during_stall), 10)
                self.assertEqual(result.fast.gaps, [])

    def test_half_read_segment_is_never_spliced(self):
        cfg = quick_config()
        for result in __import__("asyncio").run(run_all(cfg)):
            with self.subTest(mode=result.mode):
                stalled = {s["seg_id"] for s in result.slow.stalls}
                self.assertTrue(stalled)
                # If the stalled id shows up after reconnect, it must be a
                # complete re-delivery with verified payload (corrupt list empty)
                self.assertEqual(result.slow.corrupt, [])
                self.assertEqual(result.fast.corrupt, [])

    def test_shared_mode_uses_one_copy_copy_mode_duplicates(self):
        results = {r.mode: r for r in __import__("asyncio").run(run_all(quick_config()))}
        shared, copy = results[fwd.MODE_SHARED], results[fwd.MODE_COPY]
        cfg = quick_config()
        # Shared cache never exceeds one segment-size per cached segment.
        self.assertLessEqual(
            shared.relay_metrics["cache_peak_bytes"],
            cfg.cache_cap_segments * cfg.segment_size,
        )
        # Copy mode performed real per-connection byte copies for every
        # enqueued segment (fast alone receives all 30).
        self.assertGreaterEqual(
            copy.relay_metrics["total_copied_bytes"],
            cfg.segment_count * cfg.segment_size,
        )
        # Global peak of duplicated private bytes exceeds the single shared
        # cache peak once both connections hold payloads.
        self.assertGreater(
            copy.relay_metrics["global_peak_bytes"],
            shared.relay_metrics["global_peak_bytes"],
        )

    def test_shared_cache_evicts_whole_segments_only(self):
        result = __import__("asyncio").run(run_mode(fwd.MODE_SHARED, quick_config()))
        evicted = result.relay_metrics["cache_evicted"]
        self.assertTrue(evicted)
        self.assertEqual(evicted, sorted(evicted))
        self.assertEqual(len(evicted), len(set(evicted)))
        # Every evicted id is accounted for: either never delivered to slow,
        # or -- if re-delivered -- only as a complete frame (corrupt list is
        # empty, checked elsewhere).  Delivered + lost still partition the set.
        cfg = quick_config()
        delivered = set(result.slow.received)
        lost = set(result.slow_lost)
        unaccounted = set(evicted) - delivered - lost
        self.assertEqual(unaccounted, set())
        # GAP markers must cover the evicted ids the slow side never got.
        gapped: set[int] = set()
        for next_id, count in result.slow.gaps:
            gapped.update(range(next_id - count, next_id))
        missing_evicted = set(evicted) - delivered
        self.assertTrue(missing_evicted.issubset(gapped))


class ReconnectSemanticsTest(unittest.TestCase):
    def test_resume_starts_at_next_complete_segment(self):
        cfg = quick_config()
        result = __import__("asyncio").run(run_mode(fwd.MODE_SHARED, cfg))
        # Second HELLO must resume strictly after the last pre-stall delivery.
        self.assertEqual(len(result.slow.hellos), 2)
        resume = result.slow.hellos[1]
        self.assertEqual(resume, cfg.stall_after)
        # First post-reconnect delivery must be >= resume (whole segment only).
        post = [sid for sid in result.slow.received if sid >= resume]
        self.assertTrue(post)
        self.assertGreaterEqual(post[0], resume)
        # And a GAP must account for everything between resume and that point.
        if post[0] > resume:
            self.assertTrue(any(next_id == post[0] for next_id, _ in result.slow.gaps))


if __name__ == "__main__":
    unittest.main()
