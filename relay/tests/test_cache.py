"""Tests for SharedCache and CopyQueue semantics."""

import unittest

from relay.cache import CopyQueue, GapMarker, Segment, SharedCache


def seg(seg_id: int, size: int = 100) -> Segment:
    return Segment(seg_id, bytes([seg_id & 0xFF]) * size)


class SharedCacheTest(unittest.TestCase):
    def test_eviction_is_whole_segment_only(self):
        cache = SharedCache(byte_cap=300)  # three 100B segments fit
        evicted = []
        for sid in range(5):
            evicted += cache.put(seg(sid))
        # After the 5th put the cache holds the three most recent whole
        # segments; ids 0 and 1 were evicted whole (never split).
        self.assertEqual(cache.snapshot_ids(), [2, 3, 4])
        self.assertEqual(evicted, [0, 1])
        self.assertEqual(cache.total_bytes, 300)
        self.assertEqual(cache.peak_bytes, 300)
        self.assertEqual(cache.peak_segments, 3)
        self.assertTrue(cache.has(4))
        self.assertIsNone(cache.get(0))
        self.assertEqual(cache.get(4).seg_id, 4)

    def test_oversized_segment_evicts_everything(self):
        cache = SharedCache(byte_cap=150)
        cache.put(seg(0))
        evicted = cache.put(Segment(1, b"x" * 200))
        self.assertEqual(evicted, [0, 1])
        self.assertEqual(cache.snapshot_ids(), [])
        self.assertEqual(cache.total_bytes, 0)

    def test_payloads_are_shared_by_reference(self):
        cache = SharedCache(byte_cap=1000)
        s = seg(2)
        cache.put(s)
        self.assertIs(cache.get(2), s)


class CopyQueueTest(unittest.TestCase):
    def test_enqueue_makes_a_private_copy(self):
        q = CopyQueue(byte_cap=300, client_name="slow")
        original = bytearray(b"abc") * 40
        self.assertTrue(q.enqueue_copy(0, bytes(original)))
        original[0] = 0x7F  # mutate the source
        item = q.dequeue()
        self.assertEqual(item.payload, b"abc" * 40)  # copy is unaffected

    def test_enqueue_copies_even_for_immutable_bytes_input(self):
        # bytes(x) is optimized by CPython to return the same object; the
        # queue must still produce a distinct buffer in "copy" mode.
        q = CopyQueue(byte_cap=300, client_name="slow")
        source = bytes(range(256))
        q.enqueue_copy(0, source)
        item = q.dequeue()
        self.assertEqual(item.payload, source)
        self.assertIsNot(item.payload, source)

    def test_overflow_drops_whole_segments_and_tracks_them(self):
        q = CopyQueue(byte_cap=250, client_name="slow")
        self.assertTrue(q.enqueue_copy(0, b"a" * 100))
        self.assertTrue(q.enqueue_copy(1, b"b" * 100))
        self.assertFalse(q.enqueue_copy(2, b"c" * 100))  # would reach 300 > 250
        self.assertEqual(q.dropped, [2])
        # A later small segment still goes in whole; nothing is partially held.
        self.assertTrue(q.enqueue_copy(3, b"d" * 50))
        ids = []
        while q:
            item = q.dequeue()
            if isinstance(item, Segment):
                ids.append(item.seg_id)
        self.assertEqual(ids, [0, 1, 3])
        self.assertEqual(q.peak_bytes, 250)

    def test_gap_markers_keep_fifo_order(self):
        q = CopyQueue(byte_cap=1000, client_name="slow")
        q.enqueue_copy(0, b"a" * 10)
        q.enqueue_gap(GapMarker(next_id=3, count=2))
        q.enqueue_copy(3, b"b" * 10)
        kinds = [type(x).__name__ for x in [q.dequeue(), q.dequeue(), q.dequeue()]]
        self.assertEqual(kinds, ["Segment", "GapMarker", "Segment"])


if __name__ == "__main__":
    unittest.main()
