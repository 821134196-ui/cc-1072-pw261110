"""Tests for the framed wire protocol."""

import asyncio
import unittest

from relay import protocol as p


class ProtocolTest(unittest.TestCase):
    def test_header_layout(self):
        self.assertEqual(p.HEADER_SIZE, 10)
        frame = p.hello_frame(7, p.CLIENT_SLOW)
        magic, arg1, arg2 = p.HEADER.unpack(frame)
        self.assertEqual((magic, arg1, arg2), (p.MAGIC_HELLO, 7, p.CLIENT_SLOW))

    def test_data_frame_roundtrip(self):
        payload = p.payload_for(3, 100)
        header, body = p.data_frame(3, payload)
        self.assertIs(body, payload)  # zero-copy: payload object is reused
        magic, seg_id, size = p.HEADER.unpack(header)
        self.assertEqual((magic, seg_id, size), (p.MAGIC_DATA, 3, 100))
        self.assertTrue(p.verify_payload(3, body))
        self.assertFalse(p.verify_payload(4, body))

    def test_payload_pattern_is_distinct_per_id(self):
        self.assertNotEqual(p.payload_for(1, 64), p.payload_for(2, 64))


class StreamRoundtripTest(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)

    def tearDown(self):
        self.loop.close()

    def test_whole_frames_over_stream_and_half_frame_eof(self):
        async def scenario():
            server_side = {}

            async def handle(reader, writer):
                magic, a1, a2, payload = await p.read_frame(reader)
                server_side["frame"] = (magic, a1, a2, payload)
                await p.write_frame(writer, p.ack_frame(a1))
                writer.close()
                await writer.wait_closed()

            server = await asyncio.start_server(handle, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            payload = p.payload_for(9, 1234)
            header, body = p.data_frame(9, payload)
            await p.write_frame(writer, header, body)
            magic, a1, _a2, none_payload = await p.read_frame(reader)
            self.assertEqual((magic, a1, none_payload), (p.MAGIC_ACK, 9, None))
            # A header with no following payload must fail as incomplete,
            # never be reported as a whole segment.
            writer.write(p.HEADER.pack(p.MAGIC_DATA, 5, 99))
            await writer.drain()
            with self.assertRaises(asyncio.IncompleteReadError):
                await p.read_frame(reader)
            writer.close()
            server.close()
            await server.wait_closed()
            self.assertEqual(server_side["frame"][:3], (p.MAGIC_DATA, 9, 1234))
            self.assertEqual(server_side["frame"][3], payload)

        self.loop.run_until_complete(scenario())


if __name__ == "__main__":
    unittest.main()
