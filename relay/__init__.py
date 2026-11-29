"""Loopback media-segment relay: shared read-only buffer vs per-connection copies.

Components:
  - protocol:  framed wire codec over TCP (10-byte big-endian fixed header)
  - cache:     SharedCache (zero-copy) and CopyQueue (per-connection copies)
  - forwarder: asyncio TCP server with upstream/downstream listeners
  - source:    deterministic media-segment producer
  - receivers: fast and slow (stall / pause ACK / reconnect) clients
  - harness:   runs both modes and reports the measurements
"""

__all__ = ["protocol", "cache", "forwarder", "source", "receivers", "harness"]
