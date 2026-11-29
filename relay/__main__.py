"""Command-line entry point: python -m relay [--json PATH] [options]."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys

from .harness import RunConfig, results_to_json, run_all, summarize


def parse_args(argv: list[str] | None = None) -> tuple[RunConfig, str | None]:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--segments", type=int, default=60)
    ap.add_argument("--segment-size", type=int, default=4096)
    ap.add_argument("--source-interval", type=float, default=0.02)
    ap.add_argument("--cache-cap-segments", type=int, default=8)
    ap.add_argument("--window-segments", type=int, default=2)
    ap.add_argument("--stall-after", type=int, default=6)
    ap.add_argument("--stall-seconds", type=float, default=0.3)
    ap.add_argument("--reconnect-delay", type=float, default=0.03)
    ap.add_argument("--json", dest="json_path", default=None,
                    help="also write full machine-readable results to this file")
    args = ap.parse_args(argv)
    cfg = RunConfig(
        segment_count=args.segments,
        segment_size=args.segment_size,
        source_interval=args.source_interval,
        cache_cap_segments=args.cache_cap_segments,
        window_segments=args.window_segments,
        stall_after=args.stall_after,
        stall_seconds=args.stall_seconds,
        reconnect_delay=args.reconnect_delay,
    )
    return cfg, args.json_path


def main(argv: list[str] | None = None) -> int:
    cfg, json_path = parse_args(argv)
    results = asyncio.run(run_all(cfg))
    print(summarize(results))
    if json_path:
        with open(json_path, "w", encoding="utf-8") as fh:
            json.dump(results_to_json(results), fh, indent=2, default=str)
        print(f"\nfull metrics written to {json_path}")
    failed = [name for r in results for name, ok, _ in r.invariants if not ok]
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
