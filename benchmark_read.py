#!/usr/bin/env python3
"""
Read benchmark for GRDM MongoDB performance test.

Runs findOne({ _id, locationId }) at a target RPS for a fixed duration,
using readPreference=secondaryPreferred, and reports p90/p95 latency.

Confirmed configuration (stakeholder):
  - max-seq:           70_000_000 (matches load_data.py)
  - projection:        full document
  - read concern:      local
  - warmup:            60s (excluded from percentiles)
  - replica set:       3 members; secondaryPreferred (no maxStalenessSeconds)
  - max error rate:    0.01%
  - workers:           8
  - JSON report:       benchmark_results.json

Examples:
  export MONGODB_URI="mongodb://localhost:27017"
  python benchmark_read.py
  python benchmark_read.py --rps 100 --duration 30 --max-seq 10000 --workers 4
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import time
from urllib.parse import urlparse, urlunparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
from multiprocessing import Process, Queue
from typing import Any

from pymongo import MongoClient, ReadPreference
from pymongo.errors import PyMongoError

try:
    from pymongo import ReadConcern
except ImportError:  # pymongo < 3.2
    ReadConcern = None  # type: ignore[misc, assignment]

UTC = timezone.utc
DEFAULT_LOCATION_ID = "00123456"


def redact_uri(uri: str) -> str:
    """Mask username/password in a MongoDB URI for safe logging."""
    parsed = urlparse(uri)
    if not parsed.username and not parsed.password:
        return uri
    host = parsed.hostname or ""
    if parsed.port is not None:
        host = f"{host}:{parsed.port}"
    return urlunparse(
        (
            parsed.scheme,
            f"***:***@{host}",
            parsed.path,
            parsed.params,
            parsed.query,
            parsed.fragment,
        )
    )


def read_concern_kwargs(level: str | None) -> dict[str, Any]:
    """
  Build get_collection kwargs for read concern.

  'local' is the server default — no ReadConcern object required (works on all pymongo versions).
    """
    if not level or level.lower() == "local":
        return {}
    if ReadConcern is None:
        raise RuntimeError(
            f"read concern {level!r} requires pymongo>=3.2; "
            "upgrade with: pip install -U 'pymongo>=4.6'"
        )
    return {"read_concern": ReadConcern(level=level)}


def account_id_from_seq(seq: int) -> str:
    return f"{seq:018d}"


def percentile(sorted_values: list[float], p: float) -> float:
    """Linear-interpolation percentile on a pre-sorted list."""
    if not sorted_values:
        return float("nan")
    if len(sorted_values) == 1:
        return sorted_values[0]
    k = (len(sorted_values) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_values[int(k)]
    d0 = sorted_values[f] * (c - k)
    d1 = sorted_values[c] * (k - f)
    return d0 + d1


@dataclass
class WorkerStats:
    worker_id: int
    attempts: int = 0
    successes: int = 0
    not_found: int = 0
    errors: int = 0
    latencies_ms: list[float] = field(default_factory=list)
    error_samples: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "worker_id": self.worker_id,
            "attempts": self.attempts,
            "successes": self.successes,
            "not_found": self.not_found,
            "errors": self.errors,
            "latency_sample_count": len(self.latencies_ms),
            "error_samples": self.error_samples[:5],
        }


def run_worker(
    worker_id: int,
    uri: str,
    database: str,
    collection_name: str,
    location_id: str,
    max_seq: int,
    target_rps: float,
    duration_sec: float,
    projection: dict[str, int] | None,
    read_concern_level: str | None,
    result_queue: Queue,
) -> None:
    client = MongoClient(uri, read_preference=ReadPreference.SECONDARY_PREFERRED)
    collection = client[database].get_collection(
        collection_name,
        read_preference=ReadPreference.SECONDARY_PREFERRED,
        **read_concern_kwargs(read_concern_level),
    )

    stats = WorkerStats(worker_id=worker_id)
    interval = 1.0 / target_rps if target_rps > 0 else 0
    deadline = time.perf_counter() + duration_sec
    next_tick = time.perf_counter()

    while time.perf_counter() < deadline:
        if interval > 0:
            now = time.perf_counter()
            sleep_for = next_tick - now
            if sleep_for > 0:
                time.sleep(sleep_for)
            next_tick += interval

        seq = random.randrange(max_seq)
        account_id = account_id_from_seq(seq)
        stats.attempts += 1

        t0 = time.perf_counter()
        try:
            doc = collection.find_one(
                {"_id": account_id, "locationId": location_id},
                projection=projection,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
        except PyMongoError as exc:
            stats.errors += 1
            if len(stats.error_samples) < 5:
                stats.error_samples.append(str(exc))
            continue

        if doc is None:
            stats.not_found += 1
            continue

        stats.successes += 1
        stats.latencies_ms.append(elapsed_ms)

    client.close()
    result_queue.put(stats)


def merge_stats(all_stats: list[WorkerStats]) -> dict[str, Any]:
    attempts = sum(s.attempts for s in all_stats)
    successes = sum(s.successes for s in all_stats)
    not_found = sum(s.not_found for s in all_stats)
    errors = sum(s.errors for s in all_stats)
    latencies = sorted(
        ms for s in all_stats for ms in s.latencies_ms
    )

    elapsed_note = "see run metadata"
    result: dict[str, Any] = {
        "attempts": attempts,
        "successes": successes,
        "not_found": not_found,
        "errors": errors,
        "success_rate": (successes / attempts) if attempts else 0.0,
        "latency_ms": {
            "count": len(latencies),
            "min": latencies[0] if latencies else None,
            "max": latencies[-1] if latencies else None,
            "mean": (sum(latencies) / len(latencies)) if latencies else None,
            "p50": percentile(latencies, 50) if latencies else None,
            "p90": percentile(latencies, 90) if latencies else None,
            "p95": percentile(latencies, 95) if latencies else None,
            "p99": percentile(latencies, 99) if latencies else None,
        },
        "workers": [s.to_dict() for s in all_stats],
        "elapsed_note": elapsed_note,
    }
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="GRDM read benchmark: findOne by _id + locationId."
    )
    parser.add_argument(
        "--uri",
        default=os.environ.get("MONGODB_URI", "mongodb://localhost:27017"),
        help="MongoDB URI (default: $MONGODB_URI)",
    )
    parser.add_argument("--database", default="grdm")
    parser.add_argument("--collection", default="accounts")
    parser.add_argument(
        "--location-id",
        default=DEFAULT_LOCATION_ID,
        help=f"locationId used in queries (default: {DEFAULT_LOCATION_ID})",
    )
    parser.add_argument(
        "--max-seq",
        type=int,
        default=70_000_000,
        help="Exclusive upper bound for random account seq [0, max-seq) (default: 70M)",
    )
    parser.add_argument(
        "--rps",
        type=float,
        default=5000.0,
        help="Target aggregate reads per second (default: 5000)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=300.0,
        help="Measured benchmark duration in seconds (default: 300 = 5 min)",
    )
    parser.add_argument(
        "--warmup",
        type=float,
        default=60.0,
        help="Warm-up duration in seconds before measurement (default: 60)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Parallel worker processes (default: 8)",
    )
    parser.add_argument(
        "--read-concern",
        default="local",
        help='Read concern level (default: "local")',
    )
    parser.add_argument(
        "--projection",
        choices=("full", "minimal"),
        default="full",
        help='Return full documents or projection {_id, locationId} only',
    )
    parser.add_argument(
        "--max-error-rate",
        type=float,
        default=0.0001,
        help="Fail if (not_found + errors) / attempts exceeds this (default: 0.01%%)",
    )
    parser.add_argument(
        "--output-json",
        default="benchmark_results.json",
        help="Path to write JSON results (default: benchmark_results.json)",
    )
    parser.add_argument(
        "--no-output-json",
        action="store_true",
        help="Do not write a JSON results file",
    )
    parser.add_argument(
        "--seed",
        type=int,
        help="RNG seed (per-worker seed = seed + worker_id)",
    )
    return parser.parse_args()


def log_topology(uri: str) -> dict[str, Any]:
    """Log replica set info relevant to secondaryPreferred reads."""
    client = MongoClient(uri, read_preference=ReadPreference.SECONDARY_PREFERRED)
    try:
        hello = client.admin.command("hello")
    finally:
        client.close()
    info = {
        "set_name": hello.get("setName"),
        "primary": hello.get("primary"),
        "me": hello.get("me"),
        "secondary": hello.get("secondary", False),
        "hosts": hello.get("hosts", []),
        "passives": hello.get("passives", []),
    }
    print(
        f"  Replica set:      {info['set_name'] or 'n/a'}\n"
        f"  Members:          {len(info['hosts'])} host(s), "
        f"{len(info['passives'])} passive(s)\n"
        f"  Connected to:     {info['me']} "
        f"(secondary={info['secondary']})"
    )
    return info


def validate_args(args: argparse.Namespace) -> None:
    if args.max_seq <= 0:
        raise SystemExit("--max-seq must be positive")
    if args.rps <= 0:
        raise SystemExit("--rps must be positive")
    if args.duration <= 0:
        raise SystemExit("--duration must be positive")
    if args.workers <= 0:
        raise SystemExit("--workers must be positive")
    if len(args.location_id) != 8 or not args.location_id.isdigit():
        raise SystemExit("--location-id must be exactly 8 digits")


def warmup(
    uri: str,
    database: str,
    collection_name: str,
    location_id: str,
    max_seq: int,
    warmup_sec: float,
    projection: dict[str, int] | None,
    read_concern_level: str,
) -> None:
    if warmup_sec <= 0:
        return
    print(f"Warm-up: {warmup_sec:.0f}s (secondaryPreferred, not measured) ...")
    client = MongoClient(uri, read_preference=ReadPreference.SECONDARY_PREFERRED)
    collection = client[database].get_collection(
        collection_name,
        read_preference=ReadPreference.SECONDARY_PREFERRED,
        **read_concern_kwargs(read_concern_level),
    )
    deadline = time.perf_counter() + warmup_sec
    while time.perf_counter() < deadline:
        seq = random.randrange(max_seq)
        collection.find_one(
            {"_id": account_id_from_seq(seq), "locationId": location_id},
            projection=projection,
        )
    client.close()


def check_pymongo_version() -> None:
    try:
        import pymongo

        version = tuple(int(x) for x in pymongo.version.split(".")[:2])
        if version < (3, 2):
            print(
                f"Warning: pymongo {pymongo.version} is old; "
                "install pymongo>=4.6 for best compatibility: "
                "pip install -U 'pymongo>=4.6'",
                file=sys.stderr,
            )
    except Exception:
        pass


def main() -> int:
    args = parse_args()
    validate_args(args)
    check_pymongo_version()

    projection = None
    if args.projection == "minimal":
        projection = {"_id": 1, "locationId": 1}

    per_worker_rps = args.rps / args.workers
    print(
        "GRDM read benchmark\n"
        f"  URI:              {redact_uri(args.uri)}\n"
        f"  database:         {args.database}\n"
        f"  collection:       {args.collection}\n"
        f"  read preference:  secondaryPreferred\n"
        f"  read concern:     {args.read_concern}\n"
        f"  locationId:       {args.location_id}\n"
        f"  max-seq:          {args.max_seq:,}  (random _id in [0, {args.max_seq:,}))\n"
        f"  target RPS:       {args.rps:,.0f}  ({per_worker_rps:,.2f} per worker)\n"
        f"  duration:         {args.duration:.0f}s\n"
        f"  warmup:           {args.warmup:.0f}s\n"
        f"  workers:          {args.workers}\n"
        f"  projection:       {args.projection}\n"
    )

    if args.seed is not None:
        random.seed(args.seed)

    topology = log_topology(args.uri)

    warmup(
        args.uri,
        args.database,
        args.collection,
        args.location_id,
        args.max_seq,
        args.warmup,
        projection,
        args.read_concern,
    )

    result_queue: Queue = Queue()
    processes: list[Process] = []
    measured_start = datetime.now(UTC).isoformat()
    t0 = time.perf_counter()

    for worker_id in range(args.workers):
        if args.seed is not None:
            random.seed(args.seed + worker_id)

        proc = Process(
            target=run_worker,
            args=(
                worker_id,
                args.uri,
                args.database,
                args.collection,
                args.location_id,
                args.max_seq,
                per_worker_rps,
                args.duration,
                projection,
                args.read_concern,
                result_queue,
            ),
        )
        proc.start()
        processes.append(proc)

    all_stats: list[WorkerStats] = []
    for _ in processes:
        all_stats.append(result_queue.get())

    for proc in processes:
        proc.join()
        if proc.exitcode != 0:
            raise SystemExit(f"Worker exited with code {proc.exitcode}")

    elapsed = time.perf_counter() - t0
    measured_end = datetime.now(UTC).isoformat()
    merged = merge_stats(all_stats)
    successes = merged["successes"]
    achieved_rps = successes / elapsed if elapsed > 0 else 0.0

    report = {
        "test": {
            "started_at_utc": measured_start,
            "ended_at_utc": measured_end,
            "elapsed_sec": round(elapsed, 3),
            "target_rps": args.rps,
            "achieved_rps": round(achieved_rps, 2),
            "duration_sec": args.duration,
            "warmup_sec": args.warmup,
            "workers": args.workers,
            "read_preference": "secondaryPreferred",
            "read_concern": args.read_concern,
            "max_staleness_seconds": None,
            "projection": args.projection,
            "location_id": args.location_id,
            "max_seq": args.max_seq,
            "max_error_rate": args.max_error_rate,
            "replica_set": topology,
        },
        "results": merged,
    }

    lat = merged["latency_ms"]
    print("\n--- Results ---")
    print(f"  Achieved RPS:     {achieved_rps:,.2f}  (target {args.rps:,.0f})")
    print(f"  Attempts:         {merged['attempts']:,}")
    print(f"  Successes:        {merged['successes']:,}")
    print(f"  Not found:        {merged['not_found']:,}")
    print(f"  Errors:           {merged['errors']:,}")
    if lat["p90"] is not None:
        print(f"  Latency p90:      {lat['p90']:.2f} ms")
        print(f"  Latency p95:      {lat['p95']:.2f} ms")
        print(f"  Latency p99:      {lat['p99']:.2f} ms")
        print(f"  Latency mean:     {lat['mean']:.2f} ms")
        print(f"  Latency min/max:  {lat['min']:.2f} / {lat['max']:.2f} ms")
    else:
        print("  No successful reads — latency percentiles unavailable.")

    error_rate = (
        (merged["not_found"] + merged["errors"]) / merged["attempts"]
        if merged["attempts"]
        else 0.0
    )
    if error_rate > args.max_error_rate:
        print(
            f"\nFAILED: error rate {error_rate:.4%} exceeds "
            f"--max-error-rate {args.max_error_rate:.4%}",
            file=sys.stderr,
        )
        return 1

    if not args.no_output_json and args.output_json:
        with open(args.output_json, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
        print(f"\nWrote JSON report to {args.output_json}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
