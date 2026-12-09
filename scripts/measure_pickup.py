"""Measure admission-to-claim pickup latency against a running API and lifecycle worker.

A local measurement, not a benchmark: one worker, a small sequential sample, and
whole-database transaction counts that also include API health checks.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import time
import uuid
from datetime import datetime

import httpx
import psycopg
from verify_lifecycle import MIB, ingest, request, wait


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


def transactions(dsn: str) -> int:
    with psycopg.connect(dsn) as connection:
        return connection.execute(
            "SELECT xact_commit + xact_rollback FROM pg_stat_database"
            " WHERE datname = current_database()"
        ).fetchone()[0]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default=os.getenv("API_BASE_URL", "http://localhost:8000"))
    parser.add_argument("--label", required=True)
    parser.add_argument("--jobs", type=int, default=20)
    parser.add_argument("--idle-seconds", type=float, default=60)
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    dsn = os.environ["DATABASE_URL"].replace("postgresql+psycopg://", "postgresql://", 1)
    line = b"Synthetic pickup-latency artifact. No private data.\n"
    payload = (line * (MIB // len(line) + 1))[:MIB]
    owner = f"pickup-{uuid.uuid4().hex[:12]}"
    pickups = []

    with httpx.Client(base_url=args.api, timeout=30) as client:
        for index in range(args.jobs):
            object_id = ingest(client, owner, f"pickup-{index}", payload)
            admitted = request(client, object_id, "archive").raise_for_status().json()
            job, _ = wait(client, admitted["id"], args.timeout)
            if job["status"] != "SUCCEEDED":
                raise RuntimeError(f"Job {job['id']} settled as {job['status']}")
            started = datetime.fromisoformat(job["started_at"])
            created = datetime.fromisoformat(job["created_at"])
            pickups.append((started - created).total_seconds())

    before = transactions(dsn)
    time.sleep(args.idle_seconds)
    idle = transactions(dsn) - before
    print(
        json.dumps(
            {
                "label": args.label,
                "jobs": len(pickups),
                "pickup_seconds": {
                    "p50": round(percentile(pickups, 0.5), 3),
                    "p95": round(percentile(pickups, 0.95), 3),
                    "max": round(max(pickups), 3),
                },
                "idle_db_transactions_per_minute": round(idle * 60 / args.idle_seconds, 1),
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
