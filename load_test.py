"""Concurrent HTTP load test. Records achieved RPS, errors and latency.

Example (target workload):
  python load_test.py --writes 5000 --reads 2000 --duration 60 --inflight 400
"""
import argparse
import asyncio
import csv
import json
import math
import os
import random
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import httpx

OPERATIONS = ("write", "top", "rank")
WINDOWS_PER_SECOND = 100


def percentile(samples, p):
    if not samples:
        return None
    return round(sorted(samples)[max(0, math.ceil(len(samples) * p / 100) - 1)], 3)


def stats(rows, duration):
    result = {}
    for op in OPERATIONS:
        done = [r for r in rows if r["operation"] == op]
        good = [r for r in done if r["success"]]
        samples = [r["latency_ms"] for r in good]
        result[op] = {
            "completed": len(done), "successful": len(good),
            "failed": len(done) - len(good),
            "success_rps": round(len(good) / duration, 2),
            "error_rate": round((len(done) - len(good)) / max(1, len(done)), 4),
            "p50_ms": percentile(samples, 50),
            "p95_ms": percentile(samples, 95),
            "p99_ms": percentile(samples, 99),
            "status_codes": dict(Counter(str(r["status"]) for r in done)),
        }
    return result


async def seed_players(client, url, prefix, players):
    """Create stable players for rank queries; not counted as measured load."""
    for i in range(players):
        payload = {"submission_id": f"{prefix}-seed-{i}",
                   "player_id": f"{prefix}-player-{i}", "score": i + 1}
        response = await client.post(url + "/score", json=payload)
        response.raise_for_status()


def window_operations(window, writes_per_second, reads_per_second):
    writes_before = window * writes_per_second // WINDOWS_PER_SECOND
    writes_after = (window + 1) * writes_per_second // WINDOWS_PER_SECOND
    reads_before = window * reads_per_second // WINDOWS_PER_SECOND
    reads_after = (window + 1) * reads_per_second // WINDOWS_PER_SECOND
    top_reads = reads_after // 2 - reads_before // 2
    rank_reads = reads_after - reads_before - top_reads
    return ["write"] * (writes_after - writes_before) + ["top"] * top_reads + ["rank"] * rank_reads


async def run(args):
    run_id = uuid.uuid4().hex[:10]
    url = args.url.rstrip("/")
    limits = httpx.Limits(max_connections=args.inflight,
                          max_keepalive_connections=args.inflight)
    rows, pending = [], set()
    backpressure_drops = Counter()
    scheduler_drops = Counter()
    offered = Counter(dict.fromkeys(OPERATIONS, 0))
    issued = Counter(dict.fromkeys(OPERATIONS, 0))
    request_number = 0
    rng = random.Random(42)
    timeout = httpx.Timeout(args.timeout, connect=min(0.5, args.timeout))
    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        print(f"Preseeding {args.players} players (not measured)...", flush=True)
        await seed_players(client, url, run_id, args.players)
        await asyncio.sleep(args.settle)
        print("Beginning measured load...", flush=True)

        async def call(op, player_id, score, request_id, issued_at):
            try:
                if op == "write":
                    response = await client.post(url + "/score", json={
                        "submission_id": request_id, "player_id": player_id,
                        "score": score})
                elif op == "top":
                    response = await client.get(url + "/top", params={"n": 10})
                else:
                    response = await client.get(url + "/rank", params={"player_id": player_id})
                status = response.status_code
                success = status == 200
            except (httpx.HTTPError, OSError) as exc:
                status = type(exc).__name__
                success = False
            rows.append({"operation": op, "status": status, "success": success,
                         "latency_ms": round((time.perf_counter() - issued_at) * 1000, 3)})

        started_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        start = time.perf_counter()
        for window in range(args.duration * WINDOWS_PER_SECOND):
            window_start = start + window / WINDOWS_PER_SECOND
            window_end = start + (window + 1) / WINDOWS_PER_SECOND
            sleep_for = window_start - time.perf_counter()
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)
            operations = window_operations(window, args.writes, args.reads)
            offered.update(operations)
            # Mix operation types so a full in-flight window does not favor writes.
            rng.shuffle(operations)
            for op in operations:
                issued_at = time.perf_counter()
                if issued_at >= window_end:
                    scheduler_drops[op] += 1
                    continue
                if len(pending) >= args.inflight:
                    backpressure_drops[op] += 1
                    continue
                player_id = f"{run_id}-player-{rng.randrange(args.players)}"
                request_number += 1
                task = asyncio.create_task(call(op, player_id, rng.randrange(1, 1_000_001),
                                                f"{run_id}-load-{request_number}", issued_at))
                issued[op] += 1
                pending.add(task)
                task.add_done_callback(pending.discard)
            if window % (5 * WINDOWS_PER_SECOND) == 0:
                dropped = sum(backpressure_drops.values()) + sum(scheduler_drops.values())
                print(f"t={window / WINDOWS_PER_SECOND:.1f}s completed={len(rows)} pending={len(pending)} dropped={dropped}", flush=True)
        # Keep the complete offer window and include the completion tail in throughput.
        remaining = start + args.duration - time.perf_counter()
        if remaining > 0:
            await asyncio.sleep(remaining)
        if pending:
            await asyncio.gather(*pending)
        elapsed = time.perf_counter() - start
    summary = stats(rows, elapsed)
    result = {
        "run_id": run_id, "label": args.label, "url": url,
        "started_at_utc": started_at,
        "configured_duration_seconds": args.duration,
        "actual_elapsed_seconds": round(elapsed, 3),
        "target_write_rps": args.writes, "target_read_rps": args.reads,
        "max_inflight": args.inflight, "players": args.players,
        "timeout_seconds": args.timeout, "post_seed_wait_seconds": args.settle,
        "offered_requests": dict(offered),
        "issued_requests": dict(issued),
        "dropped_due_to_backpressure": dict(backpressure_drops),
        "dropped_due_to_scheduler": dict(scheduler_drops),
        "completed_requests": len(rows),
        "achieved_success_rps": round(sum(r["success"] for r in rows) / elapsed, 2),
        "operations": summary,
        "note": "Latency includes client scheduling after issue and HTTP response time for successful requests."
    }
    folder = Path(args.output)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"load_{args.label}.json"
    path.write_text(json.dumps(result, indent=2))
    csv_path = folder / f"load_{args.label}.csv"
    with csv_path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=["operation", "status", "success", "latency_ms"])
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps(result, indent=2))
    print(f"Saved {path} and {csv_path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=os.getenv("LOAD_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--writes", type=int, default=50)
    parser.add_argument("--reads", type=int, default=20)
    parser.add_argument("--duration", type=int, default=15)
    parser.add_argument("--inflight", type=int, default=200)
    parser.add_argument("--players", type=int, default=100)
    parser.add_argument("--settle", type=float, default=2, help="Seconds to wait for the cache after preseeding")
    parser.add_argument("--timeout", type=float, default=1.5)
    parser.add_argument("--label", default="demo")
    parser.add_argument("--output", default="artifacts")
    args = parser.parse_args()
    if any(rate < 0 for rate in (args.writes, args.reads)):
        parser.error("rates must be at least zero")
    if min(args.duration, args.inflight, args.players) < 1 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("duration, inflight, players and timeout must be positive")
    if not math.isfinite(args.settle) or args.settle < 0:
        parser.error("settle time must be at least zero")
    if not args.label.replace("-", "").replace("_", "").isalnum():
        parser.error("label must be letters, digits, - or _")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
