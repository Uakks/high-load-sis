"""Summarize a recorded leaderboard load test."""
import argparse
import json
from pathlib import Path


def report(result):
    target = result["target_write_rps"] + result["target_read_rps"]
    achieved = result["achieved_success_rps"]
    offered = sum(result["offered_requests"].values())
    completed = result["completed_requests"]
    backpressure = sum(result["dropped_due_to_backpressure"].values())
    scheduler_drops = sum(result.get("dropped_due_to_scheduler", {}).values())
    if "issued_requests" in result:
        issued = sum(result["issued_requests"].values())
    else:
        issued = offered - backpressure - scheduler_drops
    failed = completed - sum(op["successful"] for op in result["operations"].values())
    started = result.get("started_at_utc")
    lines = [
        f"# Load test and bottleneck analysis for {result['label']}", "",
        f"Run `{result['run_id']}` used `{result['url']}` with {result['players']} seeded players and up to {result['max_inflight']} requests in flight.",
        f"The offer window lasted {result['configured_duration_seconds']}s. Elapsed time including the completion tail was {result['actual_elapsed_seconds']}s.",
    ]
    if started:
        lines.append(f"The measured interval started at `{started}`.")
    if workers := result.get("workers"):
        lines.append(f"{len(workers)} workers ran concurrently, with {result['worker_start_skew_seconds']}s between their start times and {result['overlapping_offer_seconds']}s of common offer time.")
    lines.extend([
        "", "## Throughput", "",
        f"- Configured offer of **{target} req/s** ({result['target_write_rps']} writes + {result['target_read_rps']} reads).",
        f"- The generator scheduled {offered:,} requests and issued {issued:,}. Of {completed:,} requests that completed, {failed:,} failed.",
        f"- Achieved successful rate of **{achieved} req/s** across all operations.",
        f"- The generator dropped {backpressure:,} requests at its in-flight cap and missed the scheduled window for {scheduler_drops:,} requests.",
        "", "## Response latency and errors", "",
        "Latency percentiles use successful requests. Error rates use completed requests.", "",
        "| Operation | Completed | Success RPS | Errors | Error rate | p50 ms | p95 ms | p99 ms |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for name, op in result["operations"].items():
        latencies = [str(op[p]) if op[p] is not None else "—" for p in ("p50_ms", "p95_ms", "p99_ms")]
        errors = op["completed"] - op["successful"]
        lines.append(f"| {name} | {op['completed']:,} | {op['success_rps']} | {errors:,} | {100 * op['error_rate']:.2f}% | {' | '.join(latencies)} |")
    lines.extend(["", "## Bottleneck observations", ""])
    if target:
        lines.append(f"- Successful throughput reached {100 * achieved / target:.1f}% of the configured rate.")
    if backpressure:
        lines.append("- Requests filled the in-flight limit. Slow completions can cause this even with spare generator CPU. Compare client and API utilization under the same workload to isolate the cause.")
    if scheduler_drops:
        lines.append("- The generator event loop missed scheduled request windows. The application received a lower load than the configured target.")
    for name, op in result["operations"].items():
        if op["p99_ms"] is not None and op["p99_ms"] >= 50:
            lines.append(f"- The {name} p99 of {op['p99_ms']} ms missed the under-50 ms target.")
        if op["completed"] > op["successful"]:
            outcomes = ", ".join(f"{status} × {count}" for status, count in op["status_codes"].items())
            lines.append(f"- {name} request outcomes were {outcomes}.")
    lines.extend(["", "## Measurements to correlate with the run", "",
        "- Collect API CPU, memory and replica counts with `kubectl -n leaderboard top pods` and `kubectl -n leaderboard get hpa -w`.",
        "- Track PostgreSQL wait events and outbox backlog using `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`.",
        "- Check Kafka consumer group `leaderboard-redis-v1` lag and Redis memory and ranking cardinality.",
        "- Repeat on the same hardware with the same number of players and generator settings to compare percentiles and throughput.", ""])
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("json_file", help="Actual output from load_test.py")
    args = parser.parse_args()
    path = Path(args.json_file)
    data = json.loads(path.read_text())
    output = path.with_name(path.stem.replace("load_", "bottlenecks_") + ".md")
    output.write_text(report(data))
    print(output)


if __name__ == "__main__":
    main()
