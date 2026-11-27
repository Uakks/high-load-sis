"""Compare real gRPC calls with REST/JSON; run while server.py is running."""
import argparse
import csv
import json
import math
import time
import uuid
from statistics import mean
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

import grpc
import leaderboard_pb2 as pb
import leaderboard_pb2_grpc as rpc

URL = "http://127.0.0.1:8000"
TIMEOUT = 1.0                  # 1 second deadline per attempt (includes DB queries)
RETRIES = 3                   # Includes first attempt


def retry(fn):
    for attempt in range(RETRIES):
        try:
            return fn()
        except grpc.RpcError as exc:
            if exc.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED) or attempt == RETRIES - 1:
                raise
        except HTTPError as exc:
            if exc.code not in (503, 504) or attempt == RETRIES - 1:
                raise
        except (URLError, TimeoutError):
            if attempt == RETRIES - 1:
                raise
        time.sleep(0.02 * 2 ** attempt)


def rest(method, path, data=None):
    body = json.dumps(data, separators=(",", ":")).encode() if data is not None else None
    request = Request(URL + path, data=body, method=method,
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=TIMEOUT) as response:
        raw = response.read()
    return json.loads(raw), len(body or b""), len(raw)


def grpc_call(stub, operation, data):
    if operation == "submit":
        req = pb.ScoreRequest(**data)
        method = stub.SubmitScore
    elif operation == "top":
        req = pb.TopRequest(**data)
        method = stub.GetTop
    else:
        req = pb.RankRequest(**data)
        method = stub.GetRank
    reply = retry(lambda: method(req, timeout=TIMEOUT))
    return reply, len(req.SerializeToString()), len(reply.SerializeToString())


def rest_call(operation, data):
    if operation == "submit":
        return retry(lambda: rest("POST", "/score", data))
    if operation == "top":
        return retry(lambda: rest("GET", f"/top?n={data['n']}"))
    return retry(lambda: rest("GET", "/rank?player_id=" + quote(data["player_id"])))


def percentile(times, percent):
    sorted_times = sorted(times)
    return round(sorted_times[math.ceil(len(times) * percent / 100) - 1], 3)


def run(stub, protocol, operation, run_id, count=50):
    times, requests, responses = [], [], []
    for i in range(count):
        player = f"{protocol}-player-{i % 10}"
        if operation == "submit":
            data = {"submission_id": f"{run_id}-{protocol}-{i}", "player_id": player, "score": i + 100}
        elif operation == "top":
            data = {"n": 10}
        else:
            data = {"player_id": f"{protocol}-player-0"}

        start = time.perf_counter()
        _, request_size, response_size = (grpc_call(stub, operation, data) if protocol == "gRPC"
                                          else rest_call(operation, data))
        times.append((time.perf_counter() - start) * 1000)
        requests.append(request_size)
        responses.append(response_size)
    return [protocol, operation, count, round(mean(times), 3), percentile(times, 50),
            percentile(times, 95), percentile(times, 99), round(mean(requests)),
            round(mean(responses))]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--calls", type=int, default=50)
    args = parser.parse_args()
    if args.calls < 1:
        parser.error("--calls must be positive")
    channel = grpc.insecure_channel("127.0.0.1:50051")
    stub = rpc.LeaderboardStub(channel)
    rows = []
    run_id = uuid.uuid4().hex[:8]  # New IDs each benchmark run; stable across retries.
    for protocol in ("gRPC", "REST"):
        for operation in ("submit", "top", "rank"):
            rows.append(run(stub, protocol, operation, run_id, count=args.calls))
    headings = ["protocol", "operation", "calls", "mean_ms", "p50_ms", "p95_ms", "p99_ms",
                "request_body_bytes", "response_body_bytes"]
    with open("results.csv", "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(headings)
        writer.writerows(rows)
    print("\t".join(headings))
    for row in rows:
        print("\t".join(map(str, row)))
    print("\nSaved results.csv (sequential requests through PostgreSQL; NOT a 5,000-RPS load test)")
