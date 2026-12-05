"""SIS2/3/4 cross-protocol smoke test, allowing asynchronous Kafka/Redis convergence."""
import argparse
import json
import os
import time
import uuid
from urllib.parse import quote
from urllib.request import Request, urlopen

import grpc
import leaderboard_pb2 as pb
import leaderboard_pb2_grpc as rpc

REST_URL = os.getenv("REST_URL", "http://127.0.0.1:8000")
GRPC_ADDRESS = os.getenv("GRPC_ADDRESS", "127.0.0.1:50051")


def rest(method, path, payload=None):
    body = json.dumps(payload).encode() if payload is not None else None
    req = Request(REST_URL + path, data=body, method=method,
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=5) as response:
        return json.load(response)


def wait_for(check, seconds=20):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if check():
            return
        time.sleep(0.2)
    raise AssertionError("Redis/Kafka ranking did not converge in the test deadline")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-redis", action="store_true",
                        help="require the Redis projection to contain both scores")
    args = parser.parse_args()
    cache = None
    if args.verify_redis:
        from cache import RedisRankingCache

        cache = RedisRankingCache(url=os.getenv("REDIS_URL", "redis://127.0.0.1:6380/0"))

    player = "smoke-" + uuid.uuid4().hex[:10]
    req_id = "submit-" + uuid.uuid4().hex
    first = {"submission_id": req_id, "player_id": player, "score": 100}
    assert rest("POST", "/score", first) == {"best_score": 100, "duplicate": False}
    if cache:
        wait_for(lambda: (cache.rank(player) or {}).get("score") == 100)
    with grpc.insecure_channel(GRPC_ADDRESS) as channel:
        client = rpc.LeaderboardStub(channel)
        wait_for(lambda: client.GetRank(pb.RankRequest(player_id=player), timeout=5).score == 100)
        updated = client.SubmitScore(pb.ScoreRequest(
            submission_id="submit-" + uuid.uuid4().hex,
            player_id=player, score=250,
        ), timeout=5)
        assert updated.best_score == 250 and not updated.duplicate
        if cache:
            wait_for(lambda: (cache.rank(player) or {}).get("score") == 250)
        wait_for(lambda: rest("GET", "/rank?player_id=" + quote(player))["score"] == 250)
        assert rest("POST", "/score", first) == {"best_score": 100, "duplicate": True}
        # Both transports use the same Redis ranking index (or SQL fallback).
        wait_for(lambda: [
            (p.player_id, p.score, p.rank)
            for p in client.GetTop(pb.TopRequest(n=5), timeout=5).entries
        ] == [
            (p["player_id"], p["score"], p["rank"])
            for p in rest("GET", "/top?n=5")["entries"]
        ])
    print("PASS: REST and gRPC agree on committed scores, idempotency, and rankings")
    if cache:
        print("PASS: Kafka worker projected both scores into Redis")


if __name__ == "__main__":
    main()
