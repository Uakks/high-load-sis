"""Cross-protocol test: REST writes must be visible via gRPC, and vice versa."""
import json
import uuid
from urllib.request import Request, urlopen

import grpc
import leaderboard_pb2 as pb
import leaderboard_pb2_grpc as rpc


def rest(method, path, payload=None):
    body = json.dumps(payload).encode() if payload is not None else None
    req = Request("http://127.0.0.1:8000" + path, data=body, method=method,
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=5) as response:
        return json.load(response)


def main():
    player = "smoke-" + uuid.uuid4().hex[:10]
    req_id = "submit-" + uuid.uuid4().hex
    first = {"submission_id": req_id, "player_id": player, "score": 100}
    assert rest("POST", "/score", first) == {"best_score": 100, "duplicate": False}
    with grpc.insecure_channel("127.0.0.1:50051") as channel:
        client = rpc.LeaderboardStub(channel)
        assert client.GetRank(pb.RankRequest(player_id=player)).score == 100
        updated = client.SubmitScore(pb.ScoreRequest(
            submission_id="submit-" + uuid.uuid4().hex,
            player_id=player, score=250,
        ))
        assert updated.best_score == 250 and not updated.duplicate
        assert rest("GET", "/rank?player_id=" + player)["score"] == 250
        assert rest("POST", "/score", first) == {"best_score": 100, "duplicate": True}
        grpc_top = client.GetTop(pb.TopRequest(n=5))
        rest_top = rest("GET", "/top?n=5")["entries"]
        assert [(p.player_id, p.score, p.rank) for p in grpc_top.entries] == [
            (p["player_id"], p["score"], p["rank"]) for p in rest_top
        ]
    print("PASS: REST -> PostgreSQL -> gRPC; gRPC -> PostgreSQL -> REST; idempotency; top-N")


if __name__ == "__main__":
    main()
