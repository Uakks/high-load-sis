"""Small gRPC leaderboard and REST/JSON baseline; run: python server.py."""
import json
import random
from concurrent import futures
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from urllib.parse import parse_qs, urlparse

import grpc
import leaderboard_pb2 as pb
import leaderboard_pb2_grpc as rpc

scores = {}       # player_id -> best score (demo only)
submissions = {}  # submission_id -> (player_id, submitted_score, best_score)
lock = Lock()


def submit(submission_id, player_id, score):
    if not submission_id or not player_id or score < 0:
        raise ValueError("submission_id, player_id and nonnegative score required")
    with lock:
        if submission_id in submissions:
            old_player, old_score, best = submissions[submission_id]
            if (old_player, old_score) != (player_id, score):
                raise ValueError("submission_id already used for different data")
            return {"best_score": best, "duplicate": True}
        best = max(scores.get(player_id, 0), score)
        scores[player_id] = best
        submissions[submission_id] = (player_id, score, best)
        return {"best_score": best, "duplicate": False}


def ordered():
    with lock:
        return sorted(scores.items(), key=lambda item: (item[1], item[0]), reverse=True)


def top(n):
    if not 1 <= n <= 100:
        raise ValueError("n must be between 1 and 100")
    return [{"player_id": p, "score": s, "rank": i}
            for i, (p, s) in enumerate(ordered()[:n], 1)]


def rank(player_id):
    for i, (p, s) in enumerate(ordered(), 1):
        if p == player_id:
            return {"rank": i, "score": s}
    raise LookupError("player not found")


class GrpcService(rpc.LeaderboardServicer):
    def SubmitScore(self, request, context):
        try:
            return pb.ScoreReply(**submit(request.submission_id, request.player_id, request.score))
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))

    def GetTop(self, request, context):
        try:
            return pb.TopReply(entries=[pb.Entry(**entry) for entry in top(request.n)])
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))

    def GetRank(self, request, context):
        try:
            return pb.RankReply(**rank(request.player_id))
        except LookupError as exc:
            context.abort(grpc.StatusCode.NOT_FOUND, str(exc))


class RestHandler(BaseHTTPRequestHandler):
    def respond(self, status, data):
        body = json.dumps(data, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path != "/score":
            return self.respond(404, {"error": "not found"})
        try:
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.respond(200, submit(data["submission_id"], data["player_id"], data["score"]))
        except (ValueError, KeyError, TypeError) as exc:
            self.respond(400, {"error": str(exc)})

    def do_GET(self):
        url = urlparse(self.path)
        query = parse_qs(url.query)
        try:
            if url.path == "/top":
                return self.respond(200, {"entries": top(int(query.get("n", [10])[0]))})
            if url.path == "/rank":
                return self.respond(200, rank(query.get("player_id", [""])[0]))
            self.respond(404, {"error": "not found"})
        except ValueError as exc:
            self.respond(400, {"error": str(exc)})
        except LookupError as exc:
            self.respond(404, {"error": str(exc)})

    def log_message(self, *args):
        pass  # Keep benchmark output readable.


if __name__ == "__main__":
    rng = random.Random(42)

    for i in range(1, 1001):
        player_id = f"player{i}"
        scores[player_id] = rng.randint(0, 10000)

    print(f"Loaded {len(scores)} mock players")

    Thread(target=lambda: ThreadingHTTPServer(("127.0.0.1", 8000), RestHandler).serve_forever(),
           daemon=True).start()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    rpc.add_LeaderboardServicer_to_server(GrpcService(), server)
    server.add_insecure_port("127.0.0.1:50051")
    server.start()
    print("gRPC: localhost:50051 | REST: localhost:8000", flush=True)
    server.wait_for_termination()
