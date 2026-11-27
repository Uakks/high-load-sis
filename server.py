"""One database-backed leaderboard, two protocols. Run: python server.py."""
import json
from concurrent import futures
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.parse import parse_qs, urlparse

import grpc
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout
import leaderboard_pb2 as pb
import leaderboard_pb2_grpc as rpc

import db


class GrpcService(rpc.LeaderboardServicer):
    def SubmitScore(self, request, context):
        try:
            return pb.ScoreReply(**db.submit(request.submission_id, request.player_id, request.score))
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except (DatabaseError, PoolTimeout):
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")

    def GetTop(self, request, context):
        try:
            return pb.TopReply(entries=[pb.Entry(**item) for item in db.top(request.n)])
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except (DatabaseError, PoolTimeout):
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")

    def GetRank(self, request, context):
        try:
            return pb.RankReply(**db.rank(request.player_id))
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except LookupError as exc:
            context.abort(grpc.StatusCode.NOT_FOUND, str(exc))
        except (DatabaseError, PoolTimeout):
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")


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
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 4096:
                raise ValueError("invalid request length")
            data = json.loads(self.rfile.read(length))
            self.respond(200, db.submit(data["submission_id"], data["player_id"], data["score"]))
        except (ValueError, KeyError, TypeError) as exc:
            self.respond(400, {"error": str(exc)})
        except (DatabaseError, PoolTimeout):
            self.respond(503, {"error": "database unavailable"})

    def do_GET(self):
        url = urlparse(self.path)
        query = parse_qs(url.query)
        try:
            if url.path == "/top":
                return self.respond(200, {"entries": db.top(int(query.get("n", [10])[0]))})
            if url.path == "/rank":
                return self.respond(200, db.rank(query.get("player_id", [""])[0]))
            self.respond(404, {"error": "not found"})
        except ValueError as exc:
            self.respond(400, {"error": str(exc)})
        except LookupError as exc:
            self.respond(404, {"error": str(exc)})
        except (DatabaseError, PoolTimeout):
            self.respond(503, {"error": "database unavailable"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    db.open_pools()
    rest = ThreadingHTTPServer(("127.0.0.1", 8000), RestHandler)
    Thread(target=rest.serve_forever, daemon=True).start()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    rpc.add_LeaderboardServicer_to_server(GrpcService(), server)
    server.add_insecure_port("127.0.0.1:50051")
    server.start()
    print("gRPC: localhost:50051 | REST: localhost:8000 | PostgreSQL via PgBouncer", flush=True)
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        pass
    finally:
        rest.shutdown()
        server.stop(grace=1)
        db.close_pools()
