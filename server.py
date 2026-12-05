"""One database-backed leaderboard, two protocols. Run: python server.py."""
import json
import os
import signal
from concurrent import futures
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from time import perf_counter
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
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    timeout = 5.0

    def respond(self, status, data):
        body = json.dumps(data, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Server-Timing", f"app;dur={(perf_counter() - self.request_started) * 1000:.2f}")
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.request_started = perf_counter()
        if self.path != "/score":
            self.close_connection = True
            return self.respond(404, {"error": "not found"})
        try:
            lengths = self.headers.get_all("Content-Length", [])
            if len(lengths) != 1 or self.headers.get("Transfer-Encoding") is not None:
                raise ValueError("a single Content-Length is required")
            if not lengths[0].isascii() or not lengths[0].isdecimal():
                raise ValueError("invalid Content-Length")
            length = int(lengths[0])
            if not 0 < length <= 4096:
                raise ValueError("invalid request length")
        except ValueError as exc:
            self.close_connection = True
            return self.respond(400, {"error": str(exc)})
        try:
            data = json.loads(self.rfile.read(length))
            self.respond(200, db.submit(data["submission_id"], data["player_id"], data["score"]))
        except (ValueError, KeyError, TypeError) as exc:
            self.respond(400, {"error": str(exc)})
        except (DatabaseError, PoolTimeout):
            self.respond(503, {"error": "database unavailable"})

    def do_GET(self):
        self.request_started = perf_counter()
        if self.headers.get("Transfer-Encoding") is not None or self.headers.get_all(
            "Content-Length", []
        ) not in ([], ["0"]):
            self.close_connection = True
            return self.respond(400, {"error": "GET requests cannot have a body"})
        if self.path == "/healthz":
            return self.respond(200, {"status": "alive"})
        if self.path == "/readyz":
            try:
                with db.write_pool.connection(timeout=1.0) as conn:
                    conn.execute("SELECT 1").fetchone()
                return self.respond(200, {"status": "ready", "redis": "optional"})
            except (DatabaseError, PoolTimeout, OSError):
                return self.respond(503, {"status": "unavailable"})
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


class RestServer(ThreadingHTTPServer):
    request_queue_size = 128


def terminate(signum, frame):
    raise SystemExit(0)


if __name__ == "__main__":
    db.open_pools()
    host = os.getenv("HOST", "127.0.0.1")
    rest_port = int(os.getenv("REST_PORT", "8000"))
    grpc_port = int(os.getenv("GRPC_PORT", "50051"))
    rest = RestServer((host, rest_port), RestHandler)
    Thread(target=rest.serve_forever, daemon=True).start()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    rpc.add_LeaderboardServicer_to_server(GrpcService(), server)
    server.add_insecure_port(f"{host}:{grpc_port}")
    server.start()
    print("SIS4: REST + gRPC + PostgreSQL; Redis reads fail open", flush=True)
    signal.signal(signal.SIGTERM, terminate)
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        pass
    finally:
        rest.shutdown()
        rest.server_close()
        server.stop(grace=1).wait()
        db.close_pools()
