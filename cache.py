"""Fail-open Redis ranking read path, with a simple thread-safe circuit breaker."""
import logging
import os
import threading
import time

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from ranking import HASH_KEY, READY_KEY, ZSET_KEY, decode_member

logger = logging.getLogger(__name__)

TOP_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then return nil end
return redis.call('ZREVRANGE', KEYS[2], 0, ARGV[1])
"""

RANK_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then return nil end
local member = redis.call('HGET', KEYS[3], ARGV[1])
if not member then return nil end
local position = redis.call('ZREVRANK', KEYS[2], member)
if not position then return nil end
return {position, member}
"""


class RedisRankingCache:
    def __init__(self, url=None, client=None, failures_to_open=3, cooldown=5.0):
        self.client = client or redis.Redis.from_url(
            url or os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
            decode_responses=True, socket_connect_timeout=0.15,
            socket_timeout=0.15, retry=Retry(NoBackoff(), 0), max_connections=32,
        )
        self.failures_to_open = failures_to_open
        self.cooldown = cooldown
        self.failures = 0
        self.open_until = 0.0
        self.probing = False
        self.lock = threading.Lock()
        self.read_top = self.client.register_script(TOP_LUA)
        self.read_rank = self.client.register_script(RANK_LUA)

    def _start_read(self):
        with self.lock:
            if not self.open_until:
                return False
            if self.probing or time.monotonic() < self.open_until:
                return None
            self.probing = True
            return True

    def _finish_read(self, probe, error=None):
        with self.lock:
            if self.open_until and not probe:
                return  # A result from before the circuit opened.
            self.probing = False
            if error is None:
                self.failures = 0
                self.open_until = 0.0
                return
            self.failures += 1
            if self.failures >= self.failures_to_open:
                self.open_until = time.monotonic() + self.cooldown
                logger.warning("Redis circuit open, using PostgreSQL: %s", error)

    def _read(self, operation):
        probe = self._start_read()
        if probe is None:
            return None
        try:
            result = operation()
        except (redis.RedisError, OSError, ValueError) as exc:
            self._finish_read(probe, exc)
            return None
        self._finish_read(probe)
        return result

    def top(self, n):
        def query():
            members = self.read_top(keys=[READY_KEY, ZSET_KEY], args=[n - 1])
            if members is None:
                return None
            return [{"player_id": p, "score": s, "rank": i}
                    for i, (p, s) in enumerate(map(decode_member, members), 1)]
        return self._read(query)

    def rank(self, player_id):
        def query():
            result = self.read_rank(keys=[READY_KEY, ZSET_KEY, HASH_KEY], args=[player_id])
            if result is None:
                return None
            pos, member = result
            _, score = decode_member(member)
            return {"rank": pos + 1, "score": score}
        return self._read(query)


cache = RedisRankingCache()
