"""One-off Redis ranking index rebuild (stop rank_worker before using)."""
import redis
import rank_worker

if __name__ == "__main__":
    client = redis.Redis.from_url(rank_worker.REDIS_URL, decode_responses=True)
    rank_worker.bootstrap(client)
