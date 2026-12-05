"""Exact int64 ordering in Redis without floating-point score precision loss.

All ZSET members have Redis score 0; their lexicographic order encodes
(score descending, player_id descending) identically to PostgreSQL C collation.
"""

SCORE_WIDTH = 19  # 2**63 - 1 is 19 decimal digits.
ZSET_KEY = "leaderboard:v1:rankings"
HASH_KEY = "leaderboard:v1:players"
READY_KEY = "leaderboard:v1:ready"

# Redis Lua scripts compare fixed-width *strings*, never floating-point numbers.
UPSERT_LUA = """
local old = redis.call('HGET', KEYS[2], ARGV[1])
local incoming = ARGV[2] .. ':' .. ARGV[1]
if old then
    if string.sub(old, 1, 19) >= ARGV[2] then return 0 end
    redis.call('ZREM', KEYS[1], old)
end
redis.call('ZADD', KEYS[1], 0, incoming)
redis.call('HSET', KEYS[2], ARGV[1], incoming)
return 1
"""


def encode_member(player_id: str, score: int) -> str:
    if not isinstance(player_id, str) or not player_id or "\x00" in player_id:
        raise ValueError("player_id must be nonempty PostgreSQL text")
    if type(score) is not int or not 0 <= score <= 2**63 - 1:
        raise ValueError("score must be a nonnegative int64")
    return f"{score:0{SCORE_WIDTH}d}:{player_id}"


def decode_member(member: str) -> tuple[str, int]:
    score = member[:SCORE_WIDTH]
    if len(member) <= SCORE_WIDTH + 1 or member[SCORE_WIDTH] != ":" or not (
        score.isascii() and score.isdecimal()
    ):
        raise ValueError("invalid Redis ranking entry")
    return member[SCORE_WIDTH + 1:], int(score)


def upsert(r, player_id: str, score: int) -> bool:
    encoded = encode_member(player_id, score)
    return bool(r.eval(UPSERT_LUA, 2, ZSET_KEY, HASH_KEY,
                       player_id, encoded[:SCORE_WIDTH]))


def pipeline_upserts(r, updates):
    """Apply many per-player atomic upserts in one Redis network round trip.

    Redis executes each Lua script atomically; values never regress even when
    Kafka retries or delivers an older event after a newer one.
    """
    with r.pipeline(transaction=False) as pipe:
        for player_id, score in updates:
            encoded = encode_member(player_id, score)
            pipe.eval(UPSERT_LUA, 2, ZSET_KEY, HASH_KEY,
                      player_id, encoded[:SCORE_WIDTH])
        return pipe.execute()
