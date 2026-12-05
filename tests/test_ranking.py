import unittest
from unittest.mock import Mock, patch

from redis.exceptions import ConnectionError

from cache import RedisRankingCache
from rank_worker import ensure_index, parse_event
from ranking import SCORE_WIDTH, decode_member, encode_member, UPSERT_LUA
from load_test import percentile, stats
from analyze_load import report


class RankingTests(unittest.TestCase):
    def test_int64_order_exact(self):
        records = [("Alice", 2**63 - 1), ("Bob", 2**53 + 1),
                   ("Charlie", 2**53), ("Delta", 10), ("Aaron", 10)]
        members = sorted([encode_member(p, s) for p, s in records], reverse=True)
        self.assertEqual([(p, s) for p, s in map(decode_member, members)],
                         sorted(records, key=lambda x: (x[1], x[0]), reverse=True))
        self.assertEqual(len(encode_member("a", 0).split(":")[0]), SCORE_WIDTH)

    def test_reject_bad_members(self):
        for player, score in (("", 4), ("x", -1), ("x", 2**63), ("x", 1.2)):
            with self.assertRaises(ValueError):
                encode_member(player, score)
        with self.assertRaises(ValueError):
            decode_member("broken")

    def test_legacy_player_identifier_round_trip(self):
        player_id = ("玩家:" * 40) + "😀"
        self.assertEqual(decode_member(encode_member(player_id, 2**63 - 1)),
                         (player_id, 2**63 - 1))

    def test_lua_is_atomic_best_score_only(self):
        self.assertIn("HGET", UPSERT_LUA)
        self.assertIn("ZREM", UPSERT_LUA)
        self.assertIn("ZADD", UPSERT_LUA)
        self.assertIn("string.sub(old, 1, 19) >= ARGV[2]", UPSERT_LUA)

    def test_load_statistics_and_no_fake_metrics(self):
        self.assertEqual(percentile([1, 2, 3, 4], 95), 4)
        rows = [{"operation": "write", "status": 200, "success": True, "latency_ms": 8.0},
                {"operation": "write", "status": 503, "success": False, "latency_ms": 12.0}]
        result = stats(rows, 2)
        self.assertEqual(result["write"]["p99_ms"], 8.0)
        self.assertEqual(result["write"]["error_rate"], 0.5)
        doc = report({"label": "test", "url": "http://localhost", "run_id": "abc",
                      "players": 100, "max_inflight": 200,
                      "configured_duration_seconds": 2, "actual_elapsed_seconds": 2,
                      "target_write_rps": 1, "target_read_rps": 0,
                      "offered_requests": {"write": 2}, "completed_requests": 2,
                      "achieved_success_rps": 0.5,
                      "dropped_due_to_backpressure": {}, "operations": result})
        self.assertIn("Achieved successful", doc)
        self.assertIn("503", doc)


class RedisCacheTests(unittest.TestCase):
    def setUp(self):
        client = Mock()
        self.top_script = Mock()
        self.rank_script = Mock()
        client.register_script.side_effect = [self.top_script, self.rank_script]
        self.cache = RedisRankingCache(client=client, failures_to_open=1)

    def test_missing_index_and_empty_leaderboard_are_distinct(self):
        self.top_script.side_effect = [None, []]
        self.assertIsNone(self.cache.top(3))
        self.assertEqual(self.cache.top(3), [])

    def test_rank_uses_exact_score_and_one_based_position(self):
        self.rank_script.return_value = [0, encode_member("winner", 2**63 - 1)]
        self.assertEqual(self.cache.rank("winner"), {"score": 2**63 - 1, "rank": 1})

    def test_circuit_admits_one_recovery_probe(self):
        self.top_script.side_effect = ConnectionError("network failure")
        with patch("cache.time.monotonic", return_value=1), self.assertLogs("cache"):
            self.assertIsNone(self.cache.top(3))
            self.assertIsNone(self.cache.top(3))
        self.assertEqual(self.top_script.call_count, 1)

        def probe(**kwargs):
            self.assertIsNone(self.cache.rank("player"))
            return []

        self.top_script.side_effect = probe
        with patch("cache.time.monotonic", return_value=7):
            self.assertEqual(self.cache.top(3), [])
        self.rank_script.assert_not_called()
        self.rank_script.return_value = None
        self.assertIsNone(self.cache.rank("player"))
        self.rank_script.assert_called_once()


class RankWorkerTests(unittest.TestCase):
    def test_poison_events_fail_before_redis_pipeline(self):
        for raw in (b'{}', b'{"player_id":"player","best_score":-1}',
                    b'{"player_id":"player","best_score":9223372036854775808}',
                    b'{"player_id":"\\ud800","best_score":10}'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_event(raw)
        self.assertEqual(parse_event(b'{"player_id":"player","best_score":9223372036854775807}'),
                         ("player", 2**63 - 1))

    def test_worker_rebuilds_an_index_from_a_previous_redis_instance(self):
        client = Mock()
        pipe = client.pipeline.return_value = Mock()
        pipe.__enter__ = Mock(return_value=pipe)
        pipe.__exit__ = Mock(return_value=False)
        pipe.execute.side_effect = [({"run_id": "fresh"}, "old"),
                                    ({"run_id": "fresh"}, "fresh")]
        with patch("rank_worker.bootstrap") as bootstrap:
            ensure_index(client)
            bootstrap.assert_called_once_with(client)
            ensure_index(client)
            bootstrap.assert_called_once_with(client)


if __name__ == "__main__":
    unittest.main()
