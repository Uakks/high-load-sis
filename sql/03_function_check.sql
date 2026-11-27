-- Check best-score, duplicate, and conflicting-idempotency behavior.
SELECT * FROM accept_score('manual-demo-001', 'alice', 1500);
SELECT * FROM accept_score('manual-demo-001', 'alice', 1500);
SELECT * FROM accept_score('manual-demo-002', 'alice', 1200);
SELECT player_id, best_score FROM player_scores WHERE player_id = 'alice';
SELECT submission_id, player_id, score FROM score_submissions WHERE player_id = 'alice';
SELECT submission_id, player_id, best_score, published_at FROM outbox_events WHERE player_id = 'alice';
-- An attempt to reuse 'manual-demo-001' for another player/score raises an exception:
-- SELECT * FROM accept_score('manual-demo-001', 'bob', 9000);
