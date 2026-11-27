-- Run via: docker compose exec -T primary psql -U leaderboard -d leaderboard < sql/02_inspection_queries.sql

-- Show schema and indexes
SELECT tablename, indexname, indexdef
FROM pg_indexes
WHERE schemaname = 'public' AND tablename IN (
  'baseline_scores', 'player_scores', 'baseline_submissions', 'score_submissions'
)
ORDER BY tablename, indexname;

-- Count daily partitions
SELECT inhrelid::regclass AS partition_name
FROM pg_inherits WHERE inhparent = 'score_submissions'::regclass
ORDER BY partition_name::text;

-- Verify SAME data has been seeded into both schemas
SELECT 'baseline_scores' AS table_name, count(*) FROM baseline_scores
UNION ALL SELECT 'player_scores', count(*) FROM player_scores
UNION ALL SELECT 'baseline_submissions', count(*) FROM baseline_submissions
UNION ALL SELECT 'score_submissions', count(*) FROM score_submissions;

-- These SHOW query plans; EXPLAIN ANALYZE also EXECUTES the SELECT.
EXPLAIN (ANALYZE, BUFFERS)
SELECT player_id, best_score
FROM baseline_scores
ORDER BY best_score DESC, player_id DESC LIMIT 10;

EXPLAIN (ANALYZE, BUFFERS)
SELECT player_id, best_score
FROM player_scores
ORDER BY best_score DESC, player_id DESC LIMIT 10;

EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM baseline_submissions
WHERE submitted_at >= CURRENT_DATE
  AND submitted_at < CURRENT_DATE + INTERVAL '1 day';

EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM score_submissions
WHERE submitted_at >= CURRENT_DATE
  AND submitted_at < CURRENT_DATE + INTERVAL '1 day';

-- PostgreSQL cannot by itself guarantee the sub-50-ms global rank target.
-- Production SIS #1 uses Redis Sorted Set for live global rank.
