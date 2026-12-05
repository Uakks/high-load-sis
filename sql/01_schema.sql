-- SIS #3 leaderboard. Both schemas hold logically identical data.
-- Player IDs are text, matching SIS #2. C collation makes ties deterministic.

-- BEFORE: only essential primary keys. Top-N and history filters need large scans.
CREATE TABLE IF NOT EXISTS baseline_scores (
    player_id TEXT COLLATE "C" PRIMARY KEY,
    best_score BIGINT NOT NULL CHECK (best_score >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS baseline_submissions (
    submission_id TEXT PRIMARY KEY,
    player_id TEXT COLLATE "C" NOT NULL,
    score BIGINT NOT NULL CHECK (score >= 0),
    submitted_at TIMESTAMPTZ NOT NULL
);

-- AFTER: small hot table with an index matching ORDER BY for top-N.
CREATE TABLE IF NOT EXISTS player_scores (
    player_id TEXT COLLATE "C" PRIMARY KEY,
    best_score BIGINT NOT NULL CHECK (best_score >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_player_scores_rank
    ON player_scores (best_score DESC, player_id DESC);

-- The immutable score history is partitioned by DAY to support retention.
-- PostgreSQL partitioned unique keys must contain the partition key.
CREATE TABLE IF NOT EXISTS score_submissions (
    submission_id TEXT NOT NULL,
    player_id TEXT COLLATE "C" NOT NULL,
    score BIGINT NOT NULL CHECK (score >= 0),
    submitted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (submitted_at, submission_id)
) PARTITION BY RANGE (submitted_at);

DO $$
DECLARE
    day_start DATE;
BEGIN
    FOR i IN 0..13 LOOP
        day_start := CURRENT_DATE - i;
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I PARTITION OF score_submissions FOR VALUES FROM (%L) TO (%L)',
            'score_submissions_' || to_char(day_start, 'YYYYMMDD'),
            day_start, day_start + 1
        );
    END LOOP;
    day_start := CURRENT_DATE + 1;
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF score_submissions FOR VALUES FROM (%L) TO (%L)',
        'score_submissions_' || to_char(day_start, 'YYYYMMDD'),
        day_start, day_start + 1
    );
END $$;

CREATE INDEX IF NOT EXISTS idx_score_submissions_player_time
    ON score_submissions (player_id, submitted_at DESC);

-- Global idempotency is enforced here, NOT with the partitioned history PK.
CREATE TABLE IF NOT EXISTS submission_keys (
    submission_id TEXT PRIMARY KEY,
    player_id TEXT COLLATE "C" NOT NULL,
    score BIGINT NOT NULL,
    best_score_at_submission BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_submission_keys_created_at ON submission_keys(created_at);

-- Transactional outbox for Kafka relay in the SIS #1 architecture.
CREATE TABLE IF NOT EXISTS outbox_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    submission_id TEXT NOT NULL,
    player_id TEXT COLLATE "C" NOT NULL,
    best_score BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events (event_id) WHERE published_at IS NULL;

-- This function is a reference for full durable writes; benchmark separately
-- measures the narrower hot-table UPSERT to isolate index maintenance cost.
CREATE OR REPLACE FUNCTION accept_score(
    p_submission_id TEXT, p_player_id TEXT, p_score BIGINT
) RETURNS TABLE(best_score BIGINT, duplicate BOOLEAN)
LANGUAGE plpgsql AS $$
DECLARE
    claimed_rows INTEGER;
    old_request RECORD;
    new_best BIGINT;
BEGIN
    IF p_submission_id IS NULL OR p_submission_id = '' OR
       p_player_id IS NULL OR p_player_id = '' OR
       p_score IS NULL OR p_score < 0 THEN
        RAISE EXCEPTION 'submission_id, player_id and non-negative score required';
    END IF;

    INSERT INTO submission_keys (submission_id, player_id, score, best_score_at_submission)
    VALUES (p_submission_id, p_player_id, p_score, 0)
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS claimed_rows = ROW_COUNT;

    IF claimed_rows = 0 THEN
        SELECT k.player_id, k.score, k.best_score_at_submission
        INTO old_request FROM submission_keys k WHERE k.submission_id = p_submission_id;
        IF old_request.player_id <> p_player_id OR old_request.score <> p_score THEN
            RAISE EXCEPTION 'submission_id reused with different payload';
        END IF;
        RETURN QUERY SELECT old_request.best_score_at_submission, TRUE;
        RETURN;
    END IF;

    INSERT INTO player_scores AS ps (player_id, best_score)
    VALUES (p_player_id, p_score)
    ON CONFLICT (player_id) DO UPDATE
        SET best_score = EXCLUDED.best_score,
            updated_at = now()
        WHERE EXCLUDED.best_score > ps.best_score
    RETURNING ps.best_score INTO new_best;

    IF NOT FOUND THEN
        -- The UPSERT locks the existing row even when its score stays the same.
        -- Read it in a fresh statement in case the row was inserted concurrently.
        SELECT ps.best_score INTO STRICT new_best
        FROM player_scores ps WHERE ps.player_id = p_player_id;
    END IF;

    UPDATE submission_keys k SET best_score_at_submission = new_best
    WHERE k.submission_id = p_submission_id;
    INSERT INTO score_submissions (submission_id, player_id, score)
    VALUES (p_submission_id, p_player_id, p_score);
    INSERT INTO outbox_events (submission_id, player_id, best_score)
    VALUES (p_submission_id, p_player_id, new_best);

    RETURN QUERY SELECT new_best, FALSE;
END $$;
