-- Run with psql -X -v ON_ERROR_STOP=1 -f bench/subscription_plan.sql
-- Model statistics taken before subscriber 5 joins. Temp tables never autoanalyze.
BEGIN;
CREATE TEMP TABLE subscriptions (
    id bigserial PRIMARY KEY,
    subscriber_type_id int NOT NULL,
    subscription_type smallint NOT NULL,
    aggregate_id bigint NOT NULL,
    aggregate_version int NOT NULL,
    UNIQUE (subscriber_type_id, subscription_type, aggregate_id)
);
INSERT INTO subscriptions (subscriber_type_id, subscription_type, aggregate_id, aggregate_version)
SELECT n, 1, i, 1 FROM generate_series(1,4) n, generate_series(1,20000) i;
ANALYZE subscriptions;
INSERT INTO subscriptions (subscriber_type_id, subscription_type, aggregate_id, aggregate_version)
SELECT 5, 1, i, 1 FROM generate_series(1,20000) i;

-- Match the VALUES shape used by advanceGroup. Restore the same rows between plans.
SELECT string_agg(format('(1::smallint, %s::bigint, 1::int, 2::int)', i), ',') AS changes
FROM generate_series(1,8) i \gset
SAVEPOINT original;
EXPLAIN (ANALYZE, BUFFERS)
WITH changes(kind, agg, expected, next_version) AS (VALUES :changes),
locked AS (
    SELECT s.id, c.next_version FROM subscriptions s JOIN changes c
      ON s.subscription_type = c.kind AND s.aggregate_id = c.agg
    WHERE s.subscriber_type_id = 5 AND s.aggregate_version = c.expected
    ORDER BY s.subscription_type, s.aggregate_id FOR UPDATE OF s)
UPDATE subscriptions s SET aggregate_version = locked.next_version
FROM locked WHERE s.id = locked.id;
ROLLBACK TO original;

EXPLAIN (ANALYZE, BUFFERS)
WITH changes(kind, agg, expected, next_version) AS (VALUES :changes),
locked AS (
    SELECT hit.id, c.next_version
    FROM (SELECT * FROM changes ORDER BY kind, agg) c
    CROSS JOIN LATERAL (
        SELECT s.id FROM subscriptions s
        WHERE s.subscriber_type_id = 5 AND s.subscription_type = c.kind
          AND s.aggregate_id = c.agg AND s.aggregate_version = c.expected
        FOR UPDATE OF s
    ) hit)
UPDATE subscriptions s SET aggregate_version = locked.next_version
FROM locked WHERE s.id = locked.id;

DO $$
BEGIN
    IF (SELECT count(*) FROM subscriptions WHERE aggregate_version = 2) <> 8 OR
       EXISTS (SELECT FROM subscriptions WHERE subscriber_type_id = 5
               AND aggregate_id <= 8 AND aggregate_version <> 2) THEN
        RAISE EXCEPTION 'Unexpected grouped update';
    END IF;
END $$;
ROLLBACK;
