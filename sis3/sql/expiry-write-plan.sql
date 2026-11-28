-- Diagnostic for 1,000 inserts into the replay table on a seeded clone.
-- Reuse serialized response sizes from the seed. These rows are rolled back
-- and serve only to compare index maintenance and WAL for the write statement.
BEGIN;

EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
INSERT INTO idempotency (key, fingerprint, response, expires_at)
SELECT 'wal-probe-key-' || seed.n,
       sha256(convert_to('wal-probe-key-' || seed.n, 'UTF8')),
       replay.response,
       replay.expires_at
FROM generate_series(1, 1000) AS seed(n)
JOIN idempotency AS replay ON replay.key = 'seed-key-' || seed.n;

ROLLBACK;
