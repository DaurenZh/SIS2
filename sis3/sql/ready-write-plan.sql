-- Diagnostic for the PENDING → READY mutation on 1,000 full-seed images.
-- EXPLAIN ANALYZE performs the writes. Run on a disposable seeded clone.
BEGIN;

EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON)
UPDATE images
SET status = 'READY', updated_at = clock_timestamp()
FROM generate_series(19, 19999, 20) AS seed(n)
WHERE images.image_id = 'img-' || md5('sis3-image-' || seed.n)
  AND images.status = 'PENDING';

ROLLBACK;
