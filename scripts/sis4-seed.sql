INSERT INTO users (user_id, username)
VALUES ('sis4-bench-owner', 'sis4-bench-owner'), ('sis4-bench-writer', 'sis4-bench-writer')
ON CONFLICT (user_id) DO NOTHING;

-- The load test reads metadata. Object byte validation runs separately with
-- a real upload to MinIO. Fix timestamps and IDs across all trial variants.
INSERT INTO images (image_id, owner_id, caption, status, object_key, created_at)
SELECT 'sis4-bench-' || n,
       'sis4-bench-owner',
       repeat('SIS4 image metadata ', 4),
       'READY',
       'benchmark/metadata/' || n || '.png',
       timestamptz '2026-01-01 00:00:00+00' + n * interval '1 second'
FROM generate_series(1, 1024) AS fixture(n)
ON CONFLICT (image_id) DO NOTHING;

ANALYZE images;
