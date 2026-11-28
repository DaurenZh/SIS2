-- Apply to a dedicated SIS3 database copy. The table lock protects the copy
-- and name swap from concurrent writes. Run VACUUM (ANALYZE) likes after commit
-- to refresh statistics and visibility information for the experiment.
BEGIN;

LOCK TABLE likes IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF (SELECT relkind FROM pg_class WHERE oid = 'likes'::regclass) <> 'r' THEN
        RAISE EXCEPTION 'expected an ordinary likes table';
    END IF;
END;
$$;

-- The primary key includes image_id. Equal pairs therefore route to the
-- same partition, where the local unique index enforces the constraint.
CREATE TABLE likes_partitioned (
    image_id text NOT NULL REFERENCES images(image_id),
    user_id text NOT NULL REFERENCES users(user_id),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (image_id, user_id)
) PARTITION BY HASH (image_id);

CREATE TABLE likes_p0 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE likes_p1 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 1);
CREATE TABLE likes_p2 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 2);
CREATE TABLE likes_p3 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 3);
CREATE TABLE likes_p4 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 4);
CREATE TABLE likes_p5 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 5);
CREATE TABLE likes_p6 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 6);
CREATE TABLE likes_p7 PARTITION OF likes_partitioned FOR VALUES WITH (MODULUS 8, REMAINDER 7);

DO $$
DECLARE
    expected_rows bigint;
    copied_rows bigint;
BEGIN
    SELECT count(*) INTO expected_rows FROM likes;
    INSERT INTO likes_partitioned (image_id, user_id, created_at)
        SELECT image_id, user_id, created_at FROM likes;
    GET DIAGNOSTICS copied_rows = ROW_COUNT;
    IF copied_rows <> expected_rows THEN
        RAISE EXCEPTION 'copied % likes, expected %', copied_rows, expected_rows;
    END IF;
END;
$$;

-- Switch the name only after the copy and its constraints have succeeded.
-- DROP uses RESTRICT, so any unexpected dependency aborts the whole change.
ALTER TABLE likes RENAME TO likes_unpartitioned;
ALTER TABLE likes_partitioned RENAME TO likes;
DROP TABLE likes_unpartitioned;
ALTER TABLE likes RENAME CONSTRAINT likes_partitioned_pkey TO likes_pkey;

COMMIT;
