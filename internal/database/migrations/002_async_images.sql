-- Keep legacy READY rows valid. Asynchronous jobs store decoded dimensions.
ALTER TABLE images
    DROP CONSTRAINT images_status_check,
    ADD CONSTRAINT images_status_check
        CHECK (status IN ('PENDING', 'PROCESSING', 'READY', 'FAILED', 'DELETED')),
    ADD CONSTRAINT images_processing_object_check
        CHECK (status <> 'PROCESSING' OR object_key <> ''),
    ADD COLUMN width integer NOT NULL DEFAULT 0 CHECK (width >= 0),
    ADD COLUMN height integer NOT NULL DEFAULT 0 CHECK (height >= 0),
    ADD COLUMN processing_error text NOT NULL DEFAULT '';

-- One row per image. CompleteUpload inserts it in the image-state transaction.
CREATE TABLE image_jobs (
    image_id text PRIMARY KEY REFERENCES images(image_id),
    queued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    publish_after timestamptz NOT NULL DEFAULT clock_timestamp(),
    publish_attempts integer NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
    published_at timestamptz,
    publish_error text NOT NULL DEFAULT '',
    process_attempts integer NOT NULL DEFAULT 0 CHECK (process_attempts >= 0),
    processed_at timestamptz
);

CREATE INDEX image_jobs_to_publish ON image_jobs(publish_after, image_id)
    WHERE published_at IS NULL;
