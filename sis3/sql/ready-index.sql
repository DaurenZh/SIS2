-- Both owner-list queries have a literal status = 'READY' predicate.
-- Keep the existing full owner index so the experiment measures one addition.
CREATE INDEX images_ready_by_owner
    ON images (owner_id, created_at DESC, image_id DESC)
    WHERE status = 'READY';
