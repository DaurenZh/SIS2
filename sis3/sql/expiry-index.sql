-- The cleanup probe searches by expiry and returns keys in expiry/key order.
CREATE INDEX idempotency_by_expiry ON idempotency (expires_at, key);
