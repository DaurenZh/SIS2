-- Baseline: preserve the existing owner index. Partial/covering indexes and
-- partitioning belong to later, separately measured tuning migrations.
CREATE TABLE users (
    user_id text PRIMARY KEY,
    username varchar(32) NOT NULL UNIQUE CHECK (char_length(btrim(username)) > 0),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE images (
    image_id text PRIMARY KEY,
    owner_id text NOT NULL REFERENCES users(user_id),
    caption varchar(1000) NOT NULL DEFAULT '',
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'READY', 'DELETED')),
    object_key text NOT NULL DEFAULT '',
    likes_count bigint NOT NULL DEFAULT 0 CHECK (likes_count >= 0),
    comments_count bigint NOT NULL DEFAULT 0 CHECK (comments_count >= 0),
    shares_count bigint NOT NULL DEFAULT 0 CHECK (shares_count >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK ((status = 'DELETED') = (deleted_at IS NOT NULL)),
    CHECK (status <> 'READY' OR object_key <> '')
);
CREATE INDEX images_by_owner ON images (owner_id, created_at DESC, image_id DESC);

CREATE TABLE comments (
    comment_id text PRIMARY KEY,
    image_id text NOT NULL REFERENCES images(image_id),
    user_id text NOT NULL REFERENCES users(user_id),
    text varchar(1000) NOT NULL CHECK (char_length(btrim(text)) > 0),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE likes (
    image_id text NOT NULL REFERENCES images(image_id),
    user_id text NOT NULL REFERENCES users(user_id),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (image_id, user_id)
);

CREATE TABLE share_links (
    token text PRIMARY KEY,
    image_id text NOT NULL REFERENCES images(image_id),
    user_id text NOT NULL REFERENCES users(user_id),
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    CHECK (expires_at > created_at)
);

CREATE TABLE idempotency (
    key text PRIMARY KEY CHECK (octet_length(key) BETWEEN 1 AND 200),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32),
    response bytea NOT NULL,
    expires_at timestamptz NOT NULL
);
