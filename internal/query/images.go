// Package query shares the actual application SQL with the EXPLAIN lab.
package query

const ImageColumns = `image_id, owner_id, caption, status, likes_count, comments_count, shares_count, object_key, created_at`
const GetImage = `SELECT ` + ImageColumns + ` FROM images WHERE image_id=$1 AND status!='DELETED'`
const ListOwnerImages = `SELECT ` + ImageColumns + ` FROM images WHERE owner_id=$1 AND status='READY' ORDER BY created_at DESC, image_id DESC LIMIT $2`

// Both cursor columns are NOT NULL. Tuple comparison preserves the descending
// timestamp/ID order and lets the existing B-tree start at the cursor boundary.
const ListOwnerImagesCursor = `SELECT ` + ImageColumns + ` FROM images WHERE owner_id=$1 AND status='READY' AND (created_at, image_id) < ($2, $3) ORDER BY created_at DESC, image_id DESC LIMIT $4`
const PruneIdempotency = `DELETE FROM idempotency WHERE expires_at <= $1`
