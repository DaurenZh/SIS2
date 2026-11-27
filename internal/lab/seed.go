package lab

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

// Seed refuses populated databases. All data and the completion marker commit
// together: interruption leaves no half-seeded dataset to benchmark by mistake.
func Seed(ctx context.Context, db *sql.DB, url string, d Dataset) error {
	if err := d.Validate(); err != nil {
		return err
	}
	var rows int64
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM users)+(SELECT count(*) FROM images)+(SELECT count(*) FROM likes)+(SELECT count(*) FROM comments)+(SELECT count(*) FROM share_links)+(SELECT count(*) FROM idempotency)`).Scan(&rows); err != nil {
		return err
	}
	if rows != 0 {
		return fmt.Errorf("seed requires empty lab tables; found %d rows; existing data was preserved", rows)
	}
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	// A second seed process cannot pass the empty-table check while we insert.
	if _, err := tx.Exec(ctx, `LOCK TABLE users,images,likes,comments,share_links,idempotency IN ACCESS EXCLUSIVE MODE`); err != nil {
		return err
	}
	var empty bool
	if err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM users) AND NOT EXISTS(SELECT 1 FROM images)`).Scan(&empty); err != nil {
		return err
	}
	if !empty {
		return fmt.Errorf("another process populated the lab database")
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE lab_dataset (singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), manifest jsonb NOT NULL)`); err != nil {
		return err
	}
	steps := []struct {
		name, query string
		args        []any
	}{
		{"users", `INSERT INTO users(user_id,username,created_at)
            SELECT 'usr-'||md5('sis3-user-'||n), 'lab-user-'||n, $2::timestamptz-interval '1 year'
            FROM generate_series(1,$1::integer) AS n`, []any{d.Users, d.Anchor}},
		{"images", `WITH source AS (
            SELECT n, (n-1)%20<18 AS ready,
                   ((n-1)/20*18+(n-1)%20+1) AS ordinal,
                   $3::timestamptz-(((n::bigint*7919)%31536000)*interval '1 second') AS created
            FROM generate_series(1,$1::integer) AS n)
            INSERT INTO images(image_id,owner_id,caption,status,object_key,likes_count,comments_count,shares_count,created_at,updated_at,deleted_at)
            SELECT 'img-'||md5('sis3-image-'||n),
                   'usr-'||md5('sis3-user-'||(CASE WHEN n<=$4 THEN 1 ELSE 2+(n-$4-1)%($2-1) END)),
                   repeat('a',CASE WHEN n%100=1 THEN 1000 ELSE 80 END),
                   CASE WHEN ready THEN 'READY' WHEN (n-1)%20=18 THEN 'PENDING' ELSE 'DELETED' END,
                   'lab/'||lpad(n::text,9,'0')||'.png',
                   CASE WHEN ready THEN $5::integer/$8::integer+CASE WHEN ordinal<=$5%$8 THEN 1 ELSE 0 END ELSE 0 END,
                   CASE WHEN ready THEN $6::integer/$8+CASE WHEN ordinal<=$6%$8 THEN 1 ELSE 0 END ELSE 0 END,
                   CASE WHEN ready THEN $7::integer/$8+CASE WHEN ordinal<=$7%$8 THEN 1 ELSE 0 END ELSE 0 END,
                   created,created,CASE WHEN (n-1)%20=19 THEN created+interval '1 hour' ELSE NULL END
            FROM source`, []any{d.Images, d.Users, d.Anchor, d.LargeOwner, d.Likes, d.Comments, d.Shares, d.ReadyCount()}},
		{"likes", `WITH source AS (SELECT n,n%$2+1 AS ordinal,n/$2 AS round FROM generate_series(0,$1::integer-1) AS n)
            INSERT INTO likes(image_id,user_id,created_at)
            SELECT 'img-'||md5('sis3-image-'||((ordinal-1)/18*20+(ordinal-1)%18+1)),
                   'usr-'||md5('sis3-user-'||(1+(ordinal*97+round*7919)%$3)), $4::timestamptz
            FROM source`, []any{d.Likes, d.ReadyCount(), d.Users, d.Anchor}},
		{"comments", `WITH source AS (SELECT n,n%$2+1 AS ordinal FROM generate_series(0,$1::integer-1) AS n)
            INSERT INTO comments(comment_id,image_id,user_id,text,created_at)
            SELECT 'cmt-'||md5('sis3-comment-'||n),'img-'||md5('sis3-image-'||((ordinal-1)/18*20+(ordinal-1)%18+1)),
                   'usr-'||md5('sis3-user-'||(1+n%$3)),repeat('c',80),$4::timestamptz FROM source`, []any{d.Comments, d.ReadyCount(), d.Users, d.Anchor}},
		{"shares", `WITH source AS (SELECT n,n%$2+1 AS ordinal FROM generate_series(0,$1::integer-1) AS n)
            INSERT INTO share_links(token,image_id,user_id,created_at,expires_at)
            SELECT md5('sis3-share-'||n),'img-'||md5('sis3-image-'||((ordinal-1)/18*20+(ordinal-1)%18+1)),
                   'usr-'||md5('sis3-user-'||(1+n%$3)),$4::timestamptz,$4::timestamptz+interval '1 day' FROM source`, []any{d.Shares, d.ReadyCount(), d.Users, d.Anchor}},
	}
	for _, step := range steps {
		start := time.Now()
		if _, err := tx.Exec(ctx, step.query, step.args...); err != nil {
			return fmt.Errorf("seed %s: %w", step.name, err)
		}
		log.Printf("seeded %s in %s", step.name, time.Since(start).Round(time.Millisecond))
	}
	start := time.Now()
	_, err = tx.CopyFrom(ctx, pgx.Identifier{"idempotency"}, []string{"key", "fingerprint", "response", "expires_at"}, pgx.CopyFromSlice(d.Replays, func(n int) ([]any, error) {
		image := n + 1
		key := fmt.Sprint("seed-key-", image)
		req := &pb.CreateImageRequest{IdempotencyKey: key, OwnerId: UserID(d.Owner(image)), Caption: d.Caption(image), ObjectKey: d.ObjectKey(image)}
		data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
		if err != nil {
			return nil, err
		}
		hash := sha256.Sum256(append([]byte("CreateImage\x00"), data...))
		response, err := proto.Marshal(&pb.CreateImageResponse{Image: &pb.Image{ImageId: ImageID(image), OwnerId: req.OwnerId, Caption: req.Caption, ObjectKey: req.ObjectKey, Status: "PENDING", CreatedAt: d.Created(image).UTC().Format("2006-01-02T15:04:05.000000000Z")}})
		if err != nil {
			return nil, err
		}
		expires := d.Anchor.Add(24 * time.Hour)
		if image%20 == 0 {
			expires = d.Anchor.Add(-time.Hour)
		}
		return []any{key, hash[:], response, expires}, nil
	}))
	if err != nil {
		return fmt.Errorf("seed idempotency: %w", err)
	}
	log.Printf("seeded idempotency in %s", time.Since(start).Round(time.Millisecond))
	data, err := json.Marshal(d)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO lab_dataset(manifest) VALUES($1)`, string(data)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func LoadDataset(ctx context.Context, db *sql.DB) (Dataset, error) {
	var raw []byte
	var d Dataset
	if err := db.QueryRowContext(ctx, `SELECT manifest FROM lab_dataset WHERE singleton`).Scan(&raw); err != nil {
		return d, err
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return d, err
	}
	return d, d.Validate()
}
