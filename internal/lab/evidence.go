package lab

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/DaurenZh/SIS2/internal/query"
)

const ExpiryCandidates = `SELECT key,expires_at FROM idempotency WHERE expires_at<=$1 ORDER BY expires_at,key LIMIT 500`
const LikeProbe = `SELECT 1 FROM likes WHERE image_id=$1 AND user_id=$2`

type Targets struct {
	Depth   int       `json:"cursor_depth_rows"`
	Created time.Time `json:"cursor_created_at"`
	ImageID string    `json:"cursor_image_id"`
	Cursor  string    `json:"cursor"`
}

func LoadTargets(ctx context.Context, db *sql.DB, depth int) (Targets, error) {
	t := Targets{Depth: depth}
	err := db.QueryRowContext(ctx, `SELECT created_at,image_id FROM images WHERE owner_id=$1 AND status='READY' ORDER BY created_at DESC,image_id DESC OFFSET $2 LIMIT 1`, UserID(1), depth-1).Scan(&t.Created, &t.ImageID)
	if err != nil {
		return t, err
	}
	data, err := json.Marshal(struct {
		CreatedAt string `json:"created_at"`
		ID        string `json:"id"`
	}{t.Created.UTC().Format("2006-01-02T15:04:05.000000000Z"), t.ImageID})
	if err != nil {
		return t, err
	}
	t.Cursor = base64.RawURLEncoding.EncodeToString(data)
	return t, nil
}

type Relation struct {
	Name       string `json:"name"`
	Rows       int64  `json:"rows"`
	TableBytes int64  `json:"table_bytes"`
	IndexBytes int64  `json:"index_bytes"`
	TotalBytes int64  `json:"total_bytes"`
}

type Inspection struct {
	Dataset                 Dataset           `json:"dataset"`
	Captured                time.Time         `json:"captured_at"`
	Database                string            `json:"database"`
	Settings                map[string]string `json:"settings"`
	Relations               []Relation        `json:"relations"`
	Statuses                map[string]int64  `json:"image_status_counts"`
	Expired                 int64             `json:"expired_idempotency_records"`
	CounterTotals           []int64           `json:"likes_comments_shares_counter_totals"`
	Indexes                 map[string]string `json:"index_definitions"`
	CounterSampleMismatches int64             `json:"counter_sample_mismatches"`
}

// Inspect checks counts and totals, plus individual counters for 200 images.
// Comments/shares lack image indexes in the baseline, so sample them in one
// table scan each rather than accidentally scanning a million rows 200 times.
func Inspect(ctx context.Context, db *sql.DB, d Dataset) (Inspection, error) {
	out := Inspection{Dataset: d, Captured: time.Now().UTC(), Settings: map[string]string{}, Statuses: map[string]int64{}, Indexes: map[string]string{}}
	if err := db.QueryRowContext(ctx, `SELECT current_database()`).Scan(&out.Database); err != nil {
		return out, err
	}
	for _, setting := range []string{"server_version", "shared_buffers", "work_mem", "max_connections", "effective_cache_size", "synchronous_commit", "fsync", "full_page_writes", "plan_cache_mode", "max_parallel_workers_per_gather", "autovacuum", "random_page_cost"} {
		var value string
		if err := db.QueryRowContext(ctx, `SELECT current_setting($1)`, setting).Scan(&value); err != nil {
			return out, err
		}
		out.Settings[setting] = value
	}
	for _, name := range []string{"users", "images", "likes", "comments", "share_links", "idempotency"} {
		r := Relation{Name: name}
		// Names are from the fixed allowlist above, never user-provided SQL.
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM `+name).Scan(&r.Rows); err != nil {
			return out, err
		}
		if err := db.QueryRowContext(ctx, `SELECT pg_table_size($1::regclass),pg_indexes_size($1::regclass),pg_total_relation_size($1::regclass)`, name).Scan(&r.TableBytes, &r.IndexBytes, &r.TotalBytes); err != nil {
			return out, err
		}
		out.Relations = append(out.Relations, r)
	}
	want := []int64{int64(d.Users), int64(d.Images), int64(d.Likes), int64(d.Comments), int64(d.Shares), int64(d.Replays)}
	for n, r := range out.Relations {
		if r.Rows != want[n] {
			return out, fmt.Errorf("%s: %d rows; want %d", r.Name, r.Rows, want[n])
		}
	}
	rows, err := db.QueryContext(ctx, `SELECT status,count(*) FROM images GROUP BY status`)
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var s string
		var n int64
		if err := rows.Scan(&s, &n); err != nil {
			rows.Close()
			return out, err
		}
		out.Statuses[s] = n
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, err
	}
	if out.Statuses["READY"] != int64(d.ReadyCount()) || out.Statuses["PENDING"] != int64(d.Images/20) || out.Statuses["DELETED"] != int64(d.Images/20) {
		return out, fmt.Errorf("incorrect status distribution")
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM idempotency WHERE expires_at <= $1`, d.Anchor).Scan(&out.Expired); err != nil {
		return out, err
	}
	if out.Expired != int64(d.Replays/20) {
		return out, fmt.Errorf("incorrect expired-key fraction")
	}
	var likes, comments, shares int64
	if err := db.QueryRowContext(ctx, `SELECT sum(likes_count),sum(comments_count),sum(shares_count) FROM images`).Scan(&likes, &comments, &shares); err != nil {
		return out, err
	}
	out.CounterTotals = []int64{likes, comments, shares}
	if likes != int64(d.Likes) || comments != int64(d.Comments) || shares != int64(d.Shares) {
		return out, fmt.Errorf("counter totals disagree with interaction rows")
	}
	sample := make([]string, 200)
	for n := range sample {
		sample[n] = ImageID(1 + (n*7919)%d.Images)
	}
	err = db.QueryRowContext(ctx, `WITH l AS (SELECT image_id,count(*) AS n FROM likes WHERE image_id=ANY($1) GROUP BY image_id),
        c AS (SELECT image_id,count(*) AS n FROM comments WHERE image_id=ANY($1) GROUP BY image_id),
        s AS (SELECT image_id,count(*) AS n FROM share_links WHERE image_id=ANY($1) GROUP BY image_id)
        SELECT count(*) FROM images i LEFT JOIN l USING(image_id) LEFT JOIN c USING(image_id) LEFT JOIN s USING(image_id)
        WHERE i.image_id=ANY($1) AND (i.likes_count<>coalesce(l.n,0) OR i.comments_count<>coalesce(c.n,0) OR i.shares_count<>coalesce(s.n,0))`, sample).Scan(&out.CounterSampleMismatches)
	if err != nil {
		return out, err
	}
	if out.CounterSampleMismatches != 0 {
		return out, fmt.Errorf("individual sampled counters disagree")
	}
	rows, err = db.QueryContext(ctx, `SELECT indexname,indexdef FROM pg_indexes WHERE schemaname=current_schema() ORDER BY indexname`)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var name, def string
		if err := rows.Scan(&name, &def); err != nil {
			return out, err
		}
		out.Indexes[name] = def
	}
	return out, rows.Err()
}

func SaveJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0644)
}

func CapturePlans(ctx context.Context, db *sql.DB, d Dataset, t Targets, dir string) error {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	queries := []struct {
		name, sql string
		args      []any
		write     bool
	}{
		{"image_lookup", query.GetImage, []any{ImageID(2)}, false},
		{"owner_normal_first", query.ListOwnerImages, []any{UserID(2), 21}, false},
		{"owner_large_first", query.ListOwnerImages, []any{UserID(1), 21}, false},
		{"owner_deep_cursor", query.ListOwnerImagesCursor, []any{UserID(1), t.Created, t.ImageID, 21}, false},
		{"expiry_candidates", ExpiryCandidates, []any{d.Anchor}, false},
		{"expiry_delete_all", query.PruneIdempotency, []any{d.Anchor}, true},
		{"like_pair_probe", LikeProbe, []any{ImageID(1), UserID(d.LikeUser(1, 0))}, false},
	}
	for _, q := range queries {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		var raw []byte
		err = tx.QueryRowContext(ctx, `EXPLAIN (ANALYZE, BUFFERS, SETTINGS, FORMAT JSON) `+q.sql, q.args...).Scan(&raw)
		// EXPLAIN ANALYZE really executes DELETE. Always roll it back; the plan
		// clone is disposable and is never used for the timed benchmarks.
		rollback := tx.Rollback()
		if err != nil {
			return fmt.Errorf("explain %s: %w", q.name, err)
		}
		if rollback != nil {
			return rollback
		}
		if err := os.WriteFile(filepath.Join(dir, q.name+".json"), append(raw, '\n'), 0644); err != nil {
			return err
		}
		if err := SaveJSON(filepath.Join(dir, q.name+"-query.json"), map[string]any{"sql": q.sql, "parameters": q.args, "write_rolled_back": q.write, "note": "Representative EXPLAIN invocation; cached generic application plans may differ."}); err != nil {
			return err
		}
	}
	return nil
}
