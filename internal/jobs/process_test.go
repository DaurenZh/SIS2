package jobs

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"image"
	"image/png"
	"strings"
	"testing"
	"time"

	"github.com/DaurenZh/SIS2/internal/database"
	"github.com/DaurenZh/SIS2/internal/storage"
	"github.com/DaurenZh/SIS2/internal/testdb"
)

func TestProcessRecordsTerminalOutcomeOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := database.Open(ctx, testdb.Config(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects, err := storage.NewLocal(t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	var valid bytes.Buffer
	if err := png.Encode(&valid, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal(err)
	}
	if err := objects.Put(ctx, "valid.png", &valid, int64(valid.Len()), "image/png"); err != nil {
		t.Fatal(err)
	}
	bad := strings.NewReader("corrupt image")
	if err := objects.Put(ctx, "invalid.png", bad, int64(bad.Len()), "image/png"); err != nil {
		t.Fatal(err)
	}

	for _, row := range []struct {
		id, state, failure      string
		width, height, attempts int
	}{
		{"valid", "READY", "", 3, 2, 1},
		{"invalid", "FAILED", "invalid JPEG, PNG or WebP image", 0, 0, 1},
		{"missing", "FAILED", "source image unavailable", 0, 0, 3},
	} {
		t.Run(row.id, func(t *testing.T) {
			queueImage(t, ctx, db, row.id)
			for delivery := 0; delivery < 2; delivery++ {
				if err := process(ctx, db, objects, row.id); err != nil {
					t.Fatal(err)
				}
			}
			var state, failure string
			var width, height, attempts int
			var finished bool
			err := db.QueryRowContext(ctx, `SELECT status,processing_error,width,height,process_attempts,processed_at IS NOT NULL
			    FROM images JOIN image_jobs USING(image_id) WHERE image_id=$1`, row.id).
				Scan(&state, &failure, &width, &height, &attempts, &finished)
			if err != nil || state != row.state || failure != row.failure || width != row.width ||
				height != row.height || attempts != row.attempts || !finished {
				t.Fatalf("outcome=%q/%q %dx%d attempts=%d finished=%t err=%v", state, failure, width, height, attempts, finished, err)
			}
		})
	}

	queueImage(t, ctx, db, "deleted")
	if _, err := db.ExecContext(ctx, `UPDATE images SET status='DELETED',deleted_at=now() WHERE image_id='deleted'`); err != nil {
		t.Fatal(err)
	}
	// Simulate a worker whose decode finished immediately after a delete.
	finished, err := recordOutcome(ctx, db, "deleted", outcome{width: 1, height: 1})
	if err != nil || !finished {
		t.Fatalf("worker must acknowledge deleted image, finished=%t err=%v", finished, err)
	}
	var state string
	if err := db.QueryRowContext(ctx, `SELECT status FROM images WHERE image_id='deleted'`).Scan(&state); err != nil || state != "DELETED" {
		t.Fatalf("worker changed deleted image to %q, err=%v", state, err)
	}
}

func queueImage(t *testing.T, ctx context.Context, db *sql.DB, id string) {
	t.Helper()
	_, err := db.ExecContext(ctx, `WITH inserted AS (
	    INSERT INTO images(image_id,owner_id,status,object_key) VALUES ($1,'owner','PROCESSING',$2) RETURNING image_id
	) INSERT INTO image_jobs(image_id) SELECT image_id FROM inserted`, id, id+".png")
	if err != nil {
		t.Fatal(err)
	}
}

func TestOutboxLeaseCanBeReclaimedAfterPublisherStops(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := database.Open(ctx, testdb.Config(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	queueImage(t, ctx, db, "queued")
	first, lease, err := claimNext(ctx, db)
	if first != "queued" || err != nil {
		t.Fatalf("first claim = %q, %v", first, err)
	}
	if _, _, err := claimNext(ctx, db); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("another publisher claimed an active lease, err=%v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE image_jobs SET publish_after=now() WHERE image_id='queued'`); err != nil {
		t.Fatal(err)
	}
	second, replacement, err := claimNext(ctx, db)
	if second != "queued" || lease.Equal(replacement) || err != nil {
		t.Fatalf("retry = %q, renewed lease=%t, err=%v", second, !lease.Equal(replacement), err)
	}
	var attempts int
	if err := db.QueryRowContext(ctx, `SELECT publish_attempts FROM image_jobs WHERE image_id='queued'`).Scan(&attempts); err != nil || attempts != 2 {
		t.Fatalf("publish attempts = %d, err=%v", attempts, err)
	}
}
