// Package jobs publishes durable upload jobs and processes them through Kafka.
package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func Enqueue(ctx context.Context, tx *sql.Tx, imageID string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO image_jobs(image_id) VALUES($1)`, imageID)
	return err
}

type event struct {
	Version int    `json:"version"`
	ImageID string `json:"image_id"`
}

// claimNext reserves one row in a short SQL statement. SKIP LOCKED lets
// publishers in other pods take another row. A crashed publisher's lease
// expires, making the job eligible for publication again.
func claimNext(ctx context.Context, db *sql.DB) (string, time.Time, error) {
	var imageID string
	var lease time.Time
	err := db.QueryRowContext(ctx, `
		WITH next AS (
		    SELECT image_id FROM image_jobs
		    WHERE published_at IS NULL AND publish_after <= now()
		    ORDER BY publish_after, image_id
		    LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE image_jobs AS j
		SET publish_after=clock_timestamp()+interval '15 seconds',
		    publish_attempts=publish_attempts+1
		FROM next WHERE j.image_id=next.image_id
		RETURNING j.image_id, j.publish_after`).Scan(&imageID, &lease)
	return imageID, lease, err
}

func publishNext(ctx context.Context, db *sql.DB, writer *kafka.Writer) (bool, error) {
	claimCtx, cancelClaim := context.WithTimeout(ctx, 3*time.Second)
	imageID, lease, err := claimNext(claimCtx, db)
	cancelClaim()
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim outbox job: %w", err)
	}
	data, err := json.Marshal(event{Version: 1, ImageID: imageID})
	if err != nil {
		return true, err
	}
	publishCtx, cancelPublish := context.WithTimeout(ctx, 4*time.Second)
	err = writer.WriteMessages(publishCtx, kafka.Message{Key: []byte(imageID), Value: data})
	cancelPublish()
	if ctx.Err() != nil {
		return true, ctx.Err()
	}
	updateCtx, cancelUpdate := context.WithTimeout(ctx, 3*time.Second)
	defer cancelUpdate()
	if err != nil {
		// Keep the lease as a retry delay. Its timestamp fences off a previous
		// publisher whose lease expired before this SQL update could run.
		_, updateErr := db.ExecContext(updateCtx, `UPDATE image_jobs SET publish_error=$3
		    WHERE image_id=$1 AND publish_after=$2 AND published_at IS NULL`,
			imageID, lease, "Kafka publication failed")
		return true, errors.Join(fmt.Errorf("publish image %s: %w", imageID, err), updateErr)
	}
	// An acknowledgement recorded in Kafka just before this process crashes can
	// produce a second message after lease expiry. The worker accepts duplicates.
	_, err = db.ExecContext(updateCtx, `UPDATE image_jobs
	    SET published_at=clock_timestamp(),publish_error=''
	    WHERE image_id=$1 AND publish_after=$2 AND published_at IS NULL`, imageID, lease)
	return true, err
}

func runPublisher(ctx context.Context, db *sql.DB, writer *kafka.Writer) error {
	for ctx.Err() == nil {
		found, err := publishNext(ctx, db, writer)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			log.Printf("image outbox: %v", err)
			if !wait(ctx, time.Second) {
				return nil
			}
		} else if !found && !wait(ctx, 200*time.Millisecond) {
			return nil
		}
	}
	return nil
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
