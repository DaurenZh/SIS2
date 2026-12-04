package jobs

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"time"

	"github.com/DaurenZh/SIS2/internal/storage"
	_ "golang.org/x/image/webp"
)

const (
	maxImageBytes         = 16 << 20
	maxImagePixels        = 16 << 20
	maxImageSide          = 8192
	maxProcessingAttempts = 3
)

type outcome struct {
	width, height int
	failure       string
	retry         bool
}

func inspectObject(ctx context.Context, objects storage.Store, key string) outcome {
	file, err := objects.Open(ctx, key)
	if err != nil {
		return outcome{failure: "source image unavailable", retry: true}
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxImageBytes+1))
	if err != nil {
		return outcome{failure: "source image read failed", retry: true}
	}
	if len(data) > maxImageBytes {
		return outcome{failure: "source image exceeds 16 MiB"}
	}
	config, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return outcome{failure: "invalid JPEG, PNG or WebP image"}
	}
	// Check the header before allocating the decoded pixel buffer.
	if config.Width <= 0 || config.Height <= 0 || config.Width > maxImageSide ||
		config.Height > maxImageSide || config.Width*config.Height > maxImagePixels {
		return outcome{failure: "source image dimensions exceed processing limits"}
	}
	decoded, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return outcome{failure: "incomplete or corrupt source image"}
	}
	size := decoded.Bounds().Size()
	return outcome{width: size.X, height: size.Y}
}

func process(ctx context.Context, db *sql.DB, objects storage.Store, imageID string) error {
	for ctx.Err() == nil {
		lookupCtx, cancelLookup := context.WithTimeout(ctx, 3*time.Second)
		var key string
		err := db.QueryRowContext(lookupCtx, `SELECT i.object_key FROM images i
		    JOIN image_jobs j USING(image_id) WHERE i.image_id=$1 AND i.status='PROCESSING'`, imageID).Scan(&key)
		cancelLookup()
		if errors.Is(err, sql.ErrNoRows) {
			return nil // A previous delivery completed the job or the image was deleted.
		}
		if err != nil {
			return err
		}
		objectCtx, cancelObject := context.WithTimeout(ctx, 5*time.Second)
		result := inspectObject(objectCtx, objects, key)
		cancelObject()
		writeCtx, cancelWrite := context.WithTimeout(ctx, 3*time.Second)
		terminal, err := recordOutcome(writeCtx, db, imageID, result)
		cancelWrite()
		if err != nil || terminal {
			return err
		}
		if !wait(ctx, 500*time.Millisecond) {
			break
		}
	}
	return ctx.Err()
}

func recordOutcome(ctx context.Context, db *sql.DB, imageID string, result outcome) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// DeleteImage uses the same row lock. Recheck after reading the object,
	// because a delete or a duplicate delivery may have won in the meantime.
	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM images WHERE image_id=$1 FOR UPDATE`, imageID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if status != "PROCESSING" {
		return true, nil
	}
	var attempts int
	err = tx.QueryRowContext(ctx, `UPDATE image_jobs SET process_attempts=process_attempts+1
	    WHERE image_id=$1 RETURNING process_attempts`, imageID).Scan(&attempts)
	if err != nil {
		return false, err
	}
	if result.retry && attempts < maxProcessingAttempts {
		return false, tx.Commit()
	}
	status = "READY"
	if result.failure != "" {
		status = "FAILED"
	}
	_, err = tx.ExecContext(ctx, `UPDATE images SET status=$2,width=$3,height=$4,
	    processing_error=$5,updated_at=clock_timestamp() WHERE image_id=$1`,
		imageID, status, result.width, result.height, result.failure)
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE image_jobs SET processed_at=clock_timestamp() WHERE image_id=$1`, imageID); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
