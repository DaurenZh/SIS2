package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"github.com/DaurenZh/SIS2/internal/testdb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPostgresReplayAcrossIndependentPools(t *testing.T) {
	cfg := testdb.Config(t)
	first, err := NewPostgresServer(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := NewPostgresServer(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := &pb.CreateImageRequest{IdempotencyKey: "same-key", OwnerId: "owner", Caption: "one write"}
	results := make(chan *pb.CreateImageResponse, 50)
	errs := make(chan error, 50)
	var wg sync.WaitGroup
	for n := 0; n < 50; n++ {
		svc := first
		if n%2 == 1 {
			svc = second
		}
		wg.Add(1)
		go func(s *Server) {
			defer wg.Done()
			out, err := s.CreateImage(ctx, req)
			results <- out
			errs <- err
		}(svc)
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var imageID string
	for out := range results {
		if imageID == "" {
			imageID = out.Image.ImageId
		}
		if out.Image.ImageId != imageID {
			t.Fatal("duplicate key produced different images")
		}
	}
	var images, replays int
	if err := first.db.QueryRow(`SELECT (SELECT count(*) FROM images),(SELECT count(*) FROM idempotency)`).Scan(&images, &replays); err != nil {
		t.Fatal(err)
	}
	if images != 1 || replays != 1 {
		t.Fatalf("images=%d replay records=%d", images, replays)
	}
}

func TestPostgresConcurrentSocialCounters(t *testing.T) {
	s := newInternalTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	image, err := s.CreateImage(ctx, &pb.CreateImageRequest{IdempotencyKey: "image", OwnerId: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	const users = 24
	ids := make([]string, users)
	for n := range ids {
		u, err := s.CreateUser(ctx, &pb.CreateUserRequest{Username: fmt.Sprintf("user-%d", n)})
		if err != nil {
			t.Fatal(err)
		}
		ids[n] = u.User.UserId
	}
	errs := make(chan error, users*2)
	var wg sync.WaitGroup
	// Each user's same like, comment and share is submitted twice in parallel.
	// Likes deduplicate by their PK; the other two use saved replay responses.
	for n, userID := range ids {
		for repeat := 0; repeat < 2; repeat++ {
			wg.Add(1)
			go func(n int, userID string) {
				defer wg.Done()
				_, err := s.LikeImage(ctx, &pb.LikeImageRequest{ImageId: image.Image.ImageId, UserId: userID})
				if err == nil {
					_, err = s.CreateComment(ctx, &pb.CreateCommentRequest{ImageId: image.Image.ImageId, UserId: userID, Text: "hello", IdempotencyKey: fmt.Sprint("comment-", n)})
				}
				if err == nil {
					_, err = s.CreateShareLink(ctx, &pb.CreateShareLinkRequest{ImageId: image.Image.ImageId, UserId: userID, IdempotencyKey: fmt.Sprint("share-", n)})
				}
				errs <- err
			}(n, userID)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.GetImage(ctx, &pb.GetImageRequest{ImageId: image.Image.ImageId})
	if err != nil {
		t.Fatal(err)
	}
	var likes, comments, shares int64
	if err := s.db.QueryRow(`SELECT (SELECT count(*) FROM likes),(SELECT count(*) FROM comments),(SELECT count(*) FROM share_links)`).Scan(&likes, &comments, &shares); err != nil {
		t.Fatal(err)
	}
	if likes != users || comments != users || shares != users || got.Image.LikesCount != likes || got.Image.CommentsCount != comments || got.Image.SharesCount != shares {
		t.Fatalf("rows likes/comments/shares=%d/%d/%d; stored counters=%v", likes, comments, shares, got.Image)
	}
}

func TestPostgresRollbackAfterBusinessChanges(t *testing.T) {
	s := newInternalTestServer(t)
	ctx := context.Background()
	image, err := s.CreateImage(ctx, &pb.CreateImageRequest{IdempotencyKey: "image", OwnerId: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.CreateCommentRequest{ImageId: image.Image.ImageId, UserId: "owner", Text: "rollback", IdempotencyKey: "failed"}
	_, err = write(ctx, s, "CreateComment", req.IdempotencyKey, req, &pb.CreateCommentResponse{}, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO comments(comment_id,image_id,user_id,text) VALUES('rollback',$1,'owner','rollback')`, req.ImageId); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE images SET comments_count=comments_count+1 WHERE image_id=$1`, req.ImageId); err != nil {
			return err
		}
		return status.Error(codes.Internal, "injected failure after both changes")
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("unexpected error: %v", err)
	}
	var comments, counter, replays int
	if err := s.db.QueryRow(`SELECT (SELECT count(*) FROM comments),comments_count,(SELECT count(*) FROM idempotency WHERE key='failed') FROM images WHERE image_id=$1`, req.ImageId).Scan(&comments, &counter, &replays); err != nil {
		t.Fatal(err)
	}
	if comments != 0 || counter != 0 || replays != 0 {
		t.Fatalf("partial commit: comments=%d counter=%d replays=%d", comments, counter, replays)
	}
}

func TestPostgresCompletionWaitsForConcurrentDelete(t *testing.T) {
	s := newInternalTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	image, err := s.CreateImage(ctx, &pb.CreateImageRequest{IdempotencyKey: "image", OwnerId: "owner", ObjectKey: "demo.png"})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var blocker int
	if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&blocker); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE images SET status='DELETED',deleted_at=now() WHERE image_id=$1`, image.Image.ImageId); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.CompleteUpload(ctx, &pb.CompleteUploadRequest{ImageId: image.Image.ImageId})
		done <- err
	}()
	// Wait for the actual DB lock dependency, rather than guessing with sleep.
	for {
		var waiting bool
		err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, blocker).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("completion did not wait for deletion: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("completion after deletion: %v", err)
	}
	if _, err := s.GetImage(ctx, &pb.GetImageRequest{ImageId: image.Image.ImageId}); status.Code(err) != codes.NotFound {
		t.Fatalf("deleted image became visible: %v", err)
	}
}

func TestPostgresIdempotencyLockCancellation(t *testing.T) {
	s := newInternalTestServer(t)
	tx, err := s.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	hash := sha256.Sum256([]byte("blocked-key"))
	lockID := int64(binary.BigEndian.Uint64(hash[:8]))
	if _, err := tx.Exec(`SELECT pg_advisory_xact_lock($1)`, lockID); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req := &pb.CreateImageRequest{IdempotencyKey: "blocked-key", OwnerId: "owner", Caption: "before timeout"}
	if _, err := s.CreateImage(ctx, req); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("lock wait did not respect deadline: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	// A different payload with the same key succeeds only if the canceled attempt
	// left neither a business row nor a saved response behind.
	req.Caption = "after timeout"
	if _, err := s.CreateImage(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var images, replays int
	if err := s.db.QueryRow(`SELECT (SELECT count(*) FROM images),(SELECT count(*) FROM idempotency)`).Scan(&images, &replays); err != nil {
		t.Fatal(err)
	}
	if images != 1 || replays != 1 {
		t.Fatalf("canceled lock wait committed: images=%d replay records=%d", images, replays)
	}
}
