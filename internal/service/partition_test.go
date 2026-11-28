package service

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPartitionLikesPreservesDataAndBehavior(t *testing.T) {
	s := newInternalTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	created, err := s.CreateImage(ctx, &pb.CreateImageRequest{
		IdempotencyKey: "partition-image", OwnerId: "owner", ObjectKey: "partition.jpg",
	})
	if err != nil {
		t.Fatal(err)
	}
	imageID := created.Image.ImageId
	oldLike := &pb.LikeImageRequest{ImageId: imageID, UserId: "owner"}
	if _, err := s.LikeImage(ctx, oldLike); err != nil {
		t.Fatal(err)
	}
	var oldTime time.Time
	if err := s.db.QueryRowContext(ctx, `SELECT created_at FROM likes`).Scan(&oldTime); err != nil {
		t.Fatal(err)
	}
	newUser, err := s.CreateUser(ctx, &pb.CreateUserRequest{Username: "second-liker"})
	if err != nil {
		t.Fatal(err)
	}

	migration, err := os.ReadFile("../../sis3/sql/partition-likes.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, string(migration)); err != nil {
		t.Fatal(err)
	}
	var leaves int
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM pg_partition_tree('likes') WHERE isleaf`).Scan(&leaves); err != nil || leaves != 8 {
		t.Fatalf("partitions=%d, want 8, err=%v", leaves, err)
	}
	var copiedTime time.Time
	var leaf bool
	err = s.db.QueryRowContext(ctx, `SELECT created_at, tableoid <> 'likes'::regclass
		FROM likes WHERE image_id=$1 AND user_id=$2`, imageID, "owner").Scan(&copiedTime, &leaf)
	if err != nil || !oldTime.Equal(copiedTime) || !leaf {
		t.Fatalf("copied like has timestamp=%v, want %v, on leaf=%v, err=%v", copiedTime, oldTime, leaf, err)
	}

	newLike := &pb.LikeImageRequest{ImageId: imageID, UserId: newUser.User.UserId}
	for _, step := range []struct {
		request *pb.LikeImageRequest
		count   int64
	}{
		{oldLike, 1},
		{newLike, 2},
		{newLike, 2},
	} {
		result, err := s.LikeImage(ctx, step.request)
		if err != nil || result.GetLikesCount() != step.count {
			t.Fatalf("like result=%v, want count=%d, err=%v", result, step.count, err)
		}
	}
	var rowCount int
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM likes`).Scan(&rowCount); err != nil || rowCount != 2 {
		t.Fatalf("like rows=%d, want 2, err=%v", rowCount, err)
	}
	for _, pair := range [][2]string{{"missing-image", "owner"}, {imageID, "missing-user"}} {
		_, err := s.db.ExecContext(ctx, `INSERT INTO likes(image_id, user_id) VALUES ($1, $2)`, pair[0], pair[1])
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
			t.Fatalf("expected foreign key rejection for %v, got %v", pair, err)
		}
	}
}
