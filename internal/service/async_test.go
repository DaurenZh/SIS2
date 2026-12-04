package service

import (
	"context"
	"testing"

	pb "github.com/DaurenZh/SIS2/internal/imagev1"
)

func TestCompleteUploadQueuesOneJobAndReplaysSnapshot(t *testing.T) {
	s := newInternalTestServer(t)
	s.EnableAsyncProcessing()
	ctx := context.Background()
	created, err := s.CreateImage(ctx, &pb.CreateImageRequest{
		OwnerId: "owner", ObjectKey: "fixture.png", IdempotencyKey: "create-async",
	})
	if err != nil {
		t.Fatal(err)
	}
	id := created.Image.ImageId
	request := &pb.CompleteUploadRequest{ImageId: id, IdempotencyKey: "complete-async"}
	for _, r := range []*pb.CompleteUploadRequest{request, request, {ImageId: id}} {
		result, err := s.CompleteUpload(ctx, r)
		if err != nil || result.GetImage().GetStatus() != "PROCESSING" {
			t.Fatalf("completion = %v, %v", result, err)
		}
	}
	var count int
	err = s.db.QueryRowContext(ctx, `SELECT count(*) FROM image_jobs WHERE image_id=$1 AND published_at IS NULL`, id).Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("outbox contains %d pending jobs, err=%v", count, err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE images SET status='READY' WHERE image_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	replay, err := s.CompleteUpload(ctx, request)
	if err != nil || replay.GetImage().GetStatus() != "PROCESSING" {
		t.Fatalf("saved completion snapshot = %v, %v", replay, err)
	}
	current, err := s.GetImage(ctx, &pb.GetImageRequest{ImageId: id})
	if err != nil || current.GetImage().GetStatus() != "READY" {
		t.Fatalf("current status = %v, %v", current, err)
	}
}
