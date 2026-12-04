package service

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/DaurenZh/SIS2/internal/cache"
	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"github.com/DaurenZh/SIS2/internal/testdb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestImageCacheAcrossServers(t *testing.T) {
	url := os.Getenv("SIS4_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set SIS4_TEST_REDIS_URL to run Redis integration tests")
	}
	cfg := testdb.Config(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	namespace := id("sis4:test:service:")
	start := func() *Server {
		t.Helper()
		s, err := NewPostgresServer(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		store, err := cache.Open(cache.Config{URL: url, Namespace: namespace, Timeout: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.EnableCache(store); err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
		return s
	}
	writer, reader := start(), start()
	created, err := writer.CreateImage(ctx, &pb.CreateImageRequest{
		IdempotencyKey: "cache-create", OwnerId: "owner", ObjectKey: "cache-demo.png", Caption: "initial",
	})
	if err != nil {
		t.Fatal(err)
	}
	imageID := created.Image.ImageId
	get := func(s *Server) *pb.Image {
		t.Helper()
		response, err := s.GetImage(ctx, &pb.GetImageRequest{ImageId: imageID})
		if err != nil {
			t.Fatal(err)
		}
		return response.Image
	}
	if get(writer).Status != "PENDING" || get(writer).Status != "PENDING" || writer.CacheStats().Misses != 2 {
		t.Fatalf("PENDING should stay out of Redis: %+v", writer.CacheStats())
	}
	if _, err := writer.CompleteUpload(ctx, &pb.CompleteUploadRequest{ImageId: imageID}); err != nil {
		t.Fatal(err)
	}
	if get(writer).Status != "READY" || get(reader).Status != "READY" || reader.CacheStats().Hits != 1 {
		t.Fatalf("second server should hit READY from first server: %+v", reader.CacheStats())
	}
	if _, err := writer.UpdateImage(ctx, &pb.UpdateImageRequest{ImageId: imageID, Caption: "updated", IdempotencyKey: "cache-update"}); err != nil {
		t.Fatal(err)
	}
	if got := get(reader).Caption; got != "updated" {
		t.Fatalf("other server saw stale caption %q", got)
	}
	if _, err := writer.LikeImage(ctx, &pb.LikeImageRequest{ImageId: imageID, UserId: "owner"}); err != nil {
		t.Fatal(err)
	}
	if got := get(reader).LikesCount; got != 1 {
		t.Fatalf("other server saw stale likes count %d", got)
	}
	if _, err := writer.DeleteImage(ctx, &pb.DeleteImageRequest{ImageId: imageID}); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetImage(ctx, &pb.GetImageRequest{ImageId: imageID}); status.Code(err) != codes.NotFound {
		t.Fatalf("other server served deleted image: %v", err)
	}
	if stats := reader.CacheStats(); stats.Hits != 1 || stats.Misses != 3 || stats.Errors != 0 {
		t.Fatalf("unexpected reader cache stats: %+v", stats)
	}
}

type unavailableImageCache struct{}

func (unavailableImageCache) Lookup(context.Context, string) ([]byte, string, error) {
	return nil, "", context.DeadlineExceeded
}

func (unavailableImageCache) Fill(context.Context, string, string, []byte) (bool, error) {
	return false, context.DeadlineExceeded
}

func (unavailableImageCache) Invalidate(context.Context, string) error {
	return context.DeadlineExceeded
}
func (unavailableImageCache) Close() error { return nil }

func TestImageCacheFailurePreservesDatabasePath(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := NewPostgresServer(ctx, testdb.Config(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.EnableCache(unavailableImageCache{}); err != nil {
		t.Fatal(err)
	}
	created, err := s.CreateImage(ctx, &pb.CreateImageRequest{
		IdempotencyKey: "fallback-create", OwnerId: "owner", ObjectKey: "fallback-demo.png",
	})
	if err != nil {
		t.Fatal(err)
	}
	imageID := created.Image.ImageId
	if _, err := s.CompleteUpload(ctx, &pb.CompleteUploadRequest{ImageId: imageID}); err != nil {
		t.Fatalf("cache failure changed the outcome of a committed write: %v", err)
	}
	image, err := s.GetImage(ctx, &pb.GetImageRequest{ImageId: imageID})
	if err != nil || image.GetImage().GetStatus() != "READY" {
		t.Fatalf("database fallback returned %v, %v", image, err)
	}
	if stats := s.CacheStats(); stats.Bypasses != 1 || stats.Errors != 2 || stats.Invalidations != 0 {
		t.Fatalf("unexpected cache error/bypass counters: %+v", stats)
	}
}
