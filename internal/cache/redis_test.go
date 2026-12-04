package cache

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestRedisSharesEntriesAndRejectsStaleFill(t *testing.T) {
	url := os.Getenv("SIS4_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set SIS4_TEST_REDIS_URL to run Redis integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	namespace := fmt.Sprintf("sis4:test:fence:%d", time.Now().UnixNano())
	first := openTestRedis(t, url, namespace)
	second := openTestRedis(t, url, namespace)
	isolated := openTestRedis(t, url, namespace+":other")
	const imageID = "one-image"
	t.Cleanup(func() {
		_ = first.Invalidate(context.Background(), imageID)
		_ = isolated.Invalidate(context.Background(), imageID)
	})

	_, oldGeneration, err := first.Lookup(ctx, imageID)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Invalidate(ctx, imageID); err != nil {
		t.Fatal(err)
	}
	_, newGeneration, err := second.Lookup(ctx, imageID)
	if err != nil {
		t.Fatal(err)
	}
	if newGeneration == oldGeneration {
		t.Fatal("invalidation did not retire the old generation")
	}
	if stored, err := first.Fill(ctx, imageID, oldGeneration, []byte("stale")); err != nil || stored {
		t.Fatalf("pre-invalidation fill stored=%t err=%v", stored, err)
	}

	if err := second.client.PExpire(ctx, second.key(imageID), 5*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	current := []byte{0, 250, 77, 1}
	if stored, err := second.Fill(ctx, imageID, newGeneration, current); err != nil || !stored {
		t.Fatalf("current fill stored=%t err=%v", stored, err)
	}
	if stored, err := first.Fill(ctx, imageID, newGeneration, []byte("competing")); err != nil || stored {
		t.Fatalf("competing fill stored=%t err=%v", stored, err)
	}
	if ttl, err := first.client.PTTL(ctx, first.key(imageID)).Result(); err != nil || ttl <= 0 || ttl > 5*time.Second {
		t.Fatalf("fill did not preserve TTL: %s err=%v", ttl, err)
	}
	if got, _, err := first.Lookup(ctx, imageID); err != nil || !bytes.Equal(got, current) {
		t.Fatalf("other client read %v err=%v, want %v", got, err, current)
	}
	if got, _, err := isolated.Lookup(ctx, imageID); err != nil || len(got) != 0 {
		t.Fatalf("separate namespace read %v err=%v, want miss", got, err)
	}
}

func openTestRedis(t *testing.T, url, namespace string) *Redis {
	t.Helper()
	store, err := Open(Config{URL: url, Namespace: namespace, Timeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}
