package service

import (
	"context"
	"errors"
	"sync/atomic"

	pb "github.com/DaurenZh/SIS2/internal/imagev1"
	"google.golang.org/protobuf/proto"
)

type ImageCache interface {
	Lookup(ctx context.Context, imageID string) (payload []byte, generation string, err error)
	Fill(ctx context.Context, imageID, generation string, payload []byte) (stored bool, err error)
	Invalidate(ctx context.Context, imageID string) error
	Close() error
}

type cacheCounters struct {
	hits, misses, errors, bypasses, invalidations, rejectedFills atomic.Uint64
}

type CacheStats struct {
	Hits, Misses, Errors, Bypasses, Invalidations, RejectedFills uint64
}

// EnableCache transfers ownership of store to the server. Configure it before
// publishing the service to handlers.
func (s *Server) EnableCache(store ImageCache) error {
	if store == nil || s.imageCache != nil {
		return errors.New("cache requires a single non-nil store")
	}
	s.imageCache = store
	return nil
}

func (s *Server) CacheStats() CacheStats {
	return CacheStats{
		Hits:          s.cacheStats.hits.Load(),
		Misses:        s.cacheStats.misses.Load(),
		Errors:        s.cacheStats.errors.Load(),
		Bypasses:      s.cacheStats.bypasses.Load(),
		Invalidations: s.cacheStats.invalidations.Load(),
		RejectedFills: s.cacheStats.rejectedFills.Load(),
	}
}

func (s *Server) lookupImageCache(ctx context.Context, imageID string) (*pb.Image, string) {
	if s.imageCache == nil {
		s.cacheStats.bypasses.Add(1)
		return nil, ""
	}
	payload, generation, err := s.imageCache.Lookup(ctx, imageID)
	if err != nil {
		s.cacheStats.errors.Add(1)
		s.cacheStats.bypasses.Add(1)
		return nil, ""
	}
	if len(payload) == 0 {
		s.cacheStats.misses.Add(1)
		return nil, generation
	}
	image := &pb.Image{}
	if err := proto.Unmarshal(payload, image); err != nil || image.ImageId != imageID || image.Status != "READY" {
		s.cacheStats.errors.Add(1)
		s.cacheStats.bypasses.Add(1)
		return nil, ""
	}
	s.cacheStats.hits.Add(1)
	return image, ""
}

func (s *Server) fillImageCache(ctx context.Context, image *pb.Image, generation string) {
	if generation == "" || image.Status != "READY" {
		return
	}
	payload, err := proto.Marshal(image)
	if err != nil {
		s.cacheStats.errors.Add(1)
		return
	}
	stored, err := s.imageCache.Fill(ctx, image.ImageId, generation, payload)
	if err != nil {
		s.cacheStats.errors.Add(1)
	} else if !stored {
		s.cacheStats.rejectedFills.Add(1)
	}
}

// InvalidateImageCache evicts a shared entry after the database commit. A
// canceled HTTP or RPC request cannot undo that commit, so the store gets its
// own bounded timeout. TTL bounds stale reuse if Redis cannot accept the DEL.
func (s *Server) InvalidateImageCache(ctx context.Context, imageID string) {
	if s.imageCache == nil || imageID == "" {
		return
	}
	if err := s.imageCache.Invalidate(context.WithoutCancel(ctx), imageID); err != nil {
		s.cacheStats.errors.Add(1)
		return
	}
	s.cacheStats.invalidations.Add(1)
}
