package transport

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Admission reserves separate capacity for reads and writes. A full lane
// sheds excess work immediately instead of building another request queue.
type Admission struct {
	reads  requestLane
	writes requestLane
	budget time.Duration
}

type requestLane struct {
	inFlight chan struct{}
	rejected atomic.Uint64
}

func NewAdmission(reads, writes int, budget time.Duration) (*Admission, error) {
	if reads < 0 || writes < 0 || budget < 0 {
		return nil, fmt.Errorf("request caps and budget must be nonnegative")
	}
	if reads == 0 && writes == 0 && budget == 0 {
		return nil, nil
	}
	admission := &Admission{budget: budget}
	if reads > 0 {
		admission.reads.inFlight = make(chan struct{}, reads)
	}
	if writes > 0 {
		admission.writes.inFlight = make(chan struct{}, writes)
	}
	return admission, nil
}

func (a *Admission) Rejected() (reads, writes uint64) {
	return a.reads.rejected.Load(), a.writes.rejected.Load()
}

func (a *Admission) begin(ctx context.Context, read bool) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return ctx, nil, status.FromContextError(err).Err()
	}
	lane := &a.writes
	if read {
		lane = &a.reads
	}
	if lane.inFlight != nil {
		select {
		case lane.inFlight <- struct{}{}:
		default:
			lane.rejected.Add(1)
			return ctx, nil, status.Error(codes.ResourceExhausted, "request capacity reached")
		}
	}
	cancel := context.CancelFunc(func() {})
	if a.budget > 0 {
		ctx, cancel = context.WithTimeout(ctx, a.budget)
	}
	return ctx, func() {
		cancel()
		if lane.inFlight != nil {
			<-lane.inFlight
		}
	}, nil
}

func (a *Admission) HTTP(next http.Handler) http.Handler {
	if a == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, done, err := a.begin(r.Context(), r.Method == http.MethodGet || r.Method == http.MethodHead)
		if err != nil {
			writeError(w, err)
			return
		}
		defer done()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (a *Admission) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
	ctx, done, err := a.begin(ctx, method == "GetImage" || method == "ListUserImages")
	if err != nil {
		return nil, err
	}
	defer done()
	return handler(ctx, req)
}
