package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAdmissionSharesLimitsAcrossProtocolsAndIsolatesWrites(t *testing.T) {
	admission, err := NewAdmission(1, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		_, err := admission.Unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/images/GetImage"}, func(ctx context.Context, _ any) (any, error) {
			close(started)
			select {
			case <-release:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		finished <- err
	}()
	<-started
	defer func() {
		close(release)
		if err := <-finished; err != nil {
			t.Errorf("first read failed: %v", err)
		}
	}()
	handler := admission.HTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	full := httptest.NewRecorder()
	handler.ServeHTTP(full, httptest.NewRequest(http.MethodGet, "/v1/images/demo", nil))
	if full.Code != http.StatusTooManyRequests {
		t.Fatalf("REST read while a gRPC read holds the lane returned %d", full.Code)
	}
	write := httptest.NewRecorder()
	handler.ServeHTTP(write, httptest.NewRequest(http.MethodPost, "/v1/images", nil))
	if write.Code != http.StatusNoContent {
		t.Fatalf("read saturation blocked the write lane: %d", write.Code)
	}
	_, err = admission.Unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/images/GetImage"}, func(context.Context, any) (any, error) {
		t.Fatal("full read lane admitted another gRPC call")
		return nil, nil
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("gRPC read rejection: %v", err)
	}
	if reads, writes := admission.Rejected(); reads != 2 || writes != 0 {
		t.Fatalf("unexpected rejection counts %d/%d", reads, writes)
	}
}

func TestAdmissionAddsBudgetAndReleasesSlot(t *testing.T) {
	admission, err := NewAdmission(1, 1, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, done, err := admission.begin(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("request context did not receive a deadline")
	}
	done()
	caller, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	readmitted, again, err := admission.begin(caller, true)
	if err != nil {
		t.Fatalf("expired request slot was not released: %v", err)
	}
	defer again()
	actual, _ := readmitted.Deadline()
	want, _ := caller.Deadline()
	if !actual.Equal(want) {
		t.Fatalf("server budget replaced earlier caller deadline: %v instead of %v", actual, want)
	}
}
