package main

import (
	"testing"
	"time"

	"github.com/DaurenZh/SIS2/internal/lab"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPercentilesIncludeFailures(t *testing.T) {
	samples := make([]observation, 100)
	for n := range samples {
		samples[n] = observation{duration: time.Duration(100-n) * time.Millisecond}
	}
	samples[0].err = status.Error(codes.DeadlineExceeded, "timeout")
	s := summarize(samples)
	if s.P50 != 50 || s.P95 != 95 || s.P99 != 99 || s.Max != 100 || s.Errors != 1 || s.Requests != 100 {
		t.Fatalf("incorrect percentiles: %+v", s)
	}
}

func TestMixedProfileMatchesSpecifiedPercentages(t *testing.T) {
	b := benchmark{dataset: lab.DefaultDataset(), workload: "mix", runID: "test"}
	counts := map[string]int{}
	for n := uint64(0); n < 100; n++ {
		name, _, _ := b.request(n, "measured")
		counts[name]++
	}
	for name, want := range map[string]int{"GetImage": 85, "ListUserImages": 10, "LikeImage": 3, "CreateComment": 1, "CreateImage": 1} {
		if counts[name] != want {
			t.Fatalf("%s=%d; want %d", name, counts[name], want)
		}
	}
}
