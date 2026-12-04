package observability

import (
	"github.com/DaurenZh/SIS2/internal/service"
	"github.com/prometheus/client_golang/prometheus"
)

func (m *Metrics) TrackCache(stats func() service.CacheStats) {
	outcomes := []struct {
		name  string
		value func(service.CacheStats) uint64
	}{
		{"hit", func(s service.CacheStats) uint64 { return s.Hits }},
		{"miss", func(s service.CacheStats) uint64 { return s.Misses }},
		{"error", func(s service.CacheStats) uint64 { return s.Errors }},
		{"bypass", func(s service.CacheStats) uint64 { return s.Bypasses }},
		{"invalidation", func(s service.CacheStats) uint64 { return s.Invalidations }},
		{"rejected_fill", func(s service.CacheStats) uint64 { return s.RejectedFills }},
	}
	for _, outcome := range outcomes {
		m.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        "sis4_cache_operations_total",
			Help:        "Image metadata cache operations by outcome.",
			ConstLabels: prometheus.Labels{"outcome": outcome.name},
		}, func() float64 { return float64(outcome.value(stats())) }))
	}
}
