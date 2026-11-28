package observability

import (
	"github.com/DaurenZh/SIS2/internal/service"
	"github.com/prometheus/client_golang/prometheus"
)

// TrackReplica exposes routing and the most recent background health check.
func (m *Metrics) TrackReplica(stats func() service.ReplicaStats) {
	m.registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sis3_replica_ready", Help: "Whether list requests can use the replica.",
		}, func() float64 {
			if stats().Ready {
				return 1
			}
			return 0
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "sis3_replica_lag_bytes", Help: "Sampled replay lag in bytes, or -1 when unavailable.",
		}, func() float64 { return float64(stats().LagBytes) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "sis3_replica_lists_total", Help: "List requests served successfully by the standby.",
		}, func() float64 { return float64(stats().Lists) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "sis3_replica_fallbacks_total", Help: "List requests directed to the primary because replica use failed or was unsafe.",
		}, func() float64 { return float64(stats().Fallbacks) }),
	)
}
