package observability

import "github.com/prometheus/client_golang/prometheus"

func (m *Metrics) TrackAdmission(rejected func() (uint64, uint64)) {
	m.registry.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "sis4_admission_rejected_total", Help: "Requests rejected because the admission lane was full.",
			ConstLabels: prometheus.Labels{"lane": "read"},
		}, func() float64 { reads, _ := rejected(); return float64(reads) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "sis4_admission_rejected_total", Help: "Requests rejected because the admission lane was full.",
			ConstLabels: prometheus.Labels{"lane": "write"},
		}, func() float64 { _, writes := rejected(); return float64(writes) }),
	)
}
