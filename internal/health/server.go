// Package health serves /healthz, /readyz and /metrics.
package health

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/walera/walera/internal/metrics"
)

// Routes mounts the endpoints. connected reports whether Walera has a
// replication slot; it is asked on every request.
func Routes(mux *http.ServeMux, connected func() bool, m *metrics.Registry) {
	m.ReportPGConnection(connected)
	check := func(w http.ResponseWriter, _ *http.Request) {
		if !connected() {
			http.Error(w, "pg disconnected", http.StatusServiceUnavailable)
		}
	}
	mux.HandleFunc("GET /healthz", check)
	mux.HandleFunc("GET /readyz", check)
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.Gatherer(), promhttp.HandlerOpts{
		EnableOpenMetrics: true,
		ErrorHandling:     promhttp.ContinueOnError,
	}))
}
