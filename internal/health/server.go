// Package health serves /healthz, /readyz and /metrics.
package health

import (
	"encoding/json"
	"net/http"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/walera/walera/internal/metrics"
)

// Routes mounts the endpoints. connected reports whether Walera has a
// replication slot; it is asked on every request.
func Routes(mux *http.ServeMux, connected func() bool, m *metrics.Registry, corsOrigins []string) {
	metricsHandler := promhttp.HandlerFor(m.Gatherer(), promhttp.HandlerOpts{
		EnableOpenMetrics: true,
		ErrorHandling:     promhttp.ContinueOnError,
	})
	handle := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, withCORS(corsOrigins, h))
	}

	handle("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if connected() {
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("pg disconnected"))
	})
	handle("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if connected() {
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"reason":     "pg disconnected",
			"checked_at": time.Now().UTC().Format(time.RFC3339Nano),
		})
	})
	handle("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		status := 0.0
		if connected() {
			status = 1
		}
		m.PGConnectionStatus().Set(status)
		metricsHandler.ServeHTTP(w, r)
	})
}

func withCORS(origins []string, h http.HandlerFunc) http.HandlerFunc {
	if len(origins) == 0 {
		return h
	}
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); slices.Contains(origins, origin) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Set("Timing-Allow-Origin", origin)
		}
		h(w, r)
	}
}
