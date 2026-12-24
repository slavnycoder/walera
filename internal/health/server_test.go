package health

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/walera/walera/internal/metrics"
)

func TestHealth(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"/healthz", "/readyz"} {
		for _, tc := range []struct {
			connected bool
			code      int
			body      string
		}{
			{true, http.StatusOK, ""},
			{false, http.StatusServiceUnavailable, "pg disconnected\n"},
		} {
			mux := http.NewServeMux()
			Routes(mux, func() bool { return tc.connected }, metrics.New())
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
			if rr.Code != tc.code || rr.Body.String() != tc.body {
				t.Errorf("%s, connected = %v: %d %q; want %d %q", path, tc.connected, rr.Code, rr.Body, tc.code, tc.body)
			}
		}
	}
}

func TestStateIsReadOnEveryRequest(t *testing.T) {
	t.Parallel()
	var connected bool
	mux := http.NewServeMux()
	Routes(mux, func() bool { return connected }, metrics.New())
	for _, tc := range []struct {
		connected bool
		code      int
		metric    string
	}{
		{false, http.StatusServiceUnavailable, "walera_pg_connection_status 0"},
		{true, http.StatusOK, "walera_pg_connection_status 1"},
		{false, http.StatusServiceUnavailable, "walera_pg_connection_status 0"},
	} {
		connected = tc.connected
		ready, scrape := httptest.NewRecorder(), httptest.NewRecorder()
		mux.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		mux.ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if ready.Code != tc.code {
			t.Errorf("connected = %v: /readyz = %d; want %d", connected, ready.Code, tc.code)
		}
		if !strings.Contains(scrape.Body.String(), tc.metric) {
			t.Errorf("connected = %v: /metrics has no %q", connected, tc.metric)
		}
	}
}
