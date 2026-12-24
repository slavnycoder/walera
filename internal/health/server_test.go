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
	var connected bool
	mux := http.NewServeMux()
	Routes(mux, func() bool { return connected }, metrics.New())
	get := func(path string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		return rr
	}
	for _, tc := range []struct {
		connected bool
		code      int
		body      string
		metric    string
	}{
		{false, http.StatusServiceUnavailable, "pg disconnected\n", "walera_pg_connection_status 0"},
		{true, http.StatusOK, "", "walera_pg_connection_status 1"},
		{false, http.StatusServiceUnavailable, "pg disconnected\n", "walera_pg_connection_status 0"},
	} {
		connected = tc.connected
		for _, path := range []string{"/healthz", "/readyz"} {
			if rr := get(path); rr.Code != tc.code || rr.Body.String() != tc.body {
				t.Errorf("%s, connected = %v: %d %q; want %d %q", path, connected, rr.Code, rr.Body, tc.code, tc.body)
			}
		}
		if !strings.Contains(get("/metrics").Body.String(), tc.metric) {
			t.Errorf("connected = %v: /metrics has no %q", connected, tc.metric)
		}
	}
}
