package health

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/walera/walera/internal/metrics"
)

func get(connected bool, path, origin string, corsOrigins ...string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	Routes(mux, func() bool { return connected }, metrics.New(), corsOrigins)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Origin", origin)
	mux.ServeHTTP(rr, req)
	return rr
}

func TestHealthz(t *testing.T) {
	t.Parallel()
	if rr := get(true, "/healthz", ""); rr.Code != http.StatusOK || rr.Body.Len() != 0 {
		t.Errorf("connected: %d %q; want 200 and no body", rr.Code, rr.Body)
	}
	rr := get(false, "/healthz", "")
	if rr.Code != http.StatusServiceUnavailable || rr.Body.String() != "pg disconnected" {
		t.Errorf("disconnected: %d %q; want 503 %q", rr.Code, rr.Body, "pg disconnected")
	}
	if ct := rr.Header().Get("Content-Type"); ct != "text/plain" {
		t.Errorf("Content-Type = %q", ct)
	}
}

func TestReadyz(t *testing.T) {
	t.Parallel()
	if rr := get(true, "/readyz", ""); rr.Code != http.StatusOK || rr.Body.String() != `{"status":"ok"}` {
		t.Errorf("connected: %d %q; want 200 and status ok", rr.Code, rr.Body)
	}
	rr := get(false, "/readyz", "")
	var body struct {
		Reason    string
		CheckedAt time.Time `json:"checked_at"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("%v: %s", err, rr.Body)
	}
	if rr.Code != http.StatusServiceUnavailable || body.Reason != "pg disconnected" || time.Since(body.CheckedAt) > time.Minute {
		t.Errorf("disconnected: %d %+v; want 503, pg disconnected, now", rr.Code, body)
	}
	if ct := rr.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	for connected, want := range map[bool]string{true: "walera_pg_connection_status 1", false: "walera_pg_connection_status 0"} {
		rr := get(connected, "/metrics", "")
		if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), want) {
			t.Errorf("connected = %v: status %d, no %q", connected, rr.Code, want)
		}
		if ct := rr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
			t.Errorf("Content-Type = %q", ct)
		}
	}
}

func TestStateIsReadOnEveryRequest(t *testing.T) {
	t.Parallel()
	var connected bool
	mux := http.NewServeMux()
	Routes(mux, func() bool { return connected }, metrics.New(), nil)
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

func TestCORS(t *testing.T) {
	t.Parallel()
	const app = "http://localhost:8081"
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		for _, tc := range []struct {
			name, origin         string
			allowed              []string
			wantOrigin, wantVary string
		}{
			{"match", app, []string{app}, app, "Origin"},
			{"unknown origin", "http://evil.example", []string{app}, "", "Origin"},
			{"no origin", "", []string{app}, "", "Origin"},
			{"not configured", app, nil, "", ""},
		} {
			h := get(true, path, tc.origin, tc.allowed...).Header()
			if h.Get("Access-Control-Allow-Origin") != tc.wantOrigin || h.Get("Timing-Allow-Origin") != tc.wantOrigin ||
				(h.Get("Access-Control-Allow-Credentials") == "true") != (tc.wantOrigin != "") || h.Get("Vary") != tc.wantVary {
				t.Errorf("%s, %s: headers %v", path, tc.name, h)
			}
		}
	}
}
