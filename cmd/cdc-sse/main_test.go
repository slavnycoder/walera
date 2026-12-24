package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthcheckTarget(t *testing.T) {
	for addr, want := range map[string]string{
		"":               "127.0.0.1:8080",
		":9000":          "127.0.0.1:9000",
		"0.0.0.0:9000":   "127.0.0.1:9000",
		"[::]:9000":      "127.0.0.1:9000",
		"10.1.2.3:9000":  "10.1.2.3:9000",
		"[fd00::1]:9000": "[fd00::1]:9000",
		"localhost:9000": "localhost:9000",
	} {
		if got := healthcheckTarget(addr); got != want {
			t.Errorf("healthcheckTarget(%q) = %q; want %q", addr, got, want)
		}
	}
}

func TestHealthy_IgnoresProxy(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	for status, want := range map[int]bool{http.StatusOK: true, http.StatusServiceUnavailable: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				t.Errorf("path = %q; want /healthz", r.URL.Path)
			}
			w.WriteHeader(status)
		}))
		if got := healthy(srv.URL + "/healthz"); got != want {
			t.Errorf("%d: healthy = %v; want %v", status, got, want)
		}
		srv.Close()
	}
	// Go never uses a proxy for loopback, so the requests above prove nothing about it.
	if probeClient.Transport.(*http.Transport).Proxy != nil {
		t.Error("the probe asks a proxy")
	}
}
