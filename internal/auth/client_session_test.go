package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
)

func TestClient_OpenSession_OK(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("Method = %s; want POST", r.Method)
		}
		if r.URL.Path != "/auth/sessions" {
			t.Errorf("Path = %s; want /auth/sessions", r.URL.Path)
		}
		if got, want := r.Header.Get("Authorization"), "Bearer the-token"; got != want {
			t.Errorf("Authorization: got %q; want %q", got, want)
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["channel"] != "users:42" {
			t.Errorf("body.channel = %q; want users:42", body["channel"])
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(validBody))
	}))
	t.Cleanup(srv.Close)

	c, mc := newTestClient(t, srv.URL, 2*time.Second)
	m, err := c.OpenSession(context.Background(), "the-token", ForwardedAuth{}, "users:42", "req-open-1")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	if m.UserID != "u1" {
		t.Errorf("UserID = %q; want u1", m.UserID)
	}
	if v := gatherCounter(t, mc, "walera_auth_requests_total", "result", "ok"); v != 1 {
		t.Errorf("ok counter: got %v; want 1", v)
	}
}

func TestClient_OpenSession_RejectsMissingCredentials(t *testing.T) {
	t.Parallel()
	c, _ := newTestClient(t, "http://unused", time.Second)
	_, err := c.OpenSession(context.Background(), "", ForwardedAuth{}, "users:1", "req-x")
	var ue *ErrUnauthorized
	if !errors.As(err, &ue) {
		t.Fatalf("err = %v (%T); want *ErrUnauthorized", err, err)
	}
	if string(ue.Body) != `{"reason":"missing_credentials"}` {
		t.Errorf("body = %q; want missing_credentials JSON", ue.Body)
	}
}

func TestClient_SnapshotFlag(t *testing.T) {
	t.Parallel()
	bodies := make(chan map[string]any, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b map[string]any
		_ = json.NewDecoder(r.Body).Decode(&b)
		bodies <- b
		_, _ = w.Write([]byte(validBody))
	}))
	t.Cleanup(srv.Close)
	c, _ := newTestClient(t, srv.URL, 2*time.Second)

	if _, err := c.OpenSession(context.Background(), "tok", ForwardedAuth{}, "users:1", "req-1"); err != nil {
		t.Fatal(err)
	}
	if b := <-bodies; b["snapshot"] != true || b["channel"] != "users:1" {
		t.Errorf("open body = %v; want channel users:1, snapshot true", b)
	}
	if _, err := c.RefreshSession(context.Background(), "tok", ForwardedAuth{}, "users:1", "req-2"); err != nil {
		t.Fatal(err)
	}
	if b := <-bodies; b["snapshot"] != false {
		t.Errorf("refresh body = %v; want snapshot false", b)
	}
}

func TestClient_SeparateTimeouts(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(validBody))
	}))
	t.Cleanup(srv.Close)
	c := New(Config{BackendURL: srv.URL, OpenTimeout: 5 * time.Second, RequestTimeout: 50 * time.Millisecond},
		Deps{Logger: zerolog.Nop(), Metrics: metrics.New()})

	if _, err := c.OpenSession(context.Background(), "tok", ForwardedAuth{}, "users:1", "req-1"); err != nil {
		t.Errorf("open: %v; want the longer timeout to apply", err)
	}
	if _, err := c.RefreshSession(context.Background(), "tok", ForwardedAuth{}, "users:1", "req-2"); err == nil {
		t.Error("refresh succeeded; want the shorter timeout to apply")
	}
}

func TestClient_ResponseSizeLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		size int
		ok   bool
	}{{"5MiB", 5 << 20, true}, {"over_10MiB", 10 << 20, false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := `{"user_id":"u1","tables":{"users":["id"]},"initial_data":"` + strings.Repeat("x", tc.size) + `"}`
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(srv.Close)
			var log threadSafeBuf
			c := New(Config{BackendURL: srv.URL, OpenTimeout: 10 * time.Second, RequestTimeout: 10 * time.Second},
				Deps{Logger: zerolog.New(&log), Metrics: metrics.New()})
			_, err := c.OpenSession(context.Background(), "tok", ForwardedAuth{}, "users:1", "req-1")
			if (err == nil) != tc.ok {
				t.Fatalf("err = %v; want ok=%v", err, tc.ok)
			}
			if !tc.ok && !strings.Contains(log.String(), "auth: response too large") {
				t.Errorf("log = %q; want the size named as the cause", log.String())
			}
			if strings.Contains(log.String(), "xxxx") {
				t.Error("snapshot content leaked into the log")
			}
		})
	}
}
