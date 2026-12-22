package auth

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"
)

// An auth outage must not extend a live grant past TTL + retry backoffs.
func TestSubscriber_AuthOutage_DropsAfterTTL(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c := newSubTestClient(t, srv.srv.URL)

	initial := makeMap(t, "id", "email")
	initial.TTLSeconds = 0
	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: initial,
		DefaultTTL: 15 * time.Millisecond,
		Backoffs:   []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond},
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.RefreshLoop(ctx) }()
	defer func() { cancel(); <-done }()

	select {
	case <-s.Sub.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber still alive 2s into an auth outage; want auth_unavailable drop")
	}
	if got := s.Sub.Reason(); got != "auth_unavailable" {
		t.Fatalf("Sub.Reason = %q; want auth_unavailable", got)
	}
}

func TestSubscriber_RefreshReplaysClientCredentials(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		bearer     string
		wantAuth   string
		wantCookie string
	}{
		{"bearer", "tok-1", "Bearer tok-1", "sess-1"},
		{"cookie_only", "", "", "sess-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var gotPath, gotAuth, gotCookie string
			srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				gotPath = r.URL.Path
				gotAuth = r.Header.Get("Authorization")
				if c, err := r.Cookie("session_id"); err == nil {
					gotCookie = c.Value
				}
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(permissionsBody(t, map[string][]string{"orders": {"id"}}))
			})
			c := newSubTestClient(t, srv.srv.URL)
			s := newTestSubscriber(t, subscriberTestOpts{
				Client:     c,
				InitialMap: makeMap(t, "id"),
				Bearer:     tc.bearer,
				Forwarded:  ForwardedAuth{Cookies: []*http.Cookie{{Name: "session_id", Value: "sess-1"}}},
			})

			s.tryRefresh(context.Background())

			mu.Lock()
			defer mu.Unlock()
			if gotPath != "/auth/sessions" {
				t.Errorf("refresh path = %q; want /auth/sessions", gotPath)
			}
			if gotAuth != tc.wantAuth {
				t.Errorf("Authorization = %q; want %q", gotAuth, tc.wantAuth)
			}
			if gotCookie != tc.wantCookie {
				t.Errorf("session_id cookie = %q; want %q", gotCookie, tc.wantCookie)
			}
			if r := s.Sub.Reason(); r != "" {
				t.Fatalf("Sub.Reason = %q; want alive", r)
			}
		})
	}
}

func TestSubscriber_RefreshDifferentUserRevokes(t *testing.T) {
	t.Parallel()
	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(permissionsBody(t, map[string][]string{"orders": {"id"}})) // user_id "user-1"
	})
	c := newSubTestClient(t, srv.srv.URL)
	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: makeMap(t, "id"),
		UserID:     "someone-else",
	})

	s.tryRefresh(context.Background())

	if got := s.Sub.Reason(); got != "auth_revoked" {
		t.Fatalf("Sub.Reason = %q; want auth_revoked (refresh resolved to another user)", got)
	}
}

func TestSubscriber_Recheck(t *testing.T) {
	t.Parallel()
	tables := func(m map[string][]string) map[string]map[string]struct{} {
		out := map[string]map[string]struct{}{}
		for name, cols := range m {
			out[name] = map[string]struct{}{}
			for _, c := range cols {
				out[name][c] = struct{}{}
			}
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		user   string
		tables map[string][]string
		want   string // drop reason, "" = stream stays open
	}{
		{"same", "user-1", map[string][]string{"orders": {"email", "id"}}, ""},
		{"column_added", "user-1", map[string][]string{"orders": {"id", "email", "name"}}, "grants_changed"},
		{"column_removed", "user-1", map[string][]string{"orders": {"id"}}, "grants_changed"},
		{"column_swapped", "user-1", map[string][]string{"orders": {"id", "name"}}, "grants_changed"},
		{"table_added", "user-1", map[string][]string{"orders": {"id", "email"}, "items": {"id"}}, "grants_changed"},
		{"anchor_table_lost", "user-1", map[string][]string{"items": {"id"}}, "auth_revoked"},
		{"other_user", "user-2", map[string][]string{"orders": {"id", "email"}}, "auth_revoked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newScriptServer(t, func(_ int64, _ http.ResponseWriter, _ *http.Request) {})
			s := newTestSubscriber(t, subscriberTestOpts{
				Client:     newSubTestClient(t, srv.srv.URL),
				InitialMap: makeMap(t, "id", "email"),
			})
			ok := s.Recheck(&Whitelist{UserID: tc.user, Tables: tables(tc.tables)})
			if ok != (tc.want == "") {
				t.Errorf("Recheck = %v; want %v", ok, tc.want == "")
			}
			if got := s.Sub.Reason(); got != tc.want {
				t.Errorf("Reason = %q; want %q", got, tc.want)
			}
		})
	}
}
