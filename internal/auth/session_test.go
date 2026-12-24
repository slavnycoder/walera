package auth

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/router"
)

const sessionBody = `{"user_id":"user-1","tables":{"orders":["id","email"]}}`

// newTestSession opens a stream of orders with the grant in sessionBody. log may be nil.
func newTestSession(t *testing.T, ttlSeconds int, log io.Writer, backend roundTripFunc) *Session {
	t.Helper()
	grant, err := ParseWhitelist([]byte(sessionBody))
	if err != nil {
		t.Fatal(err)
	}
	grant.TTLSeconds = ttlSeconds
	return NewSession(SessionConfig{
		InitialMap: grant,
		Channel:    "orders:42",
		DefaultTTL: time.Minute,
	}, SessionDeps{
		Sub:    router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact, Table: "orders", PK: "42"}),
		Client: newFakeClient(Defaults(), backend),
		Logger: zerolog.New(log), // discards if log is nil
	})
}

func TestNewSession_PanicsOnNilDeps(t *testing.T) {
	t.Parallel()
	assertPanicsWithValue(t, "auth.NewSession: Deps.Sub is required",
		func() { NewSession(SessionConfig{}, SessionDeps{Client: &Client{}}) })
	assertPanicsWithValue(t, "auth.NewSession: Deps.Client is required",
		func() { NewSession(SessionConfig{}, SessionDeps{Sub: &router.Subscriber{}}) })
}

func TestSession_Recheck(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		body string
		want string // drop reason, "" = stream stays open
	}{
		{"same", `{"user_id":"user-1","tables":{"orders":["email","id"]}}`, ""},
		{"snapshot_ignored", `{"user_id":"user-1","tables":{"orders":["id","email"]},"initial_data":{"id":1}}`, ""},
		{"expires_at_ignored", fmt.Sprintf(`{"user_id":"user-1","tables":{"orders":["id","email"]},"expires_at":%d}`, time.Now().Unix()-60), ""},
		{"column_added", `{"user_id":"user-1","tables":{"orders":["id","email","name"]}}`, "grants_changed"},
		{"column_removed", `{"user_id":"user-1","tables":{"orders":["id"]}}`, "grants_changed"},
		{"column_swapped", `{"user_id":"user-1","tables":{"orders":["id","name"]}}`, "grants_changed"},
		{"table_added", `{"user_id":"user-1","tables":{"orders":["id","email"],"items":["id"]}}`, "grants_changed"},
		{"anchor_table_lost", `{"user_id":"user-1","tables":{"items":["id"]}}`, "auth_revoked"},
		{"other_user", `{"user_id":"user-2","tables":{"orders":["id","email"]}}`, "auth_revoked"},
		{"other_user_and_columns", `{"user_id":"user-2","tables":{"orders":["id"]}}`, "auth_revoked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var log bytes.Buffer
			s := newTestSession(t, 0, &log, func(*http.Request) (*http.Response, error) { return answer(200, tc.body), nil })
			s.tryRefresh(t.Context())
			if got := s.deps.Sub.Reason(); got != tc.want {
				t.Errorf("Reason = %q; want %q", got, tc.want)
			}
			if log.Len() != 0 {
				t.Errorf("log = %s; want nothing after an answer", log.String())
			}
			fresh, err := ParseWhitelist([]byte(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if ok := s.Recheck(fresh); ok != (tc.want == "") {
				t.Errorf("Recheck = %v; want %v", ok, tc.want == "")
			}
		})
	}
}

func TestSession_RefusalIsNotRetried(t *testing.T) {
	t.Parallel()
	for status, result := range map[int]string{401: "unauthorized", 403: "forbidden", 404: "not_found"} {
		t.Run(result, func(t *testing.T) {
			t.Parallel()
			calls := 0
			var log bytes.Buffer
			s := newTestSession(t, 0, &log, func(*http.Request) (*http.Response, error) {
				calls++
				return answer(status, "secret"), nil
			})
			s.tryRefresh(t.Context())
			if got := s.deps.Sub.Reason(); got != "auth_revoked" || calls != 1 {
				t.Errorf("Reason = %q after %d calls; want auth_revoked after 1", got, calls)
			}
			want := fmt.Sprintf(`{"level":"warn","error":"auth: %s","subscriber_id":"%s","user_id":"user-1","result":"%s","attempt":0,"docs":"%s","message":"auth permission refresh failed"}`+"\n",
				strings.ReplaceAll(result, "_", " "), s.deps.Sub.ID, result, docsURL)
			if log.String() != want {
				t.Errorf("log = %s; want %s", log.String(), want)
			}
		})
	}
}

// An auth outage must not extend a live grant past the TTL, jitter and backoffs.
func TestSession_OutageDropsStream(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var calls []time.Time
		var log bytes.Buffer
		s := newTestSession(t, 0, &log, func(*http.Request) (*http.Response, error) {
			calls = append(calls, time.Now())
			return answer(503, ""), nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		go s.RefreshLoop(ctx)
		<-s.deps.Sub.Done()

		if got := s.deps.Sub.Reason(); got != "auth_unavailable" {
			t.Errorf("Reason = %q; want auth_unavailable", got)
		}
		if len(calls) != 4 || time.Since(calls[0]) != 13*time.Second {
			t.Errorf("calls = %v; want 4 within 13s", calls)
		}
		if d := time.Since(start); d > 90*time.Second+13*time.Second {
			t.Errorf("dropped after %v; want at most 1.5 TTL and the backoffs", d)
		}
		for attempt := range 4 {
			if !strings.Contains(log.String(), fmt.Sprintf(`"result":"unavailable","attempt":%d,`, attempt)) {
				t.Errorf("no warning for attempt %d: %s", attempt, log.String())
			}
		}
	})
}

func TestSession_RefreshLoop(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		ttlSeconds int
		want       time.Duration
	}{
		{"default_ttl", 0, time.Minute},
		{"negative_ttl", -5, time.Minute},
		{"backend_ttl", 10, 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				calls := make(chan time.Time)
				failed := false
				s := newTestSession(t, tc.ttlSeconds, nil, func(*http.Request) (*http.Response, error) {
					if !failed {
						failed = true
						return answer(503, ""), nil // one failure does not end the stream
					}
					calls <- time.Now()
					return answer(200, sessionBody), nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel() // synctest reports a deadlock if the loop does not end
				start := time.Now()
				go s.RefreshLoop(ctx)

				first := (<-calls).Add(-refreshBackoffs[0])
				if d := first.Sub(start); d < tc.want || d >= tc.want*3/2 {
					t.Errorf("first refresh after %v; want [%v, %v)", d, tc.want, tc.want*3/2)
				}
				if d := (<-calls).Sub(first); d != tc.want {
					t.Errorf("second refresh %v later; want %v", d, tc.want)
				}
				if got := s.deps.Sub.Reason(); got != "" {
					t.Errorf("Reason = %q; want the stream alive", got)
				}
			})
		})
	}
}

// The end comes on time even while a re-check waits for its retries.
func TestSession_ExpiresAt(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		in     time.Duration
		status int
		want   time.Duration // when the stream ends
	}{
		"in time":        {10 * time.Minute, 200, 10 * time.Minute},
		"during retries": {5 * time.Second, 503, 5 * time.Second}, // the attempts take from 1 s to 14 s
		"already past":   {-time.Minute, 200, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s := newTestSession(t, 1, nil, func(*http.Request) (*http.Response, error) {
					return answer(tc.status, sessionBody), nil
				})
				s.cfg.InitialMap.ExpiresAt = time.Now().Add(tc.in).Unix()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				start := time.Now()
				go s.RefreshLoop(ctx)
				<-s.deps.Sub.Done()
				if got := s.deps.Sub.Reason(); got != "auth_revoked" || time.Since(start) != tc.want {
					t.Errorf("Reason = %q after %v; want auth_revoked after %v", got, time.Since(start), tc.want)
				}
			})
		})
	}
}

// After a suspend the wall clock is past the end while the timer still waits.
// The clocks of a synctest bubble cannot part, so the end moves instead.
func TestSession_ExpiresAtAfterSuspend(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var s *Session
		calls := 0
		s = newTestSession(t, 1, nil, func(*http.Request) (*http.Response, error) {
			calls++
			s.cfg.InitialMap.ExpiresAt = time.Now().Unix() // on the loop's goroutine
			return answer(200, sessionBody), nil
		})
		s.cfg.InitialMap.ExpiresAt = time.Now().Add(time.Hour).Unix()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go s.RefreshLoop(ctx)
		<-s.deps.Sub.Done()
		if got := s.deps.Sub.Reason(); got != "auth_revoked" || calls != 1 {
			t.Errorf("Reason = %q after %d re-checks; want auth_revoked after 1", got, calls)
		}
	})
}

// Milliseconds, a timestamp or an overflow must not switch the re-checks off.
func TestSession_TTLCap(t *testing.T) {
	t.Parallel()
	for seconds, want := range map[int]time.Duration{
		3599: 3599 * time.Second, 3600: time.Hour, 3601: time.Hour,
		60_000: time.Hour, 1_766_500_000: time.Hour, 2e10: time.Hour, math.MaxInt: time.Hour,
	} {
		if got := newTestSession(t, seconds, nil, nil).ttl; got != want {
			t.Errorf("ttl_seconds %d: ttl = %v; want %v", seconds, got, want)
		}
	}
}

// Streams opened together, as after a deploy, must not refresh together.
func TestSession_JitterSpreadsRefreshes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const streams = 20
		calls := make(chan time.Time, streams)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		for range streams {
			s := newTestSession(t, 0, nil, func(*http.Request) (*http.Response, error) {
				calls <- time.Now()
				return answer(200, sessionBody), nil
			})
			go s.RefreshLoop(ctx)
		}
		first := <-calls
		var last time.Time
		for range streams - 1 {
			last = <-calls
		}
		if d := last.Sub(first); d < 5*time.Second {
			t.Errorf("%d first refreshes within %v; want them spread over half the TTL", streams, d)
		}
	})
}

func TestSession_RefreshAsksByUser(t *testing.T) {
	t.Parallel()
	ids := map[string]bool{}
	s := newTestSession(t, 0, nil, func(r *http.Request) (*http.Response, error) {
		if body, _ := io.ReadAll(r.Body); string(body) != `{"channel":"orders:42","user_id":"user-1"}` {
			t.Errorf("body = %s; want the stream's channel and user", body)
		}
		ids[r.Header.Get("X-Request-ID")] = true
		return answer(200, sessionBody), nil
	})
	s.tryRefresh(t.Context())
	s.tryRefresh(t.Context())
	if len(ids) != 2 || ids[""] {
		t.Errorf("request IDs = %v; want a new one for each refresh", ids)
	}
	if got := s.deps.Sub.Reason(); got != "" {
		t.Errorf("Reason = %q; want the stream alive", got)
	}
}

// A refresh cut short by the client disconnecting is silent: no log, no drop.
func TestSession_ClientLeftDuringRefresh(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	var log bytes.Buffer
	s := newTestSession(t, 0, &log, func(r *http.Request) (*http.Response, error) {
		cancel()
		return nil, r.Context().Err()
	})
	s.tryRefresh(ctx)
	if got := s.deps.Sub.Reason(); got != "" || log.Len() != 0 {
		t.Errorf("Reason = %q, log = %q; want neither", got, log.String())
	}
}
