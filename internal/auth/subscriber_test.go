package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
)

func permissionsBody(t *testing.T, tables map[string][]string) []byte {
	t.Helper()
	w := struct {
		UserID     string              `json:"user_id"`
		Tables     map[string][]string `json:"tables"`
		TTLSeconds int                 `json:"ttl_seconds"`
	}{
		UserID:     "user-1",
		Tables:     tables,
		TTLSeconds: 60,
	}
	b, err := json.Marshal(w)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

type scriptServer struct {
	t       *testing.T
	srv     *httptest.Server
	calls   atomic.Int64
	mu      sync.Mutex
	handler func(call int64, w http.ResponseWriter, r *http.Request)
}

func newScriptServer(t *testing.T, h func(call int64, w http.ResponseWriter, r *http.Request)) *scriptServer {
	t.Helper()
	s := &scriptServer{t: t, handler: h}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := s.calls.Add(1)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.handler(n, w, r)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func newSubTestClient(t *testing.T, server string) *Client {
	t.Helper()
	mc := metrics.New()
	cfg := Config{
		BackendURL:     server,
		RequestTimeout: 2 * time.Second,
	}
	return New(cfg, Deps{Logger: zerolog.Nop(), Metrics: mc})
}

func newTestRouterSub(t *testing.T) *router.Subscriber {
	t.Helper()
	return router.NewSubscriber(
		router.SubscriberConfig{
			Kind:   router.KindExact,
			Schema: "public",
			Table:  "orders",
			PK:     "42",
		},
		router.SubscriberDeps{Parent: context.Background()},
	)
}

type subscriberTestOpts struct {
	Sub        *router.Subscriber
	Client     *Client
	InitialMap *Whitelist
	UserID     string
	Channel    string
	DefaultTTL time.Duration
	Log        zerolog.Logger
	NowFunc    func() time.Time
	Backoffs   []time.Duration
	Bearer     string
	Forwarded  ForwardedAuth
}

func newTestSubscriber(t *testing.T, opts subscriberTestOpts) *Subscriber {
	t.Helper()
	if opts.Sub == nil {
		opts.Sub = newTestRouterSub(t)
	}
	if opts.Channel == "" {
		opts.Channel = "public.orders:42"
	}
	if opts.UserID == "" {
		opts.UserID = "user-1"
	}
	if opts.DefaultTTL == 0 {
		opts.DefaultTTL = 60 * time.Second
	}
	if opts.Bearer == "" && opts.Forwarded.Empty() {
		opts.Bearer = "test-token"
	}
	return NewSubscriber(
		SubscriberConfig{
			InitialMap: opts.InitialMap,
			UserID:     opts.UserID,
			Channel:    opts.Channel,
			DefaultTTL: opts.DefaultTTL,
			Backoffs:   opts.Backoffs,
			Bearer:     opts.Bearer,
			Forwarded:  opts.Forwarded,
		},
		SubscriberDeps{
			Sub:     opts.Sub,
			Client:  opts.Client,
			Logger:  opts.Log,
			NowFunc: opts.NowFunc,
		},
	)
}

func makeMap(t *testing.T, cols ...string) *Whitelist {
	t.Helper()
	colSet := map[string]struct{}{}
	for _, c := range cols {
		colSet[c] = struct{}{}
	}
	return &Whitelist{
		UserID: "user-1",
		Tables: map[string]map[string]struct{}{
			"orders": colSet,
		},
		TTLSeconds: 60,
	}
}

func TestSubscriber_NewInstallsInitialMap(t *testing.T) {
	t.Parallel()

	initial := makeMap(t, "id", "name")
	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(permissionsBody(t, map[string][]string{"orders": {"id", "name"}}))
	})
	c := newSubTestClient(t, srv.srv.URL)

	now := time.Unix(1700000000, 0)
	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: initial,
		NowFunc:    func() time.Time { return now },
	})

	if s.grant != initial {
		t.Fatalf("grant: got %v; want %v", s.grant, initial)
	}
	if got := s.LastRefresh(); !got.Equal(now) {
		t.Fatalf("LastRefresh: got %v; want %v", got, now)
	}
}

func TestSubscriber_RefreshTick_401_DropsAuthRevoked(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(call int64, w http.ResponseWriter, _ *http.Request) {

		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"revoked"}`))
		_ = call
	})
	c := newSubTestClient(t, srv.srv.URL)

	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: makeMap(t, "id", "name"),
	})

	s.tryRefresh(context.Background())

	if reason := s.Sub.Reason(); reason != "auth_revoked" {
		t.Fatalf("Sub.Reason: got %q; want %q", reason, "auth_revoked")
	}
	select {
	case <-s.Sub.Done():
	default:
		t.Fatalf("Sub.Done() did not fire after auth_revoked")
	}
}

func TestSubscriber_RefreshSuccess_LostTableWhitelistDropsAuthRevoked(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(permissionsBody(t, map[string][]string{
			"invoices": {"id", "name"},
		}))
	})
	c := newSubTestClient(t, srv.srv.URL)

	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: makeMap(t, "id", "name"),
	})

	s.tryRefresh(context.Background())

	if reason := s.Sub.Reason(); reason != "auth_revoked" {
		t.Fatalf("Sub.Reason: got %q; want %q", reason, "auth_revoked")
	}
	select {
	case <-s.Sub.Done():
	default:
		t.Fatalf("Sub.Done() did not fire after auth_revoked")
	}
}

func TestSubscriber_RefreshTick_5xxRetriesThenDropsUnavailable(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	c := newSubTestClient(t, srv.srv.URL)

	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: makeMap(t, "id", "name"),
		Backoffs:   []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond},
	})

	s.tryRefresh(context.Background())

	if got := srv.calls.Load(); got != 4 {
		t.Fatalf("server hits: got %d; want 4", got)
	}
	if reason := s.Sub.Reason(); reason != "auth_unavailable" {
		t.Fatalf("Sub.Reason: got %q; want %q", reason, "auth_unavailable")
	}
}

func TestSubscriber_InitialRefreshJitterDistribution(t *testing.T) {
	t.Parallel()

	const N = 100
	const ttl = 60 * time.Second
	const halfTTL = ttl / 2

	var sum time.Duration
	var minDelay, maxDelay time.Duration
	minDelay = halfTTL
	maxDelay = 0
	for i := 0; i < N; i++ {
		d := initialJitterFunc(ttl)
		if d < 0 || d >= halfTTL {
			t.Fatalf("jitter %v out of [0, %v)", d, halfTTL)
		}
		sum += d
		if d < minDelay {
			minDelay = d
		}
		if d > maxDelay {
			maxDelay = d
		}
	}
	mean := sum / N

	if mean < 10*time.Second || mean > 20*time.Second {
		t.Fatalf("jitter mean %v out of [10s, 20s] (n=%d, max=%v, min=%v)",
			mean, N, maxDelay, minDelay)
	}
}

func TestSubscriber_RefreshLoop_TickRechecks(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(permissionsBody(t, map[string][]string{"orders": {"id"}}))
	})
	c := newSubTestClient(t, srv.srv.URL)

	initial := makeMap(t, "id")
	initial.TTLSeconds = 0
	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: initial,
		DefaultTTL: 20 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.RefreshLoop(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for srv.calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done

	if got := srv.calls.Load(); got < 2 {
		t.Fatalf("auth calls = %d; want at least 2", got)
	}
	if got := s.Sub.Reason(); got != "" {
		t.Fatalf("Sub.Reason = %q; want alive", got)
	}
}

func TestSubscriber_RefreshLoop_ExitsOnSubDrop(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(permissionsBody(t, map[string][]string{"orders": {"id"}}))
	})
	c := newSubTestClient(t, srv.srv.URL)

	initial := makeMap(t, "id")
	initial.TTLSeconds = 0
	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: initial,
		DefaultTTL: 500 * time.Millisecond,
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.RefreshLoop(context.Background())
	}()

	time.Sleep(10 * time.Millisecond)
	s.Sub.Drop("test_drop")
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("RefreshLoop did not exit on Sub.Done()")
	}
}

func TestSubscriber_RefreshLoop_ZeroTTLExitsCleanly(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newSubTestClient(t, srv.srv.URL)

	m := &Whitelist{
		UserID:     "user-1",
		Tables:     map[string]map[string]struct{}{"orders": {"id": struct{}{}}},
		TTLSeconds: 0,
	}

	rsub := newTestRouterSub(t)
	s := NewSubscriber(
		SubscriberConfig{
			InitialMap: m,
			Channel:    "public.orders:42",
			UserID:     "user-1",
			DefaultTTL: 0,
		},
		SubscriberDeps{
			Sub:    rsub,
			Client: c,
		},
	)

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.RefreshLoop(context.Background())
	}()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("RefreshLoop did not exit on zero TTL")
	}
}

func TestSubscriber_TryRefresh_UnknownErrorDropsUnavailable(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not-json"))
	})
	c := newSubTestClient(t, srv.srv.URL)

	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: makeMap(t, "id"),
		Backoffs:   []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond},
	})

	s.tryRefresh(context.Background())
	if reason := s.Sub.Reason(); reason != "auth_unavailable" {
		t.Fatalf("Sub.Reason: got %q; want %q", reason, "auth_unavailable")
	}
}

func TestSubscriber_DefaultTTLZeroIgnoresInitialMapTTL(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	c := newSubTestClient(t, srv.srv.URL)

	initial := makeMap(t, "id")
	initial.TTLSeconds = 60

	s := NewSubscriber(
		SubscriberConfig{
			InitialMap: initial,
			UserID:     "user-1",
			Channel:    "public.orders:42",
			DefaultTTL: 0,
		},
		SubscriberDeps{
			Sub:    newTestRouterSub(t),
			Client: c,
		},
	)

	if s.ttl != 0 {
		t.Fatalf("ttl: got %s; want 0 (feature gated by walera config)", s.ttl)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.RefreshLoop(context.Background())
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("RefreshLoop did not exit when DefaultTTL=0 and InitialMap.TTLSeconds>0")
	}
}

func TestSubscriber_LogRefreshError_SilentWhenTTLDisabled(t *testing.T) {
	t.Parallel()

	var buf threadSafeBuf
	logger := zerolog.New(&buf)

	s := &Subscriber{
		Sub: newTestRouterSub(t),
		log: logger,
		ttl: 0,
	}
	s.logRefreshError(&ErrUnavailable{Cause: context.DeadlineExceeded}, 0)

	if buf.Len() != 0 {
		t.Fatalf("log output with ttl=0: got %q; want empty", buf.String())
	}
}

func TestSubscriber_LogRefreshError_IncludesDocsURL(t *testing.T) {
	t.Parallel()

	var buf threadSafeBuf
	logger := zerolog.New(&buf)

	s := &Subscriber{
		Sub:    newTestRouterSub(t),
		log:    logger,
		ttl:    60 * time.Second,
		userID: "user-1",
	}
	s.logRefreshError(&ErrUnavailable{Cause: context.DeadlineExceeded}, 2)

	line := buf.String()
	if line == "" {
		t.Fatal("expected log line; got empty buffer")
	}
	if !contains(line, DocsURL) {
		t.Errorf("log missing docs URL %q: %s", DocsURL, line)
	}
	if !contains(line, `"result":"unavailable"`) {
		t.Errorf("log missing result label: %s", line)
	}
	if !contains(line, `"attempt":2`) {
		t.Errorf("log missing attempt counter: %s", line)
	}
}

type threadSafeBuf struct {
	mu  sync.Mutex
	buf []byte
}

func (b *threadSafeBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *threadSafeBuf) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.buf)
}

func (b *threadSafeBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

func contains(haystack, needle string) bool {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

// Refresh failures are only visible in the warn log, labelled by result.
func TestSubscriber_TryRefresh_LogsFailureResult(t *testing.T) {
	t.Parallel()

	srv := newScriptServer(t, func(call int64, w http.ResponseWriter, _ *http.Request) {
		switch call {
		case 1:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(permissionsBody(t, map[string][]string{"orders": {"id"}}))
		case 2:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"revoked"}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	c := newSubTestClient(t, srv.srv.URL)

	refresh := func(backoffs []time.Duration) string {
		var buf threadSafeBuf
		s := newTestSubscriber(t, subscriberTestOpts{
			Client:     c,
			InitialMap: makeMap(t, "id"),
			Backoffs:   backoffs,
			Log:        zerolog.New(&buf),
		})
		s.tryRefresh(context.Background())
		return buf.String()
	}

	if log := refresh(nil); log != "" {
		t.Errorf("log after 200 = %q; want nothing", log)
	}
	if got := strings.Count(refresh(nil), `"result":"unauthorized"`); got != 1 {
		t.Errorf("unauthorized warnings after 401 = %d; want 1", got)
	}
	ms := []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	if got := strings.Count(refresh(ms), `"result":"unavailable"`); got != 4 {
		t.Errorf("unavailable warnings after 4x5xx = %d; want 4", got)
	}
}

// A refresh cut short by the client disconnecting is silent: no warn log, no
// drop.
func TestSubscriber_TryRefresh_CancelledContextIsSilent(t *testing.T) {
	t.Parallel()
	srv := newScriptServer(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(permissionsBody(t, map[string][]string{"orders": {"id"}}))
	})
	c := newSubTestClient(t, srv.srv.URL)
	var buf threadSafeBuf
	s := newTestSubscriber(t, subscriberTestOpts{
		Client:     c,
		InitialMap: makeMap(t, "id"),
		Log:        zerolog.New(&buf),
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.tryRefresh(ctx)

	if buf.Len() != 0 {
		t.Errorf("log = %q; want nothing for a cancelled refresh", buf.String())
	}
	select {
	case <-s.Sub.Done():
		t.Errorf("subscriber dropped with %q; want untouched", s.Sub.Reason())
	default:
	}
}
