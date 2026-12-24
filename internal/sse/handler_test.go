package sse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
	"weak"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
)

type fakeBroadcaster struct {
	mu   sync.Mutex
	subs []*router.Subscriber
}

func (f *fakeBroadcaster) Register(sub *router.Subscriber) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs = append(f.subs, sub)
}

func (f *fakeBroadcaster) Deregister(*router.Subscriber) {}

func (f *fakeBroadcaster) registered() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.subs)
}

// fakeAuthBackend grants users(id, name) to u1 until SetResp.
type fakeAuthBackend struct {
	srv    *httptest.Server
	hits   atomic.Int64
	mu     sync.Mutex
	respFn http.HandlerFunc
}

func newFakeAuthBackend(t *testing.T) *fakeAuthBackend {
	t.Helper()
	b := &fakeAuthBackend{respFn: func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(permMapJSON("u1", map[string][]string{"users": {"id", "name"}}, 60))
	}}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.hits.Add(1)
		b.mu.Lock()
		fn := b.respFn
		b.mu.Unlock()
		fn(w, r)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *fakeAuthBackend) SetResp(fn http.HandlerFunc) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.respFn = fn
}

func permMapJSON(userID string, tables map[string][]string, ttl int) []byte {
	out, _ := json.Marshal(map[string]any{"user_id": userID, "tables": tables, "ttl_seconds": ttl})
	return out
}

type testHandlerKit struct {
	h       *Handler
	bc      *fakeBroadcaster
	backend *fakeAuthBackend
	limits  *limits.Limits
}

const testOrigin = "https://app.example"

func newTestHandler(t *testing.T, lcfg *limits.Config) *testHandlerKit {
	t.Helper()
	backend := newFakeAuthBackend(t)
	bc := &fakeBroadcaster{}
	logger := zerolog.Nop()
	m := metrics.New()
	if lcfg == nil {
		lcfg = testLimits(1024, 10)
	}
	lim := limits.New(*lcfg, limits.Deps{Logger: logger})
	h := NewHandler(Config{
		CORSOrigins:       []string{testOrigin},
		HeartbeatInterval: 200 * time.Millisecond,
		WriteTimeout:      5 * time.Second,
		ExactBuffer:       16,
		WildcardBuffer:    32,
		DefaultTTL:        time.Minute,
	}, Deps{
		Broadcaster: bc,
		WAL:         &stubWAL{},
		Auth: auth.New(auth.Config{
			BackendURL:       backend.srv.URL,
			OpenTimeout:      2 * time.Second,
			RequestTimeout:   2 * time.Second,
			ForwardedCookies: []string{"session"},
			ForwardedHeaders: []string{"X-Api-Key"},
		}, auth.Deps{Logger: logger, Metrics: m}),
		Limits:  lim,
		Logger:  logger,
		Metrics: m,
	})
	return &testHandlerKit{h: h, bc: bc, backend: backend, limits: lim}
}

func testLimits(global, perUser int) *limits.Config {
	return &limits.Config{GlobalConcurrent: global, PerUserConcurrentMax: perUser, OpeningMax: 10, OpenWait: time.Second, OpeningGlobalMax: 100}
}

func newTestServer(t *testing.T, h *Handler) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	h.Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func validRequest(t *testing.T, url string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer valid")
	return req
}

// serve is for requests that get no stream; it shows the exact headers.
func serve(h *Handler, r *http.Request) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	h.Routes(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	return w
}

// commonHeaders are on every response to a request from an allowed origin.
func commonHeaders(origin string) http.Header {
	return http.Header{
		"Vary":                             {"Origin"},
		"X-Content-Type-Options":           {"nosniff"},
		"Cache-Control":                    {"no-store"},
		"Access-Control-Allow-Origin":      {origin},
		"Access-Control-Allow-Credentials": {"true"},
		"Timing-Allow-Origin":              {origin},
	}
}

func TestHandler_OpensStream(t *testing.T) {
	t.Parallel()
	longTable, longPK := strings.Repeat("x", 64), strings.Repeat("k", 256)
	for _, tc := range []struct {
		name, path string
		want       router.SubscriberConfig
		buffer     int
		channel    string
	}{
		{"row", "users/42", router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42", StartLSN: 0x200}, 16, "users:42"},
		{"all_rows", "users/all", router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: "users", StartLSN: 0x200}, 32, "users:all"},
		{"all_rows_escaped", "users/a%6Cl", router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: "users", StartLSN: 0x200}, 32, "users:all"},
		{"longest_names", longTable + "/" + longPK, router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: longTable, PK: longPK, StartLSN: 0x200}, 16, longTable + ":" + longPK},
		{"row_since", "users/42?since_lsn=16/B374D848", router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42", StartLSN: 0x16B374D848}, 16, "users:42"},
		{"all_rows_since", "users/all?since_lsn=0/300", router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: "users", StartLSN: 0x300}, 32, "users:all"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, testLimits(1, 1))
			kit.backend.SetResp(func(w http.ResponseWriter, r *http.Request) {
				if body, _ := io.ReadAll(r.Body); !strings.Contains(string(body), `"channel":"`+tc.channel+`"`) {
					t.Errorf("asked the backend %s; want the channel %s", body, tc.channel)
				}
				_, _ = w.Write(permMapJSON("u1", map[string][]string{tc.want.Table: {"id"}}, 60))
			})
			stub := &stubWAL{}
			stub.lsn.Store(0x200)
			kit.h.deps.WAL = stub
			srv := newTestServer(t, kit.h)
			req := validRequest(t, srv.URL+"/sse/v1/"+tc.path)
			req.Header.Set("Origin", testOrigin)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()

			wantHeader := commonHeaders(testOrigin)
			wantHeader.Set("Content-Type", "text/event-stream")
			wantHeader.Set("X-Accel-Buffering", "no")
			resp.Header.Del("Date")
			if resp.StatusCode != http.StatusOK || !reflect.DeepEqual(resp.Header, wantHeader) {
				t.Errorf("got %d, %v\nwant 200, %v", resp.StatusCode, resp.Header, wantHeader)
			}
			if len(resp.TransferEncoding) != 0 {
				t.Errorf("Transfer-Encoding = %v; want the frames as they are", resp.TransferEncoding)
			}

			sub := kit.bc.waitSubs(t, 1)[0]
			got := sub.SubscriberConfig
			got.Send = nil
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("subscriber = %+v; want %+v", got, tc.want)
			}
			if queue, _ := kit.h.newQueue(sub.Kind); cap(queue) != tc.buffer {
				t.Errorf("queue holds %d frames; want %d", cap(queue), tc.buffer)
			}
			sub.Drop("test")
			body, err := io.ReadAll(resp.Body)
			if err != nil || !strings.HasPrefix(string(body), testPrelude) || !strings.HasSuffix(string(body), string(errorFrame("test"))) {
				t.Errorf("body = %q, %v; want the prelude first and the reason last", body, err)
			}
			// The body ends when the handler has returned.
			if !kit.limits.AcquireGlobal() || !kit.limits.AcquirePerUser("u1") {
				t.Error("the ended stream still counts against the limits")
			}
		})
	}
}

// Every response that is not a stream, headers and body in full.
func TestHandler_Refuses(t *testing.T) {
	t.Parallel()
	const badChannel, badID = `{"error":"invalid_channel"}` + "\n", `{"error":"invalid_request_id"}` + "\n"
	answer := func(status int, body string) func(*testHandlerKit) {
		return func(kit *testHandlerKit) {
			kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, body)
			})
		}
	}
	for _, tc := range []struct {
		name       string
		path       string // users/42 if empty
		header     http.Header
		before     func(*testHandlerKit)
		status     int
		json       bool
		retryAfter string
		body       string
		calls      int64 // to the auth backend
	}{
		{name: "table_upper_case", path: "USERS/42", status: 400, json: true, body: badChannel},
		{name: "table_too_long", path: strings.Repeat("x", 65) + "/42", status: 400, json: true, body: badChannel},
		{name: "table_of_all_rows", path: "USERS/all", status: 400, json: true, body: badChannel},
		{name: "pk_too_long", path: "users/" + strings.Repeat("x", 257), status: 400, json: true, body: badChannel},
		{name: "since_lsn", path: "users/42?since_lsn=garbage", status: 400, json: true, body: `{"error":"invalid_since_lsn"}` + "\n"},
		{name: "since_lsn_of_all_rows", path: "users/all?since_lsn=garbage", status: 400, json: true, body: `{"error":"invalid_since_lsn"}` + "\n"},
		{name: "request_id_too_long", header: http.Header{"X-Request-Id": {strings.Repeat("A", 129)}}, status: 400, json: true, body: badID},
		{name: "request_id_spaces", header: http.Header{"X-Request-Id": {"has spaces"}}, status: 400, json: true, body: badID},
		{name: "request_id_quote", header: http.Header{"X-Request-Id": {`"; alert(1); //`}}, status: 400, json: true, body: badID},
		{name: "request_id_newline", header: http.Header{"X-Request-Id": {"id\n"}}, status: 400, json: true, body: badID},
		{name: "request_id_not_ascii", header: http.Header{"X-Request-Id": {"idé"}}, status: 400, json: true, body: badID},
		{name: "no_credentials", header: http.Header{"Authorization": nil}, status: 401},
		{name: "no_slot", before: func(kit *testHandlerKit) {
			stub := &stubWAL{}
			stub.down.Store(true)
			kit.h.deps.WAL = stub
		}, status: 503, retryAfter: "5"},
		{name: "global_limit", before: func(kit *testHandlerKit) { kit.limits.AcquireGlobal() }, status: 503, retryAfter: "5"},
		{name: "opening_limit", before: func(kit *testHandlerKit) {
			kit.limits.AcquireOpening(context.Background(), credentials{bearer: "valid"}.limitKey())
		}, status: 429},
		{name: "user_limit", before: func(kit *testHandlerKit) { kit.limits.AcquirePerUser("u1") }, status: 429, calls: 1},
		{name: "backend_401", before: answer(401, "revoked"), status: 401, json: true, body: "revoked", calls: 1},
		{name: "backend_403", before: answer(403, `{"reason":"no"}`), status: 403, json: true, body: `{"reason":"no"}`, calls: 1},
		{name: "backend_404", before: answer(404, ""), status: 404, json: true, calls: 1},
		{name: "backend_502", before: answer(502, "down"), status: 503, retryAfter: "5", calls: 1},
		{name: "other_table_granted", before: answer(200, `{"user_id":"u1","tables":{"orders":["id"]}}`),
			status: 403, json: true, body: `{"reason":"not_allowed"}` + "\n", calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, testLimits(1, 1))
			if tc.before != nil {
				tc.before(kit)
			}
			if tc.path == "" {
				tc.path = "users/42"
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second) // or a stream opened by mistake never ends
			defer cancel()
			r := validRequest(t, "/sse/v1/"+tc.path).WithContext(ctx)
			r.Header.Set("Origin", testOrigin)
			maps.Copy(r.Header, tc.header)
			w := serve(kit.h, r)

			wantHeader := commonHeaders(testOrigin)
			if tc.json {
				wantHeader.Set("Content-Type", "application/json")
			}
			if tc.retryAfter != "" {
				wantHeader.Set("Retry-After", tc.retryAfter)
			}
			if w.Code != tc.status || w.Body.String() != tc.body || !reflect.DeepEqual(w.Header(), wantHeader) {
				t.Errorf("got %d, %q, %v\nwant %d, %q, %v", w.Code, w.Body, w.Header(), tc.status, tc.body, wantHeader)
			}
			if got := kit.backend.hits.Load(); got != tc.calls {
				t.Errorf("backend calls = %d; want %d", got, tc.calls)
			}
			if n := kit.bc.registered(); tc.calls == 0 && n != 0 {
				t.Errorf("%d subscribers registered; want none", n)
			}
			if tc.calls > 0 {
				if _, ok := kit.limits.AcquireOpening(ctx, credentials{bearer: "valid"}.limitKey()); !ok {
					t.Error("the refused request still holds its opening slot")
				}
			}
		})
	}
}

func TestStream_HeartbeatFollowsPrelude(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	if body, want := readUntilContains(t, resp.Body, ":\n\n"), testPrelude+":\n\n"; !strings.HasPrefix(body, want) {
		t.Errorf("body = %q; want %q first", body, want)
	}
	kit.bc.waitSubs(t, 1)[0].Drop("test")
}

// Only the opening carries the client's credentials. The backend sends no TTL,
// so the configured one applies.
func TestHandshake_AuthRevokedMidStream(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	kit.h.cfg.DefaultTTL = 50 * time.Millisecond
	kit.backend.SetResp(func(w http.ResponseWriter, r *http.Request) {
		n := kit.backend.hits.Load()
		for name, want := range map[string]string{"Authorization": "Bearer valid", "Cookie": "session=s1", "X-Api-Key": "k1"} {
			if n > 1 {
				want = ""
			}
			if got := r.Header.Get(name); got != want {
				t.Errorf("backend call %d: %s = %q; want %q", n, name, got, want)
			}
		}
		if n > 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write(permMapJSON("u1", map[string][]string{"users": {"id", "name"}}, 0))
	})
	srv := newTestServer(t, kit.h)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req := validRequest(t, srv.URL+"/sse/v1/users/42").WithContext(ctx)
	req.AddCookie(&http.Cookie{Name: "session", Value: "s1"})
	req.Header.Set("X-Api-Key", "k1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	readUntilContains(t, resp.Body, string(errorFrame("auth_revoked")))
}

func TestHandshake_ExpiresAtEndsStream(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"user_id":"u1","tables":{"users":["id"]},"expires_at":%d}`, time.Now().Unix()-60)
	})
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	readUntilContains(t, resp.Body, string(errorFrame("auth_revoked")))
}

func TestHandshake_RequestID(t *testing.T) {
	t.Parallel()
	for _, given := range []string{"abc.123-DEF_xyz", strings.Repeat("A", 128), ""} {
		t.Run("id="+given, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil)
			got := make(chan string, 1)
			kit.backend.SetResp(func(w http.ResponseWriter, r *http.Request) {
				got <- r.Header.Get("X-Request-ID")
				w.WriteHeader(http.StatusForbidden)
			})
			r := validRequest(t, "/sse/v1/users/42")
			r.Header.Set("X-Request-ID", given)
			serve(kit.h, r)
			close(got) // empty if the backend was not asked
			if id := <-got; id == "" || given != "" && id != given {
				t.Errorf("the backend saw X-Request-ID %q; want %q, or a generated one instead of none", id, given)
			}
		})
	}
}

func TestClientIP_IsPeerAddressAndIgnoresXFF(t *testing.T) {
	t.Parallel()
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/1", nil)
	r.RemoteAddr = "203.0.113.7:51234"
	r.Header.Set("X-Forwarded-For", "198.51.100.1")
	if got := clientIP(r); got != "203.0.113.7" {
		t.Fatalf("clientIP = %q; want 203.0.113.7", got)
	}
}

// The request lives as long as the stream and must not keep the credentials,
// even when it is rejected.
func TestReadCredentials_ScrubsRequest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, requestID string
		ok              bool
	}{
		{"accepted", "", true},
		{"bad_request_id", "bad id with spaces", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil)
			r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil)
			r.Header.Set("Authorization", "Bearer valid")
			r.AddCookie(&http.Cookie{Name: "session", Value: "sess-abc"})
			r.Header.Set("X-Api-Key", "key-123")
			r.Header.Set("X-Request-ID", tc.requestID)
			cr, ok := kit.h.readCredentials(httptest.NewRecorder(), r)
			if ok != tc.ok {
				t.Fatalf("readCredentials = %v; want %v", ok, tc.ok)
			}
			for _, name := range []string{"Authorization", "Cookie", "X-Api-Key"} {
				if v := r.Header.Get(name); v != "" {
					t.Errorf("request %s = %q; want scrubbed", name, v)
				}
			}
			if ok && (cr.bearer != "valid" || cr.fwd.Headers.Get("X-Api-Key") != "key-123" || len(cr.fwd.Cookies) != 1) {
				t.Errorf("credentials lost: bearer=%q fwd=%+v", cr.bearer, cr.fwd)
			}
			if got := kit.backend.hits.Load(); got != 0 {
				t.Errorf("backend hits = %d; want 0", got)
			}
		})
	}
}

// Proves only that the header strings are released: net/http still has the raw
// request in the connection's buffers (docs/architecture.md, "Security decisions").
func TestHandshake_OpenStreamKeepsNoCredentials(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	mux := http.NewServeMux()
	kit.h.Routes(mux)
	names := []string{"Authorization", "Cookie", "X-Api-Key"}
	values := make(chan weak.Pointer[byte], 2*len(names))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, name := range names {
			for _, v := range r.Header.Values(name) {
				values <- weak.Make(unsafe.StringData(v)) //nolint:gosec // G103: only a weak pointer can tell what is still in use
			}
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	req := validRequest(t, srv.URL+"/sse/v1/users/42").WithContext(t.Context())
	for _, name := range names { // long: the runtime packs short strings together
		value := "Bearer session=" + strings.Repeat("x", 64)
		req.Header[name] = []string{value, value} // a repeated header is stored differently
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	readUntilContains(t, resp.Body, ":\n\n") // a heartbeat: the stream is running

	for i := range 2 * len(names) {
		name, value := names[i/2], <-values
		for deadline := time.Now().Add(2 * time.Second); value.Value() != nil; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Errorf("%s, value %d, is still in use by the open stream", name, i%2+1)
				break
			}
			runtime.GC()
		}
	}
}
