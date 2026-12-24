package auth

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
)

const validBody = `{"user_id":"u1","tables":{"users":["id","name"]},"ttl_seconds":60}`

func authRequests(t *testing.T, c *Client, result string) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.mc.AuthRequests(result).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func answer(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

// newFakeClient calls backend instead of the network.
func newFakeClient(cfg Config, backend roundTripFunc) *Client {
	cfg.BackendURL = "http://backend"
	c := New(cfg, Deps{Logger: zerolog.Nop(), Metrics: metrics.New()})
	c.open.Transport, c.refresh.Transport = backend, backend
	return c
}

func assertPanicsWithValue(t *testing.T, want any, fn func()) {
	t.Helper()
	defer func() {
		t.Helper()
		if r := recover(); r != want {
			t.Errorf("panic value = %v; want %v", r, want)
		}
	}()
	fn()
}

func TestNew_PanicsOnNilDeps(t *testing.T) {
	t.Parallel()
	assertPanicsWithValue(t, "auth.New: Deps.Metrics is required", func() { New(Config{}, Deps{}) })
}

func TestClient_Request(t *testing.T) {
	t.Parallel()
	var r *http.Request
	c := newFakeClient(Config{Secret: "the-secret"}, func(req *http.Request) (*http.Response, error) {
		r = req
		return answer(200, validBody), nil
	})
	open := func(ctx context.Context) (*Whitelist, error) {
		return c.OpenSession(ctx, "the-token", ForwardedAuth{}, "users:42", "id.1_A-b")
	}
	refresh := func(ctx context.Context) (*Whitelist, error) {
		return c.RefreshSession(ctx, "u1", "users:42", "id.1_A-b")
	}
	for _, tc := range []struct {
		name               string
		call               func(context.Context) (*Whitelist, error)
		wantAuth, wantBody string
	}{
		{"open", open, "Bearer the-token", `{"channel":"users:42"}`},
		{"refresh", refresh, "", `{"channel":"users:42","user_id":"u1"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			grant, err := tc.call(t.Context())
			if err != nil || grant.UserID != "u1" {
				t.Fatalf("grant = %+v, %v; want u1's", grant, err)
			}
			if r.Method != http.MethodPost || r.URL.String() != "http://backend/auth/permissions" {
				t.Errorf("request = %s %s; want POST /auth/permissions", r.Method, r.URL)
			}
			for name, want := range map[string]string{
				"Authorization": tc.wantAuth, "Content-Type": "application/json",
				"Accept": "application/json", "X-Request-ID": "id.1_A-b",
				"X-Walera-Secret": "the-secret",
			} {
				if got := r.Header.Get(name); got != want {
					t.Errorf("%s = %q; want %q", name, got, want)
				}
			}
			if body, _ := io.ReadAll(r.Body); string(body) != tc.wantBody {
				t.Errorf("body = %s; want %s", body, tc.wantBody)
			}
		})
	}
	if v := authRequests(t, c, "ok"); v != 2 {
		t.Errorf("ok counter = %v; want 2", v)
	}
}

func TestClient_Refused(t *testing.T) {
	t.Parallel()
	for status, label := range map[int]string{401: "unauthorized", 403: "forbidden", 404: "not_found"} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			c := newFakeClient(Config{}, func(*http.Request) (*http.Response, error) { return answer(status, "secret"), nil })
			_, err := c.OpenSession(t.Context(), "tok", ForwardedAuth{}, "users:1", "req")
			var refused *RefusedError
			if !errors.As(err, &refused) || refused.Status != status || string(refused.Body) != "secret" {
				t.Fatalf("err = %#v; want *RefusedError with the backend's status and body", err)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Errorf("Error() = %q; it goes to the log, the body must not", err)
			}
			if v := authRequests(t, c, label); v != 1 {
				t.Errorf("%s counter = %v; want 1", label, v)
			}
		})
	}
}

func TestClient_Unavailable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"5xx", 500, ""},
		{"other_4xx", 400, ""},
		{"other_2xx", 201, validBody},
		{"malformed_json", 200, "not json"},
		{"no_user_id", 200, `{"tables":{"users":["id"]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newFakeClient(Config{}, func(*http.Request) (*http.Response, error) { return answer(tc.status, tc.body), nil })
			_, err := c.OpenSession(t.Context(), "tok", ForwardedAuth{}, "users:1", "req")
			var unavailable *UnavailableError
			if !errors.As(err, &unavailable) {
				t.Fatalf("err = %#v; want *UnavailableError", err)
			}
			if v := authRequests(t, c, "unavailable"); v != 1 {
				t.Errorf("unavailable counter = %v; want 1", v)
			}
		})
	}
}

// A caller that left is not a backend failure and must not raise an alert.
func TestClient_BrokenCall(t *testing.T) {
	t.Parallel()
	errBroken := errors.New("broken")
	for _, tc := range []struct {
		name       string
		inBody     bool
		callerLeft bool
		want       float64
	}{
		{"dispatch", false, false, 1},
		{"dispatch_caller_left", false, true, 0},
		{"body", true, false, 1},
		{"body_caller_left", true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := newFakeClient(Config{}, func(*http.Request) (*http.Response, error) {
				if tc.callerLeft {
					cancel()
				}
				if !tc.inBody {
					return nil, errBroken
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(iotest.ErrReader(errBroken))}, nil
			})
			var log bytes.Buffer
			c.log = zerolog.New(&log)
			_, err := c.OpenSession(ctx, "tok", ForwardedAuth{}, "users:1", "req")
			var unavailable *UnavailableError
			if !errors.As(err, &unavailable) || !errors.Is(err, errBroken) {
				t.Fatalf("err = %#v; want *UnavailableError with the cause", err)
			}
			if v := authRequests(t, c, "unavailable"); v != tc.want {
				t.Errorf("unavailable counter = %v; want %v", v, tc.want)
			}
			if logged := log.Len() > 0; logged == tc.callerLeft {
				t.Errorf("log = %q; want a warning only for a backend failure", log.String())
			}
		})
	}
}

func TestClient_SeparateTimeouts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := newFakeClient(Defaults(), func(r *http.Request) (*http.Response, error) {
			select {
			case <-time.After(5 * time.Second): // between the two timeouts
				return answer(200, validBody), nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		})
		if _, err := c.OpenSession(t.Context(), "tok", ForwardedAuth{}, "users:1", "req"); err != nil {
			t.Errorf("open: %v; want the longer timeout to apply", err)
		}
		_, err := c.RefreshSession(t.Context(), "u1", "users:1", "req")
		var unavailable *UnavailableError
		if !errors.As(err, &unavailable) {
			t.Errorf("refresh: err = %v; want the shorter timeout to apply", err)
		}
		if v := authRequests(t, c, "unavailable"); v != 1 {
			t.Errorf("unavailable counter = %v; want 1: a timeout is an outage", v)
		}
	})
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
			c := newFakeClient(Config{}, func(*http.Request) (*http.Response, error) {
				return answer(200, `{"user_id":"u1","initial_data":"`+strings.Repeat("x", tc.size)+`"}`), nil
			})
			var log bytes.Buffer
			c.log = zerolog.New(&log)
			_, err := c.OpenSession(t.Context(), "tok", ForwardedAuth{}, "users:1", "req")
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

func handshake() *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil)
	r.Header.Set("Cookie", "session=sess-abc; Session=wrong-case; tracking=t; csrf=csrf-xyz")
	r.Header.Add("X-Tenant-Id", "tenant-7")
	r.Header.Add("X-Tenant-Id", "tenant-8")
	r.Header.Set("X-Other", "o")
	return r
}

// Each kind of credential is enough without a bearer token.
func TestClient_ForwardsOnlyAllowlisted(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		cfg        Config
		wantCookie string
		wantTenant []string
	}{
		{"cookies", Config{ForwardedCookies: []string{"csrf", "session"}}, "session=sess-abc; csrf=csrf-xyz", nil},
		{"headers", Config{ForwardedHeaders: []string{"x-tenant-id"}}, "", []string{"tenant-7", "tenant-8"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var h http.Header
			c := newFakeClient(tc.cfg, func(r *http.Request) (*http.Response, error) {
				h = r.Header
				return answer(200, validBody), nil
			})
			if _, err := c.OpenSession(t.Context(), "", c.ForwardedFromRequest(handshake()), "users:42", "req"); err != nil {
				t.Fatal(err)
			}
			if got := h.Get("Cookie"); got != tc.wantCookie {
				t.Errorf("Cookie = %q; want %q", got, tc.wantCookie)
			}
			if got := h.Values("X-Tenant-Id"); !reflect.DeepEqual(got, tc.wantTenant) {
				t.Errorf("X-Tenant-Id = %q; want %q", got, tc.wantTenant)
			}
			for _, name := range []string{"X-Other", "Authorization"} {
				if got := h.Get(name); got != "" {
					t.Errorf("%s = %q; want none", name, got)
				}
			}
		})
	}
}

// With no allowlist the handshake's cookies and headers are not credentials.
func TestClient_MissingCredentials(t *testing.T) {
	t.Parallel()
	c := newFakeClient(Config{}, func(*http.Request) (*http.Response, error) {
		t.Error("backend called without credentials")
		return answer(200, validBody), nil
	})
	_, err := c.OpenSession(t.Context(), "", c.ForwardedFromRequest(handshake()), "users:42", "req")
	var refused *RefusedError
	if !errors.As(err, &refused) || refused.Status != 401 || string(refused.Body) != `{"reason":"missing_credentials"}` {
		t.Fatalf("err = %#v; want 401 missing_credentials", err)
	}
	if v := authRequests(t, c, "unauthorized"); v != 1 {
		t.Errorf("unauthorized counter = %v; want 1", v)
	}
}

// Go keeps custom headers on redirects to another host.
func TestClient_DoesNotFollowRedirects(t *testing.T) {
	t.Parallel()
	var urls []string
	c := newFakeClient(Config{ForwardedCookies: []string{"session"}, ForwardedHeaders: []string{"X-Tenant-Id"}},
		func(r *http.Request) (*http.Response, error) {
			urls = append(urls, r.URL.String())
			if r.URL.Host != "backend" {
				return answer(200, validBody), nil
			}
			resp := answer(http.StatusTemporaryRedirect, "")
			resp.Header = http.Header{"Location": {"http://other.example/auth/permissions"}}
			return resp, nil
		})
	_, err := c.OpenSession(t.Context(), "tok", c.ForwardedFromRequest(handshake()), "users:42", "req")
	var unavailable *UnavailableError
	if !errors.As(err, &unavailable) {
		t.Errorf("err = %#v; want *UnavailableError", err)
	}
	if len(urls) != 1 {
		t.Errorf("requests = %v; want only the first", urls)
	}
}

// An alert on a rate needs the series before the first failure.
func TestNew_CreatesAllSeries(t *testing.T) {
	t.Parallel()
	reg := metrics.New()
	New(Config{}, Deps{Metrics: reg})
	families, err := reg.Gatherer().Gather()
	if err != nil {
		t.Fatal(err)
	}
	var got []string // sorted by Gather
	for _, f := range families {
		if f.GetName() == "walera_auth_requests_total" {
			for _, m := range f.GetMetric() {
				got = append(got, m.GetLabel()[0].GetValue())
			}
		}
	}
	if want := []string{"forbidden", "not_found", "ok", "unauthorized", "unavailable"}; !reflect.DeepEqual(got, want) {
		t.Errorf("result labels = %v; want %v", got, want)
	}
}

func TestClient_ForwardsCookiesUnchanged(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		headers []string
		want    string
	}{
		"quoted":          {[]string{`a=1; session="abc=="`}, `session="abc=="`},
		"json":            {[]string{`session={"a":1}`}, `session={"a":1}`},
		"octal escape":    {[]string{`session="a\054b"; b=2`}, `session="a\054b"`},
		"space":           {[]string{`session=a b`}, `session=a b`},
		"twice":           {[]string{`session=1; session=2`}, `session=1; session=2`},
		"two headers":     {[]string{`a=1; session=1`, `csrf=2`}, `session=1; csrf=2`},
		"empty":           {[]string{`session=`}, `session=`},
		"name in a value": {[]string{`a=session=1`}, ""},
		"no-break space":  {[]string{"session=a\u00a0; b=2"}, "session=a\u00a0"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var got string
			c := newFakeClient(Config{ForwardedCookies: []string{"session", "csrf"}}, func(r *http.Request) (*http.Response, error) {
				got = r.Header.Get("Cookie")
				return answer(200, validBody), nil
			})
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Header["Cookie"] = tc.headers
			_, _ = c.OpenSession(t.Context(), "tok", c.ForwardedFromRequest(r), "users:42", "req")
			if got != tc.want {
				t.Errorf("Cookie = %s; want %s", got, tc.want)
			}
		})
	}
}

// The backend may close an idle connection just as the next request leaves.
func TestClient_RepeatsOnClosedConnection(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type question struct {
		keySent bool
		body    string
	}
	asked := make(chan question, 10)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { // answers one request; takes the next one and hangs up
				defer conn.Close()
				br := bufio.NewReader(conn)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				body, _ := io.ReadAll(req.Body)
				_, keySent := req.Header["Idempotency-Key"]
				asked <- question{keySent, string(body)}
				_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(validBody), validBody)
				_, _ = br.ReadByte()
			}()
		}
	}()
	cfg := Defaults()
	cfg.BackendURL = "http://" + ln.Addr().String()
	c := New(cfg, Deps{Logger: zerolog.Nop(), Metrics: metrics.New()})
	for i := range 3 {
		if _, err := c.RefreshSession(t.Context(), "u1", "users:42", "req"); err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		if got, want := <-asked, (question{false, `{"channel":"users:42","user_id":"u1"}`}); got != want {
			t.Errorf("request %d: asked %+v; want %+v", i+1, got, want)
		}
	}
}

func TestClient_ErrorsOmitBackendURL(t *testing.T) {
	t.Parallel()
	var log bytes.Buffer
	c := New(Config{BackendURL: "http://s3cret@127.0.0.1:1"}, Deps{Logger: zerolog.New(&log), Metrics: metrics.New()})
	_, err := c.RefreshSession(t.Context(), "u1", "users:42", "req")
	if err == nil || strings.Contains(err.Error()+log.String(), "s3cret") || !strings.Contains(log.String(), "refused") {
		t.Errorf("err = %v, log = %s; want the cause without the URL", err, &log)
	}
}

func TestClient_ForwardsIdempotencyKey(t *testing.T) {
	t.Parallel()
	var got string
	c := newFakeClient(Config{ForwardedHeaders: []string{"Idempotency-Key"}}, func(r *http.Request) (*http.Response, error) {
		got = r.Header.Get("Idempotency-Key")
		return answer(200, validBody), nil
	})
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Idempotency-Key", "k1")
	_, _ = c.OpenSession(t.Context(), "tok", c.ForwardedFromRequest(r), "users:42", "req")
	if got != "k1" {
		t.Errorf("Idempotency-Key = %q; want the client's", got)
	}
}

// Bytes beyond the announced length can arrive as the answer to the next request.
func TestClient_ErrorsOmitResponseBytes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ response, cause string }{
		"surplus": {`{"email":"s3cret"}` + "\r\n\r\n", "malformed HTTP response"},
		"header":  {"HTTP/1.1 200 OK\r\ns3cret\r\n\r\n", "malformed MIME header"},
		"trailer": {"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\ns3cret\r\n\r\n", "malformed MIME header"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				conn, _, err := http.NewResponseController(w).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				_, _ = io.WriteString(conn, tc.response)
			}))
			defer srv.Close()
			var log bytes.Buffer
			cfg := Defaults()
			cfg.BackendURL = srv.URL
			c := New(cfg, Deps{Logger: zerolog.New(&log), Metrics: metrics.New()})
			_, err := c.RefreshSession(t.Context(), "u1", "users:42", "req")
			if err == nil || strings.Contains(err.Error()+log.String(), "s3cret") || !strings.Contains(log.String(), tc.cause) {
				t.Errorf("err = %v, log = %s; want %q without the response", err, &log, tc.cause)
			}
		})
	}
}
