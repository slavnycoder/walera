package sse

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	dto "github.com/prometheus/client_model/go"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

type stubWAL struct {
	down atomic.Bool
	lsn  atomic.Uint64
}

func (s *stubWAL) Connected() bool           { return !s.down.Load() }
func (s *stubWAL) CurrentLSN() pglogrepl.LSN { return pglogrepl.LSN(s.lsn.Load()) }

// beforeRegister runs its hook when the stream has its start position but the
// router does not know the stream yet.
type beforeRegister struct {
	broadcaster
	hook func()
}

func (b beforeRegister) Register(sub *router.Subscriber) {
	b.hook()
	b.broadcaster.Register(sub)
}

// The slot can go, or be replaced after a failover, while a stream is opening.
func TestOpen_SlotChangesBeforeRegister(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, query string
		change      func(*stubWAL)
		status      int
	}{
		{"slot_lost", "", func(s *stubWAL) { s.down.Store(true) }, http.StatusServiceUnavailable},
		{"slot_lost_since_lsn", "?since_lsn=0/300", func(s *stubWAL) { s.down.Store(true) }, http.StatusServiceUnavailable},
		{"position_moved_back", "", func(s *stubWAL) { s.lsn.Store(0x100) }, http.StatusServiceUnavailable},
		{"position_moved_on", "", func(s *stubWAL) { s.lsn.Store(0x280) }, http.StatusOK},
		{"since_lsn_ahead", "?since_lsn=0/300", func(*stubWAL) {}, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil)
			stub := &stubWAL{}
			stub.lsn.Store(0x200)
			kit.h.deps.WAL = stub
			kit.h.deps.Broadcaster = beforeRegister{kit.bc, func() { tc.change(stub) }}
			srv := newTestServer(t, kit.h)

			resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42"+tc.query)
			if resp.StatusCode != tc.status {
				t.Errorf("status = %d; want %d", resp.StatusCode, tc.status)
			}
			if got := kit.backend.hits.Load(); tc.status != http.StatusOK && got != 0 {
				t.Errorf("backend calls = %d; want 0", got)
			}
		})
	}
}

func encodeTx(tx wal.Tx) (frame []byte, tooLarge bool) { return EncodeTx(tx, 1<<20) }

// routeThrough swaps the fake broadcaster for a real one. The returned func
// comes back only after its transactions have been routed.
func routeThrough(t *testing.T, kit *testHandlerKit) (*router.Broadcaster, func(txs ...wal.Tx)) {
	t.Helper()
	bc := router.New(router.Config{MaxChangesPerTx: 100}, router.Deps{Logger: zerolog.Nop(), Metrics: kit.h.deps.Metrics, Encode: encodeTx})
	kit.h.deps.Broadcaster = bc
	txCh := make(chan wal.Tx)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = bc.Ingest(ctx, txCh) }()
	t.Cleanup(func() { cancel(); <-done })
	return bc, func(txs ...wal.Tx) {
		for _, tx := range txs {
			txCh <- tx
		}
		txCh <- wal.Tx{} // unbuffered: accepted only once the previous tx is routed
	}
}

func rowStreams(t *testing.T, kit *testHandlerKit) float64 {
	t.Helper()
	var m dto.Metric
	if err := kit.h.deps.Metrics.SubscribersActive("exact").Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

func userTx(lsn pglogrepl.LSN, name string) wal.Tx {
	return wal.Tx{ID: uint32(lsn), CommitLSN: lsn, CommitTS: time.Unix(0, 0).UTC(), Changes: []wal.Change{{
		Schema: "public", Table: "users", Op: wal.OpUpdate, PK: "42", PKCol: "id",
		Data: map[string]any{"id": "42", "name": name},
	}}}
}

func writeSession(w http.ResponseWriter, name string) {
	_, _ = w.Write([]byte(`{"user_id":"u1","tables":{"users":["id","name"]},"ttl_seconds":60,` +
		`"initial_data":{"users":[{"id":"42","name":"` + name + `"}]}}`))
}

func readUntilContains(t *testing.T, r io.Reader, want string) string {
	t.Helper()
	var sb strings.Builder
	buf := make([]byte, 32<<10)
	for !strings.Contains(sb.String(), want) {
		n, err := r.Read(buf)
		sb.Write(buf[:n])
		if err != nil {
			t.Fatalf("stream ended (%v) before %q; got %q", err, want, sb.String())
		}
	}
	return sb.String()
}

// Without initial_data there is no snapshot to go stale.
func TestOpen_NoInitialData_OneCall(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	_, route := routeThrough(t, kit)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		route(userTx(0x200, "during"))
		_, _ = w.Write(permMapJSON("u1", map[string][]string{"users": {"id", "name"}}, 60))
	})
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	route(userTx(0x300, "after"))
	readUntilContains(t, resp.Body, `"after"`)
	if got := kit.backend.hits.Load(); got != 1 {
		t.Errorf("backend calls = %d; want 1", got)
	}
}

// A root that never stops changing still opens, and nothing is lost.
func TestOpen_BusyRoot_TwoCallsThenChanges(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	_, route := routeThrough(t, kit)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		n := kit.backend.hits.Load()
		route(userTx(pglogrepl.LSN(0x200+n), "change"+string(rune('0'+n))))
		writeSession(w, "snapshot"+string(rune('0'+n)))
	})
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	body := readUntilContains(t, resp.Body, `"change2"`)
	if !strings.Contains(body, `"snapshot2"`) || strings.Contains(body, `"snapshot1"`) {
		t.Errorf("body = %q; want only the second snapshot", body)
	}
	if strings.Index(body, `"snapshot2"`) > strings.Index(body, `"change2"`) {
		t.Errorf("change before snapshot: %q", body)
	}
	if got := kit.backend.hits.Load(); got != 2 {
		t.Errorf("backend calls = %d; want 2", got)
	}
}

func TestOpen_SecondAnswerWins(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		second http.HandlerFunc
		status int
	}{
		{"denied", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }, http.StatusForbidden},
		{"other_grant", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"user_id":"u1","tables":{"users":["id"]},"ttl_seconds":60,"initial_data":{"v":"new"}}`)
		}, http.StatusServiceUnavailable},
		// The row was deleted while the stream was opening.
		{"same_grant_no_snapshot", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"user_id":"u1","tables":{"users":["id","name"]},"ttl_seconds":60,"initial_data":null}`))
		}, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil)
			_, route := routeThrough(t, kit)
			kit.backend.SetResp(func(w http.ResponseWriter, r *http.Request) {
				if kit.backend.hits.Load() == 1 {
					route(userTx(0x200, "new"))
					writeSession(w, "old")
					return
				}
				tc.second(w, r)
			})
			srv := newTestServer(t, kit.h)
			resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != tc.status {
				t.Errorf("status = %d; want %d", resp.StatusCode, tc.status)
			}
			if got := resp.Header.Get("Retry-After"); tc.status == http.StatusServiceUnavailable && got != "5" {
				t.Errorf("Retry-After = %q; want 5", got)
			}
			if strings.Contains(string(body), "old") {
				t.Errorf("body = %q; want nothing from the first answer", body)
			}
		})
	}
}

// Too late to cancel the backend call: the drop comes once the grant is there,
// with the warning about a hidden name.
func TestOpen_DroppedAfterAnswer_503(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	bc, _ := routeThrough(t, kit)
	kit.h.cfg.Aliases = wal.Aliases{"public.shop_order": "orders"}
	kit.h.deps.Logger = zerolog.New(io.Discard).Hook(zerolog.HookFunc(func(*zerolog.Event, zerolog.Level, string) {
		bc.DropAll("replication_gap")
	}))
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(permMapJSON("u1", map[string][]string{"users": {"id"}, "shop_order": {"id"}}, 60))
	})
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "5" {
		t.Errorf("status = %d, Retry-After = %q; want 503 and 5", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

// waitingContext runs its hook when somebody starts to wait for it.
type waitingContext struct {
	context.Context
	hook func()
}

func (c waitingContext) Done() <-chan struct{} {
	c.hook()
	return c.Context.Done()
}

// A dashboard opens more streams at once than may open: the rest wait their
// turn. A change meanwhile costs no second snapshot, because a waiting stream
// has not read the first one yet.
func TestOpen_ExtraStreamWaits(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, &limits.Config{GlobalConcurrent: 1, PerUserConcurrentMax: 2, OpeningMax: 1, OpenWait: 10 * time.Second, OpeningGlobalMax: 100})
	_, route := routeThrough(t, kit)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) { writeSession(w, "x") })
	release, _ := kit.limits.AcquireOpening(t.Context(), credentials{bearer: "valid"}.limitKey())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := sync.OnceFunc(func() { // the first wait is for the opening slot
		if n := rowStreams(t, kit); n != 0 {
			t.Errorf("%v subscribers registered; want none before the slot is free", n)
		}
		route(userTx(0x200, "changed"))
		release()
	})
	w := &streamWriter{ResponseRecorder: httptest.NewRecorder(), onWrite: cancel}
	mux := http.NewServeMux()
	kit.h.Routes(mux)
	mux.ServeHTTP(w, validRequest(t, "/sse/v1/users/42").WithContext(waitingContext{ctx, waiting}))

	if got := kit.backend.hits.Load(); w.Code != http.StatusOK || got != 1 {
		t.Errorf("status = %d after %d backend calls; want 200 after 1", w.Code, got)
	}
}

// A second read is an answer as large as the first: it keeps the opening slot.
// The open stream does not.
func TestOpen_SecondReadKeepsSlot(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, &limits.Config{GlobalConcurrent: 100, PerUserConcurrentMax: 100, OpeningMax: 1, OpenWait: 20 * time.Millisecond, OpeningGlobalMax: 100})
	_, route := routeThrough(t, kit)
	key := credentials{bearer: "valid"}.limitKey()
	kit.backend.SetResp(func(w http.ResponseWriter, r *http.Request) {
		if kit.backend.hits.Load() == 1 {
			route(userTx(0x200, "new"))
		} else if _, ok := kit.limits.AcquireOpening(r.Context(), key); ok {
			t.Error("the opening slot is free during the second read")
		}
		writeSession(w, "x")
	})
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	if got := kit.backend.hits.Load(); resp.StatusCode != http.StatusOK || got != 2 {
		t.Fatalf("status = %d after %d backend calls; want 200 after 2", resp.StatusCode, got)
	}
	if _, ok := kit.limits.AcquireOpening(t.Context(), key); !ok {
		t.Error("the open stream still holds the opening slot")
	}
}

// The cookie is what the backend accepts; the client varies the rest to get a
// new limit key for each stream.
func TestOpen_VariedCredentials_OverallLimit(t *testing.T) {
	t.Parallel()
	const limit, streams = 3, 30
	kit := newTestHandler(t, &limits.Config{GlobalConcurrent: streams, PerUserConcurrentMax: streams, OpeningMax: 1, OpenWait: 10 * time.Second, OpeningGlobalMax: limit})
	var now atomic.Int64
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		if n := now.Add(1); n > limit {
			t.Errorf("%d backend calls at once; want at most %d", n, limit)
		}
		time.Sleep(5 * time.Millisecond)
		now.Add(-1)
		writeSession(w, "x")
	})
	srv := newTestServer(t, kit.h)

	var wg sync.WaitGroup
	for i := range streams {
		req := validRequest(t, srv.URL+"/sse/v1/users/42").WithContext(t.Context())
		req.Header.Set("Cookie", "session=s1")
		req.Header.Set("Authorization", "Bearer "+strconv.Itoa(i))
		wg.Go(func() {
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("status = %d; want 200", resp.StatusCode)
			}
		})
	}
	wg.Wait()
}

func TestCredentials_LimitKey(t *testing.T) {
	t.Parallel()
	header := func(name string, values ...string) http.Header { return http.Header{name: values} }
	seen := map[string]int{}
	for i, cr := range []credentials{
		{bearer: "a"},
		{bearer: "b"},
		{fwd: auth.ForwardedAuth{Cookies: []string{"a=b"}}},
		{fwd: auth.ForwardedAuth{Headers: header("A", "b")}},
		{fwd: auth.ForwardedAuth{Headers: header("A", "b", "c")}},
		{fwd: auth.ForwardedAuth{Headers: header("A", "b c")}},
		{bearer: "a", fwd: auth.ForwardedAuth{Headers: header("A", "b")}},
		{bearer: "a", fwd: auth.ForwardedAuth{Cookies: []string{"a=b"}}},
	} {
		key := cr.limitKey()
		if j, dup := seen[key]; dup {
			t.Errorf("credentials %d and %d share a key", j, i)
		}
		seen[key] = i
	}
	many := func() credentials {
		return credentials{fwd: auth.ForwardedAuth{Headers: http.Header{"A": {"1"}, "B": {"2"}, "C": {"3"}, "D": {"4"}}}}
	}
	want := many().limitKey()
	for range 20 {
		if many().limitKey() != want {
			t.Fatal("equal credentials give different keys")
		}
	}
}

// blockBackend runs onCall for a request, then holds the answer until the test ends.
func blockBackend(t *testing.T, kit *testHandlerKit, onCall func()) {
	t.Helper()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	kit.backend.SetResp(func(http.ResponseWriter, *http.Request) {
		onCall()
		<-release
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestOpen_DroppedWhileWaiting_503(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	bc, _ := routeThrough(t, kit)
	blockBackend(t, kit, func() { bc.DropAll("replication_gap") })
	srv := newTestServer(t, kit.h)

	start := time.Now()
	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "5" {
		t.Errorf("status = %d, Retry-After = %q; want 503 and 5", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("answered after %v; want the backend call cancelled at once", d)
	}
}

func TestOpen_ClientLeavesWhileWaiting_ReleasesAll(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, testLimits(1, 1))
	_, _ = routeThrough(t, kit)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	blockBackend(t, kit, func() {
		if rowStreams(t, kit) != 1 {
			t.Error("not registered while the backend is working")
		}
		cancel()
	})
	srv := newTestServer(t, kit.h)

	if resp, err := http.DefaultClient.Do(validRequest(t, srv.URL+"/sse/v1/users/42").WithContext(ctx)); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("status = %d; want the client gone before any answer", resp.StatusCode)
	}
	waitFor(t, "deregistration", func() bool { return rowStreams(t, kit) == 0 })
	waitFor(t, "global slot", kit.limits.AcquireGlobal)
}

// The router delivers through the grant's filter, not just any filter.
func TestOpen_GrantFiltersColumns(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	_, route := routeThrough(t, kit)
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	tx := userTx(0x200, "visible")
	tx.Changes[0].Data["password"] = "hidden"
	route(tx)
	body := readUntilContains(t, resp.Body, "}]}\n\n") // the whole tx frame
	if !strings.Contains(body, `"visible"`) || strings.Contains(body, "password") || strings.Contains(body, "hidden") {
		t.Errorf("body = %q; want the name and no password", body)
	}
}

// A backend that still answers with real names must not get a silent stream.
func TestOpen_NameHiddenByAlias(t *testing.T) {
	t.Parallel()
	aliases := wal.Aliases{"public.shop_order": "orders"}
	both := map[string][]string{"orders": {"id"}, "shop_order": {"id"}}
	// More than 8 names: a smaller map often returns them in the order they were added.
	for _, c := range "abcdefgh" {
		aliases["public.shop_"+string(c)] = string(c)
		both["shop_"+string(c)] = []string{"id"}
	}
	for _, tc := range []struct {
		name, path string
		grant      map[string][]string
		status     int
		hidden     string // as logged
	}{
		{"subscribed", "shop_order/42", map[string][]string{"shop_order": {"id"}}, http.StatusForbidden, `["shop_order"]`},
		{"both_names", "orders/42", both, http.StatusOK,
			`["shop_a","shop_b","shop_c","shop_d","shop_e","shop_f","shop_g","shop_h","shop_order"]`},
		{"alias", "orders/42", map[string][]string{"orders": {"id"}, "tags": {"id"}}, http.StatusOK, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil)
			var log bytes.Buffer
			kit.h.deps.Logger = zerolog.New(zerolog.SyncWriter(&log)).Level(zerolog.WarnLevel)
			kit.h.cfg.Aliases = aliases
			kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(permMapJSON("u1", tc.grant, 60))
			})
			srv := newTestServer(t, kit.h)

			resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/"+tc.path)
			if resp.StatusCode != tc.status {
				t.Errorf("status = %d; want %d", resp.StatusCode, tc.status)
			}
			srv.CloseClientConnections()
			srv.Close() // the handler has returned: the log is complete
			got := log.String()
			if tc.hidden == "" {
				if got != "" {
					t.Errorf("log = %s; want nothing", got)
				}
				return
			}
			channel := strings.Replace(tc.path, "/", ":", 1)
			if strings.Count(got, "\n") != 1 || !strings.Contains(got, `"tables":`+tc.hidden) ||
				!strings.Contains(got, `"channel":"`+channel+`"`) || !strings.Contains(got, `"auth_request_id":"`) {
				t.Errorf("log = %s; want one line with the tables %s, the channel %s and the request id", got, tc.hidden, channel)
			}
		})
	}
}

func dialRaw(t *testing.T, addr, request string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	_ = conn.(*net.TCPConn).SetReadBuffer(4 << 10) // or loopback may absorb the whole body
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	return conn
}

const rawRequest = "GET /sse/v1/users/42 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer valid\r\n\r\n"

func TestOpen_RefusedClientNotReading_ReleasesGlobalSlot(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, testLimits(1, 1))
	kit.h.cfg.WriteTimeout = 300 * time.Millisecond
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write(make([]byte, 10<<20))
	})
	srv := newTestServer(t, kit.h)
	dialRaw(t, srv.Listener.Addr().String(), rawRequest)
	waitFor(t, "the backend call", func() bool { return kit.backend.hits.Load() == 1 })
	waitFor(t, "global slot", kit.limits.AcquireGlobal)
}

// The opening slots are shared by all clients: one that does not read its
// refusal must not keep the others waiting.
func TestOpen_RefusedClientNotReading_FreesOpeningSlot(t *testing.T) {
	t.Parallel()
	for refusedCall, name := range map[int64]string{1: "first_read", 2: "second_read"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, &limits.Config{GlobalConcurrent: 2, PerUserConcurrentMax: 2, OpeningMax: 2, OpenWait: 2 * time.Second, OpeningGlobalMax: 1})
			_, route := routeThrough(t, kit)
			kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
				n := kit.backend.hits.Load()
				if n == refusedCall {
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write(make([]byte, 10<<20))
					return
				}
				if n < refusedCall {
					route(userTx(0x200, "new")) // makes a second read necessary
				}
				writeSession(w, "x")
			})
			srv := newTestServer(t, kit.h)
			dialRaw(t, srv.Listener.Addr().String(), rawRequest)
			waitFor(t, "the refusal", func() bool { return kit.backend.hits.Load() == refusedCall })

			resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
			if resp.StatusCode != http.StatusOK {
				t.Errorf("status = %d; want 200 while the other client does not read", resp.StatusCode)
			}
		})
	}
}

func TestOpen_RefusalDeadlineDoesNotOutliveResponse(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	kit.h.cfg.WriteTimeout = 100 * time.Millisecond
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"reason":"no"}`)
	})
	srv := newTestServer(t, kit.h)
	conn := dialRaw(t, srv.Listener.Addr().String(), rawRequest)
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != `{"reason":"no"}` {
		t.Fatalf("body = %q, err = %v; want the backend's body", body, err)
	}

	time.Sleep(300 * time.Millisecond)
	// Answered without a deadline of its own, so a leftover one would show.
	_, _ = io.WriteString(conn, "GET /sse/v1/users/42 HTTP/1.1\r\nHost: x\r\n\r\n")
	resp, err = http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("second response on the same connection: %v", err)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("status = %d; want 401", resp.StatusCode)
	}
}

// Over HTTP/1.1 a HEAD that opened a stream would hold it after the client left.
func TestHead_405(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	for _, path := range []string{"/sse/v1/users/42", "/sse/v1/users/all"} {
		r := httptest.NewRequest(http.MethodHead, path, nil)
		r.Header.Set("Authorization", "Bearer valid")
		w := serve(kit.h, r)
		if w.Code != http.StatusMethodNotAllowed || w.Header().Get("Allow") != "GET, OPTIONS" {
			t.Errorf("%s: %d, Allow %q; want 405 and GET, OPTIONS", path, w.Code, w.Header().Get("Allow"))
		}
	}
	if n := kit.backend.hits.Load(); n != 0 {
		t.Errorf("%d backend calls; want none", n)
	}
}
