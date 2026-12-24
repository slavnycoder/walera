package sse

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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

// A stream without a slot would show its snapshot as live and never change it.
func TestOpen_NoSlot_503(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	stub := &stubWAL{}
	stub.down.Store(true)
	kit.h.wal = stub
	srv := newTestServer(t, kit.h)

	resp, err := http.DefaultClient.Do(validRequest(t, srv.URL+"/sse/v1/users/42"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "5" {
		t.Errorf("got %d, Retry-After %q; want 503, 5", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if got := kit.backend.hits.Load(); got != 0 {
		t.Errorf("backend calls = %d; want 0", got)
	}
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
			kit := newTestHandler(t, nil, nil)
			validMapBackend(kit.backend)
			stub := &stubWAL{}
			stub.lsn.Store(0x200)
			kit.h.wal = stub
			kit.h.bc = beforeRegister{kit.bc, func() { tc.change(stub) }}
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

// routeThrough swaps the fake broadcaster for a real one. The returned func
// comes back only after its transactions have been routed.
func routeThrough(t *testing.T, kit *testHandlerKit) (*router.Broadcaster, func(txs ...wal.Tx)) {
	t.Helper()
	bc := router.New(kit.h.routerCfg, router.Deps{Logger: zerolog.Nop(), Metrics: kit.h.metrics, Encoder: NewEncoder(1 << 20)})
	kit.h.bc = bc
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
	if err := kit.h.metrics.SubscribersActive("exact").Write(&m); err != nil {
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

// The row changes after the backend read it but before the backend answered.
func TestOpen_ChangeBeforeAnswer_RefetchesSnapshot(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	_, route := routeThrough(t, kit)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		if kit.backend.hits.Load() == 1 {
			route(userTx(0x200, "new"))
			writeSession(w, "old")
			return
		}
		writeSession(w, "new")
	})
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	body := readUntilContains(t, resp.Body, `"name":"new"`)
	if strings.Contains(body, `"old"`) {
		t.Errorf("stale snapshot sent: %q", body)
	}
	if got := kit.backend.hits.Load(); got != 2 {
		t.Errorf("backend calls = %d; want 2", got)
	}
}

func TestOpen_QuietRoot_OneCall(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	_, _ = routeThrough(t, kit)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) { writeSession(w, "only") })
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	readUntilContains(t, resp.Body, `"only"`)
	if got := kit.backend.hits.Load(); got != 1 {
		t.Errorf("backend calls = %d; want 1", got)
	}
}

// Without initial_data there is no snapshot to go stale.
func TestOpen_NoInitialData_OneCall(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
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
	kit := newTestHandler(t, nil, nil)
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
		second func(w http.ResponseWriter, bc *router.Broadcaster)
		status int
	}{
		{"denied", func(w http.ResponseWriter, _ *router.Broadcaster) { w.WriteHeader(http.StatusForbidden) }, http.StatusForbidden},
		{"other_grant", func(w http.ResponseWriter, _ *router.Broadcaster) {
			_, _ = w.Write(permMapJSON("u1", map[string][]string{"users": {"id"}}, 60))
		}, http.StatusServiceUnavailable},
		// The row was deleted while the stream was opening.
		{"same_grant_no_snapshot", func(w http.ResponseWriter, _ *router.Broadcaster) {
			_, _ = w.Write([]byte(`{"user_id":"u1","tables":{"users":["id","name"]},"ttl_seconds":60,"initial_data":null}`))
		}, http.StatusServiceUnavailable},
		{"dropped_meanwhile", func(w http.ResponseWriter, bc *router.Broadcaster) {
			bc.DropAll("replication_gap")
			writeSession(w, "new")
		}, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil, nil)
			bc, route := routeThrough(t, kit)
			kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
				if kit.backend.hits.Load() == 1 {
					route(userTx(0x200, "new"))
					writeSession(w, "old")
					return
				}
				tc.second(w, bc)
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

// One client must not make the process hold many large answers at once.
func TestOpen_BoundedPerCredential(t *testing.T) {
	t.Parallel()
	const limit, extra = 2, 3
	kit := newTestHandler(t, nil, testLimits(100, limit))
	var held atomic.Int64
	release := make(chan struct{})
	answer := sync.OnceFunc(func() { close(release) })
	t.Cleanup(answer)
	kit.backend.SetResp(func(w http.ResponseWriter, r *http.Request) {
		user := r.Header.Get("Authorization")
		if user == "Bearer valid" {
			held.Add(1)
			<-release
		}
		_, _ = w.Write(permMapJSON(user, map[string][]string{"users": {"id"}}, 60))
	})
	srv := newTestServer(t, kit.h)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	open := func(token string) (int, func()) {
		req := validRequest(t, srv.URL+"/sse/v1/users/42").WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("Do: %v", err)
			return 0, func() {}
		}
		return resp.StatusCode, func() { _ = resp.Body.Close() }
	}

	type result struct {
		status    int
		closeBody func()
	}
	results := make(chan result, limit+extra)
	for range limit + extra {
		go func() {
			status, closeBody := open("valid")
			results <- result{status, closeBody}
		}()
	}
	for range extra {
		if r := <-results; r.status != http.StatusTooManyRequests {
			t.Fatalf("status = %d with %d backend calls held; want 429 and at most %d", r.status, held.Load(), limit)
		}
	}
	waitFor(t, "the admitted opens", func() bool { return held.Load() == limit })

	status, closeBody := open("other")
	if status != http.StatusOK {
		t.Errorf("another credential: status = %d; want 200", status)
	}
	closeBody()

	answer()
	for range limit {
		r := <-results
		if r.status != http.StatusOK {
			t.Errorf("status after the answer = %d; want 200", r.status)
		}
		defer r.closeBody()
	}
	// Nothing but the user's own two streams may count now.
	for _, sub := range kit.bc.waitSubs(t, limit+1) {
		sub.Drop("test")
	}
	waitFor(t, "a free slot", func() bool {
		status, closeBody := open("valid")
		closeBody()
		return status == http.StatusOK
	})
}

// A dashboard opens more streams at once than may open: the rest wait their
// turn. A change meanwhile costs no second snapshot, because a waiting stream
// has not read the first one yet.
func TestOpen_ExtraStreamsWait(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, &limits.Config{GlobalConcurrent: 100, PerUserConcurrentMax: 100, OpeningMax: 1, OpenWait: 10 * time.Second})
	_, route := routeThrough(t, kit)
	release := make(chan struct{})
	answer := sync.OnceFunc(func() { close(release) })
	t.Cleanup(answer)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		writeSession(w, "x")
	})
	mux := http.NewServeMux()
	kit.h.Routes(mux)
	var arrived atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Add(1)
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	const streams = 5
	statuses := make(chan int, streams)
	open := func(pk string) {
		resp, err := http.DefaultClient.Do(validRequest(t, srv.URL+"/sse/v1/users/"+pk).WithContext(ctx))
		if err != nil {
			t.Errorf("Do: %v", err)
			statuses <- 0
			return
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		statuses <- resp.StatusCode
	}
	go open("1")
	waitFor(t, "the first backend call", func() bool { return kit.backend.hits.Load() == 1 })
	for range streams - 1 {
		go open("42")
	}
	waitFor(t, "all requests", func() bool { return arrived.Load() == streams })
	time.Sleep(50 * time.Millisecond)
	if n := rowStreams(t, kit); n != 1 {
		t.Errorf("%v subscribers registered; want only the one opening", n)
	}
	route(userTx(0x200, "changed"))

	answer()
	for range streams {
		if status := <-statuses; status != http.StatusOK {
			t.Errorf("status = %d; want 200", status)
		}
	}
	if got := kit.backend.hits.Load(); got != streams {
		t.Errorf("backend calls = %d; want one per stream", got)
	}
}

// A second read is an answer as large as the first: it keeps the opening slot.
// The open stream does not.
func TestOpen_SecondReadKeepsSlot(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, &limits.Config{GlobalConcurrent: 100, PerUserConcurrentMax: 100, OpeningMax: 1, OpenWait: 20 * time.Millisecond})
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

func TestOpen_WaitTooLong_429(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, &limits.Config{GlobalConcurrent: 100, PerUserConcurrentMax: 100, OpeningMax: 1, OpenWait: 20 * time.Millisecond})
	validMapBackend(kit.backend)
	release, ok := kit.limits.AcquireOpening(t.Context(), credentials{bearer: "valid"}.limitKey())
	if !ok {
		t.Fatal("no opening slot")
	}
	defer release()
	srv := newTestServer(t, kit.h)

	if resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42"); resp.StatusCode != http.StatusTooManyRequests {
		t.Errorf("status = %d; want 429", resp.StatusCode)
	}
	kit.bc.mu.Lock()
	defer kit.bc.mu.Unlock()
	if n := len(kit.bc.subs); n != 0 {
		t.Errorf("%d subscribers registered; want none", n)
	}
}

func TestCredentials_LimitKey(t *testing.T) {
	t.Parallel()
	cookie := func(name, value string) []*http.Cookie { return []*http.Cookie{{Name: name, Value: value}} }
	header := func(name string, values ...string) http.Header { return http.Header{name: values} }
	seen := map[string]int{}
	for i, cr := range []credentials{
		{bearer: "a"},
		{bearer: "b"},
		{fwd: auth.ForwardedAuth{Cookies: cookie("a", "b")}},
		{fwd: auth.ForwardedAuth{Headers: header("A", "b")}},
		{fwd: auth.ForwardedAuth{Headers: header("A", "b", "c")}},
		{fwd: auth.ForwardedAuth{Headers: header("A", "b c")}},
		{bearer: "a", fwd: auth.ForwardedAuth{Headers: header("A", "b")}},
		{bearer: "a", fwd: auth.ForwardedAuth{Cookies: cookie("a", "b")}},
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

func TestOpen_RefusalReleasesCredentialSlot(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, testLimits(100, 1))
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	srv := newTestServer(t, kit.h)
	for range 3 {
		if resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42"); resp.StatusCode != http.StatusForbidden {
			t.Fatalf("status = %d; want 403", resp.StatusCode)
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
	kit := newTestHandler(t, nil, nil)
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
	kit := newTestHandler(t, nil, testLimits(1, 1))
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
	kit := newTestHandler(t, nil, nil)
	_, route := routeThrough(t, kit)
	validMapBackend(kit.backend)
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
			kit := newTestHandler(t, nil, nil)
			var log bytes.Buffer
			kit.h.logger = zerolog.New(zerolog.SyncWriter(&log)).Level(zerolog.WarnLevel)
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
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil, testLimits(1, 1))
			kit.h.cfg.WriteTimeout = 300 * time.Millisecond
			kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write(make([]byte, 10<<20))
			})
			srv := newTestServer(t, kit.h)
			dialRaw(t, srv.Listener.Addr().String(), rawRequest)
			waitFor(t, "the backend call", func() bool { return kit.backend.hits.Load() == 1 })
			waitFor(t, "global slot", kit.limits.AcquireGlobal)
		})
	}
}

func TestOpen_RefusalDeadlineDoesNotOutliveResponse(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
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
