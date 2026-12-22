package sse

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

// routeThrough swaps the fake broadcaster for a real one. The returned func
// comes back only after its transactions have been routed.
func routeThrough(t *testing.T, kit *testHandlerKit) (*router.Broadcaster, func(txs ...wal.Tx)) {
	t.Helper()
	bc := router.New(kit.h.routerCfg, router.Deps{Logger: zerolog.Nop(), Metrics: metrics.New(), Encoder: kit.h.enc})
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

func userTx(lsn pglogrepl.LSN, name string) wal.Tx {
	return wal.Tx{ID: uint32(lsn), CommitLSN: lsn, CommitTS: time.Unix(0, 0).UTC(), Changes: []wal.Change{{
		Schema: "public", Table: "users", Op: wal.OpUpdate, PK: "42", PKCol: "id",
		Changed: map[string]any{"id": "42", "name": name},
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
		second func(w http.ResponseWriter)
		status int
	}{
		{"denied", func(w http.ResponseWriter) { w.WriteHeader(http.StatusForbidden) }, http.StatusForbidden},
		{"other_grant", func(w http.ResponseWriter) {
			_, _ = w.Write(permMapJSON("u1", map[string][]string{"users": {"id"}}, 60))
		}, http.StatusServiceUnavailable},
		// The row was deleted while the stream was opening.
		{"same_grant_no_snapshot", func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(`{"user_id":"u1","tables":{"users":["id","name"]},"ttl_seconds":60,"initial_data":null}`))
		}, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil, nil)
			_, route := routeThrough(t, kit)
			kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) {
				if kit.backend.hits.Load() == 1 {
					route(userTx(0x200, "new"))
					writeSession(w, "old")
					return
				}
				tc.second(w)
			})
			srv := newTestServer(t, kit.h)
			resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != tc.status {
				t.Errorf("status = %d; want %d", resp.StatusCode, tc.status)
			}
			if strings.Contains(string(body), "old") {
				t.Errorf("body = %q; want nothing from the first answer", body)
			}
		})
	}
}

// blockBackend holds every answer until the test ends.
func blockBackend(t *testing.T, kit *testHandlerKit) {
	t.Helper()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	kit.backend.SetResp(func(http.ResponseWriter, *http.Request) { <-release })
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
	blockBackend(t, kit)
	srv := newTestServer(t, kit.h)

	go func() {
		for kit.backend.hits.Load() == 0 {
			time.Sleep(2 * time.Millisecond)
		}
		bc.DropAll("replication_gap")
	}()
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
	kit := newTestHandler(t, nil, &limits.Config{GlobalConcurrent: 1, PerUserConcurrentMax: 1})
	bc, _ := routeThrough(t, kit)
	blockBackend(t, kit)
	srv := newTestServer(t, kit.h)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := validRequest(t, srv.URL+"/sse/v1/users/42").WithContext(ctx)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	waitFor(t, "backend call", func() bool { return kit.backend.hits.Load() == 1 })
	if bc.ExactLen() != 1 {
		t.Error("not registered while the backend is working")
	}
	cancel()
	<-done
	waitFor(t, "deregistration", func() bool { return bc.ExactLen() == 0 })
	waitFor(t, "global slot", kit.limits.AcquireGlobal)
	kit.limits.ReleaseGlobal()
}

func TestOpen_NoCredentials_NeverRegistered(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	srv := newTestServer(t, kit.h)
	resp, err := http.Get(srv.URL + "/sse/v1/users/42")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("status = %d; want 401", resp.StatusCode)
	}
	kit.bc.mu.Lock()
	defer kit.bc.mu.Unlock()
	if len(kit.bc.subs) != 0 {
		t.Error("anonymous request was registered in the router")
	}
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
	tx.Changes[0].Changed["password"] = "hidden"
	route(tx)
	body := readUntilContains(t, resp.Body, "}]}\n\n") // the whole tx frame
	if !strings.Contains(body, `"visible"`) || strings.Contains(body, "password") || strings.Contains(body, "hidden") {
		t.Errorf("body = %q; want the name and no password", body)
	}
}
