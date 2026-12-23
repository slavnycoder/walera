//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Another instance commits its CREATE PUBLICATION while ours waits for it.
func Test23PublicationRace(t *testing.T) {
	t.Parallel()
	pg, auth := NewPG(t), NewMockAuth(t)
	pg.DropPublication(t, "cdc_sse_streamer")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, pg.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background()) //nolint:errcheck
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "CREATE PUBLICATION cdc_sse_streamer FOR TABLE public.users"); err != nil {
		t.Fatal(err)
	}

	committed := make(chan error, 1)
	go func() {
		defer close(committed)
		for waiting := false; !waiting; time.Sleep(20 * time.Millisecond) {
			if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND transactionid = pg_current_xact_id()::xid)").Scan(&waiting); err != nil {
				committed <- err
				return
			}
		}
		committed <- tx.Commit(ctx)
	}()
	// The goroutine must be done with the connection before it is closed.
	defer func() { cancel(); <-committed }()

	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL(), WithBootstrapAuto("public.users"))
	if err := <-committed; err != nil {
		t.Fatalf("the other instance: %v", err)
	}
	bin.WaitForReplication(t, 15*time.Second)
}

// A dashboard opens many streams at once with one token.
func Test23ManyStreamsAtOnce(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	grantLists(h.Auth)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	var now atomic.Int64
	h.Auth.SetSnapshot(func(string) json.RawMessage {
		if n := now.Add(1); n > 10 {
			t.Errorf("%d snapshots requested at once; want at most 10", n)
		}
		defer now.Add(-1)
		time.Sleep(100 * time.Millisecond)
		return json.RawMessage(`{"todo_lists":[],"tasks":[]}`)
	})

	var wg sync.WaitGroup
	for i := range 30 {
		wg.Go(func() {
			events, errCh, closeFn := h.Client.Connect(ctx, "todo_lists/"+strconv.Itoa(i+1), "tok")
			t.Cleanup(closeFn)
			select {
			case ev := <-events:
				if ev.Type != "initial_data" {
					t.Errorf("stream %d: first event %q; want initial_data", i, ev.Type)
				}
			case err := <-errCh:
				t.Errorf("stream %d: %v", i, err)
			case <-ctx.Done():
				t.Errorf("stream %d: no snapshot", i)
			}
		})
	}
	wg.Wait()
}

// A stream starts at the position of its turn, not of its arrival.
func Test23WaitingStreamStartLSN(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	grantLists(h.Auth)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	events, errCh, closeWitness := h.Client.Connect(ctx, "todo_lists/99", "tok")
	defer closeWitness()
	release := make(chan struct{})
	answer := sync.OnceFunc(func() { close(release) })
	t.Cleanup(answer)
	h.Auth.SetSnapshot(func(string) json.RawMessage { <-release; return nil })
	for i := range 10 {
		go rawHandshake(ctx, h.Binary.BaseURL(), "todo_lists/"+strconv.Itoa(i+1), "tok")
	}
	waitForOpens(t, h, 11) // with the witness
	go rawHandshake(ctx, h.Binary.BaseURL(), "todo_lists/42", "tok")
	time.Sleep(300 * time.Millisecond) // it is waiting by now

	mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (99, 'during the wait')")
	awaitEvent(t, events, errCh, "tx", 10*time.Second)
	answer()

	h.Binary.WaitForStderr(t, `"pk":"42","start_lsn":`, 10*time.Second)
	starts := map[string]string{}
	for _, m := range regexp.MustCompile(`"pk":"(42|99)","start_lsn":"([^"]+)"`).FindAllStringSubmatch(h.Binary.Stderr(), -1) {
		starts[m[1]] = m[2]
	}
	if len(starts) != 2 || starts["42"] == starts["99"] {
		t.Errorf("start_lsn by pk = %v; want two different ones", starts)
	}
}

// Streams waiting for their turn must not hold up a shutdown.
func Test23ShutdownWithWaitingStreams(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	grantLists(h.Auth)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h.Auth.SetSnapshot(func(string) json.RawMessage { <-release; return nil })

	const streams = 30
	statuses := make(chan int, streams)
	for i := range streams {
		go func() {
			code, _ := rawHandshake(ctx, h.Binary.BaseURL(), "todo_lists/"+strconv.Itoa(i+1), "tok")
			statuses <- code
		}()
	}
	waitForOpens(t, h, 10)
	time.Sleep(500 * time.Millisecond) // the other 20 are waiting by now

	if err := h.Binary.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	h.Binary.WaitForStderr(t, "shutdown complete", 4*time.Second)
	for range streams {
		if code := <-statuses; code != http.StatusServiceUnavailable {
			t.Errorf("status = %d; want 503", code)
		}
	}
}

func waitForOpens(t *testing.T, h *Harness, n int64) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); h.Auth.OpenCount() < n; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d snapshots requested; want %d", h.Auth.OpenCount(), n)
		}
	}
}

// Two instances behind a balancer: both stream every change, and stopping one
// moves only its own clients.
func Test23TwoInstances(t *testing.T) {
	t.Parallel()
	pg, auth := NewPG(t), NewMockAuth(t)
	grantLists(auth)
	auth.SetSnapshot(func(ch string) json.RawMessage { return listSnapshot(t, pg, ch) })
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	mustExec(ctx, t, pg, "INSERT INTO todo_lists (id, title) VALUES (1, 'start')")

	type stream struct {
		events <-chan SSEEvent
		errCh  <-chan error
	}
	connect := func(b *Binary) stream {
		events, errCh, closeFn := NewClient(b.BaseURL()).Connect(ctx, "todo_lists/1", "tok")
		t.Cleanup(closeFn)
		return stream{events, errCh}
	}
	// next fails if the stream ended or anything but typ came first.
	next := func(s stream, typ, title string) {
		t.Helper()
		select {
		case ev, ok := <-s.events:
			if !ok || ev.Type != typ || !strings.Contains(string(ev.Data), `"`+title+`"`) {
				t.Fatalf("got %q %s (open: %t); want %q with %q", ev.Type, ev.Data, ok, typ, title)
			}
		case err := <-s.errCh:
			t.Fatalf("client error: %v", err)
		case <-ctx.Done():
			t.Fatalf("no %q with %q", typ, title)
		}
	}
	rename := func(title string) {
		t.Helper()
		mustExec(ctx, t, pg, "UPDATE todo_lists SET title = $1 WHERE id = 1", title)
	}

	first := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	second := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	first.WaitForReplication(t, 15*time.Second)
	second.WaitForReplication(t, 15*time.Second)
	moving, staying := connect(first), connect(second)
	next(moving, "initial_data", "start")
	next(staying, "initial_data", "start")

	rename("both")
	next(moving, "tx", "both")
	next(staying, "tx", "both")

	if err := first.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	next(moving, "shutdown", "service_restart")
	rename("between")
	next(staying, "tx", "between") // so it cannot follow the new snapshot too
	moving = connect(second)
	next(moving, "initial_data", "between")

	rename("after")
	next(moving, "tx", "after")
	next(staying, "tx", "after")
}

// An instance that gets no replication slot waits for one and disturbs nobody.
func Test23NoFreeSlot(t *testing.T) {
	t.Parallel()
	pg, auth := NewPG(t), NewMockAuth(t)
	grantLists(auth)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	ready := func(b *Binary) bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.BaseURL()+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}

	first := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	first.WaitForReplication(t, 15*time.Second)
	events, errCh, closeFn := NewClient(first.BaseURL()).Connect(ctx, "todo_lists/1", "tok")
	defer closeFn()
	for i := range 9 { // max_replication_slots is 10
		pg.CreateLogicalSlot(t, "taken_"+strconv.Itoa(i), false)
	}

	second := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	second.WaitForStderr(t, "all replication slots are in use", 10*time.Second)
	if ready(second) {
		t.Error("healthy without a slot")
	}
	mustExec(ctx, t, pg, "INSERT INTO todo_lists (id, title) VALUES (1, 'x')")
	awaitEvent(t, events, errCh, "tx", 10*time.Second)

	pg.DropSlot(t, "taken_0")
	second.WaitForReplication(t, 15*time.Second)
	for deadline := time.Now().Add(5 * time.Second); !ready(second); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("not healthy with a slot")
		}
	}
}
