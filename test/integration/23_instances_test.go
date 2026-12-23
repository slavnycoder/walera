//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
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
	conn, err := pgx.Connect(ctx, h.PG.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background()) //nolint:errcheck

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

	var before string
	if err := conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&before); err != nil {
		t.Fatal(err)
	}
	mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (99, 'during the wait')")
	awaitEvent(t, events, errCh, "tx", 10*time.Second)
	answer()

	h.Binary.WaitForStderr(t, `"pk":"42","start_lsn":`, 10*time.Second)
	start := regexp.MustCompile(`"pk":"42","start_lsn":"([^"]+)"`).FindStringSubmatch(h.Binary.Stderr())[1]
	got, err := pglogrepl.ParseLSN(start)
	if err != nil {
		t.Fatal(err)
	}
	if want, err := pglogrepl.ParseLSN(before); err != nil || got < want {
		t.Errorf("start_lsn = %s; want at least %s, reached during the wait (%v)", start, before, err)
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
