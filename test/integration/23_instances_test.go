//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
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
	var now, peak atomic.Int64
	h.Auth.SetSnapshot(func(string) json.RawMessage {
		n := now.Add(1)
		defer now.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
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
	if p := peak.Load(); p > 10 {
		t.Errorf("%d snapshots requested at once; want at most 10", p)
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
	for deadline := time.Now().Add(10 * time.Second); h.Auth.OpenCount() < 10; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d snapshots requested; want 10", h.Auth.OpenCount())
		}
	}
	time.Sleep(500 * time.Millisecond) // the other 20 are waiting by now

	if err := h.Binary.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	deadline := time.After(4 * time.Second)
	for range streams {
		select {
		case code := <-statuses:
			if code != http.StatusServiceUnavailable {
				t.Errorf("status = %d; want 503", code)
			}
		case <-deadline:
			t.Fatal("streams still unanswered 4s after SIGTERM")
		}
	}
	h.Binary.WaitForStderr(t, "shutdown complete", 3*time.Second)
}
