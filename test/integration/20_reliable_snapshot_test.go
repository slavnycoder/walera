//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// listSnapshot reads a list and its tasks in one statement, so in one snapshot.
// It runs on the mock's goroutine and must not call t.Fatal.
func listSnapshot(t *testing.T, pg *PG, channel string) json.RawMessage {
	t.Helper()
	_, id, _ := strings.Cut(channel, ":")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, pg.DSN)
	if err != nil {
		t.Errorf("snapshot: connect: %v", err)
		return nil
	}
	defer conn.Close(ctx) //nolint:errcheck
	var out []byte
	if err := conn.QueryRow(ctx, `SELECT json_build_object(
		'todo_lists', (SELECT coalesce(json_agg(l), '[]') FROM todo_lists l WHERE l.id = $1::text::bigint),
		'tasks', (SELECT coalesce(json_agg(k), '[]') FROM tasks k WHERE k.todo_list_id = $1::text::bigint))`,
		id).Scan(&out); err != nil {
		t.Errorf("snapshot: query: %v", err)
		return nil
	}
	return out
}

func grantLists(a *MockAuth) {
	a.SetMap("tok", "usr", []string{"todo_lists", "tasks"}, map[string][]string{
		"todo_lists": {"id", "title"},
		"tasks":      {"id", "todo_list_id", "title"},
	})
}

func mustExec(ctx context.Context, t *testing.T, pg *PG, sql string, args ...any) {
	t.Helper()
	if err := pg.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

func Test20ReliableSnapshot(t *testing.T) {
	t.Parallel()

	t.Run("ChangeWhileBackendAnswers", func(t *testing.T) {
		t.Parallel()
		h := NewHarness(t)
		grantLists(h.Auth)
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (1, 'old')")

		// Transactions are routed in order: once the witness has the row written
		// after the update, the update itself has been routed.
		_, _, closeWitness := h.Client.Connect(ctx, "todo_lists/2", "tok")
		defer closeWitness()
		h.Auth.SetSnapshot(func(ch string, open int64) json.RawMessage {
			snap := listSnapshot(t, h.PG, ch)
			if open == 2 { // 1 was the witness
				for _, sql := range []string{
					"UPDATE todo_lists SET title = 'new' WHERE id = 1",
					"INSERT INTO todo_lists (id, title) VALUES (2, 'witness')",
				} {
					if err := h.PG.Exec(ctx, sql); err != nil {
						t.Errorf("%s: %v", sql, err)
					}
				}
				if _, err := waitForMetric(ctx, t, h.Binary.BaseURL()+"/metrics", "walera_events_sent_total",
					func(v float64) bool { return v >= 1 }, 8*time.Second, 20*time.Millisecond); err != nil {
					t.Error(err)
				}
			}
			return snap
		})

		events, errCh, closeFn := h.Client.Connect(ctx, "todo_lists/1", "tok")
		defer closeFn()
		ev := awaitEvent(t, events, errCh, "initial_data", 15*time.Second)
		if !strings.Contains(string(ev.Data), `"new"`) {
			t.Errorf("initial_data = %s; want the change made during the handshake", ev.Data)
		}
		if got := h.Auth.OpenCount(); got != 3 {
			t.Errorf("snapshot requests = %d; want 3: the witness and two for the stream", got)
		}
	})

	t.Run("QuietRootThenRefreshes", func(t *testing.T) {
		t.Parallel()
		h := NewHarness(t)
		grantLists(h.Auth)
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		h.Auth.SetSnapshot(func(ch string, _ int64) json.RawMessage { return listSnapshot(t, h.PG, ch) })

		events, errCh, closeFn := h.Client.Connect(ctx, "todo_lists/1", "tok")
		defer closeFn()
		awaitEvent(t, events, errCh, "initial_data", 10*time.Second)
		for base := h.Auth.RequestCount(); h.Auth.RequestCount() < base+2; time.Sleep(50 * time.Millisecond) {
			if ctx.Err() != nil {
				t.Fatal("no auth refresh")
			}
		}
		if got := h.Auth.OpenCount(); got != 1 {
			t.Errorf("snapshot requests = %d; want 1, refreshes must not ask for one", got)
		}
	})

	t.Run("MoveBetweenLists", func(t *testing.T) {
		t.Parallel()
		h := NewHarness(t)
		grantLists(h.Auth)
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		// Two transactions: one with both lists would itself be a multi_root.
		mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (1, 'a')")
		mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (2, 'b')")
		mustExec(ctx, t, h.PG, "INSERT INTO tasks (id, todo_list_id, title) VALUES (7, 1, 'moved-task')")
		h.Auth.SetSnapshot(func(ch string, _ int64) json.RawMessage { return listSnapshot(t, h.PG, ch) })

		ev1, err1, close1 := h.Client.Connect(ctx, "todo_lists/1", "tok")
		defer close1()
		ev2, err2, close2 := h.Client.Connect(ctx, "todo_lists/2", "tok")
		defer close2()
		awaitEvent(t, ev1, err1, "initial_data", 10*time.Second)
		awaitEvent(t, ev2, err2, "initial_data", 10*time.Second)

		// Sent as one query, so both statements share a transaction.
		mustExec(ctx, t, h.PG, `UPDATE tasks SET todo_list_id = 2 WHERE id = 7;
			UPDATE todo_lists SET title = title WHERE id IN (1, 2)`)
		for i, s := range []struct {
			ev  <-chan SSEEvent
			err <-chan error
		}{{ev1, err1}, {ev2, err2}} {
			if ev := awaitEvent(t, s.ev, s.err, "error", 10*time.Second); !strings.Contains(string(ev.Data), "multi_root") {
				t.Errorf("list %d: error = %s; want multi_root", i+1, ev.Data)
			}
		}
		for list, want := range map[string]bool{"todo_lists/1": false, "todo_lists/2": true} {
			ev, errCh, closeFn := h.Client.Connect(ctx, list, "tok")
			snap := awaitEvent(t, ev, errCh, "initial_data", 10*time.Second)
			closeFn()
			if got := strings.Contains(string(snap.Data), "moved-task"); got != want {
				t.Errorf("%s has the task = %v; want %v (%s)", list, got, want, snap.Data)
			}
		}
	})

	t.Run("LargeSnapshot", func(t *testing.T) {
		t.Parallel()
		h := NewHarness(t)
		grantLists(h.Auth)
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		// Over 5 MiB of distinct numbers: a lost, repeated or reordered chunk shows.
		seq := make([]int, 800_000)
		for i := range seq {
			seq[i] = i
		}
		blob, _ := json.Marshal(seq)
		h.Auth.SetSnapshot(func(string, int64) json.RawMessage { return blob })

		events, errCh, closeFn := h.Client.Connect(ctx, "todo_lists/1", "tok")
		defer closeFn()
		ev := awaitEvent(t, events, errCh, "initial_data", 20*time.Second)
		if !bytes.Equal(ev.Data, blob) {
			t.Errorf("initial_data (%d bytes) differs from the snapshot sent (%d bytes)", len(ev.Data), len(blob))
		}
	})

	t.Run("ReplicationGap", func(t *testing.T) {
		t.Parallel()
		h := NewHarness(t)
		grantLists(h.Auth)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (1, 'before')")
		h.Auth.SetSnapshot(func(ch string, _ int64) json.RawMessage { return listSnapshot(t, h.PG, ch) })

		events, errCh, closeFn := h.Client.Connect(ctx, "todo_lists/1", "tok")
		defer closeFn()
		awaitEvent(t, events, errCh, "initial_data", 10*time.Second)

		mustExec(ctx, t, h.PG, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name LIKE 'walera%'")
		mustExec(ctx, t, h.PG, "UPDATE todo_lists SET title = 'missed' WHERE id = 1")

		if ev := awaitEvent(t, events, errCh, "error", 20*time.Second); !strings.Contains(string(ev.Data), "replication_gap") {
			t.Fatalf("error = %s; want replication_gap", ev.Data)
		}
		again, errCh2, close2 := h.Client.Connect(ctx, "todo_lists/1", "tok")
		defer close2()
		if ev := awaitEvent(t, again, errCh2, "initial_data", 10*time.Second); !strings.Contains(string(ev.Data), "missed") {
			t.Errorf("initial_data = %s; want the change made during the gap", ev.Data)
		}
		mustExec(ctx, t, h.PG, "UPDATE todo_lists SET title = 'live-again' WHERE id = 1")
		if ev := awaitEvent(t, again, errCh2, "tx", 10*time.Second); !strings.Contains(string(ev.Data), "live-again") {
			t.Errorf("tx = %s; want the next change delivered", ev.Data)
		}
	})

	// Walera listens before its first slot exists; such a stream has a gap too.
	t.Run("SubscribedBeforeFirstSlot", func(t *testing.T) {
		t.Parallel()
		pg := NewPG(t)
		auth := NewMockAuth(t)
		grantLists(auth)
		auth.SetSnapshot(func(ch string, _ int64) json.RawMessage { return listSnapshot(t, pg, ch) })
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		mustExec(ctx, t, pg, "INSERT INTO todo_lists (id, title) VALUES (1, 'before')")

		// Slot creation waits for running transactions that hold an xid.
		conn, err := pgx.Connect(ctx, pg.DSN)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx) //nolint:errcheck
		if _, err := conn.Exec(ctx, "BEGIN; SELECT pg_current_xact_id()"); err != nil {
			t.Fatal(err)
		}

		bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
		events, errCh, closeFn := NewClient(bin.BaseURL()).Connect(ctx, "todo_lists/1", "tok")
		defer closeFn()
		awaitEvent(t, events, errCh, "initial_data", 10*time.Second)

		for waiting := false; !waiting; time.Sleep(20 * time.Millisecond) {
			if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND transactionid = pg_current_xact_id()::xid)").Scan(&waiting); err != nil {
				t.Fatalf("slot creation never waited: %v; stderr:\n%s", err, bin.Stderr())
			}
		}
		healthz := func() int {
			resp, err := http.Get(bin.BaseURL() + "/healthz")
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			return resp.StatusCode
		}
		if got := healthz(); got != http.StatusServiceUnavailable {
			t.Errorf("healthz without a slot = %d; want 503", got)
		}
		if !strings.Contains(bin.Stderr(), "waiting for open transactions") {
			t.Errorf("the wait is not logged; stderr:\n%s", bin.Stderr())
		}

		if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
		if ev := awaitEvent(t, events, errCh, "error", 20*time.Second); !strings.Contains(string(ev.Data), "replication_gap") {
			t.Fatalf("error = %s; want replication_gap", ev.Data)
		}
		bin.WaitForReplication(t, 5*time.Second)
		for deadline := time.Now().Add(5 * time.Second); healthz() != http.StatusOK; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("healthz not 200 after replication started")
			}
		}
	})
}
