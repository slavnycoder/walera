//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// jsState is one line of clients/js/client/test/e2e.ts: a store after a change,
// or the confirmation of synced().
type jsState struct {
	List, State, Reason, Synced string
	HTTPStatus                  int
	Titles, Tasks               []string
}

// The published client against a real server, through everything that can
// interrupt a stream.
func Test22JSClient(t *testing.T) {
	t.Parallel()
	const client = "../../clients/js/client/"
	const stripTypes = "--experimental-strip-types" // older versions reject the flag
	if out, err := exec.Command("node", stripTypes, "--version").CombinedOutput(); err != nil {
		t.Fatalf("this test needs Node.js 22.6 or later in PATH: %v\n%s", err, out)
	}
	// go test caches a pass and cannot see what Node reads; opening the
	// directories makes it notice an edited client.
	for _, dir := range []string{"src", "test"} {
		if _, err := os.ReadDir(client + dir); err != nil {
			t.Fatal(err)
		}
	}

	h := NewHarness(t)
	grantLists(h.Auth)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Two transactions: one with both lists would itself be a multi_root.
	mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (1, 'one')")
	mustExec(ctx, t, h.PG, "INSERT INTO todo_lists (id, title) VALUES (2, 'two')")
	mustExec(ctx, t, h.PG, "INSERT INTO tasks (id, todo_list_id, title) VALUES (7, 1, 'task')")
	h.Auth.SetSnapshot(func(ch string) json.RawMessage { return listSnapshot(t, h.PG, ch) })

	cmd := exec.CommandContext(ctx, "node", stripTypes, "--no-warnings",
		client+"test/e2e.ts", h.Binary.BaseURL(), "tok", "1", "2")
	stderr := &syncBuffer{}
	cmd.Stderr = stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); _ = cmd.Wait() }()

	out := json.NewDecoder(stdout)
	last := map[string]jsState{}
	// await reads until every condition has held for the latest states at once.
	// The context kills Node, which ends a blocked read.
	await := func(what string, done func() bool) {
		t.Helper()
		for !done() {
			var s jsState
			if err := out.Decode(&s); err != nil {
				ctxErr := ctx.Err() // before our own cancel
				cancel()
				_ = cmd.Wait() // for the complete stderr
				t.Fatalf("%s: reading from the client: %v (test context: %v); last states: %+v; stderr:\n%s", what, err, ctxErr, last, stderr)
			}
			last[s.List+s.Synced] = s
		}
	}
	shows := func(list, state string, titles, tasks []string) bool {
		s := last[list]
		return s.State == state && slices.Equal(s.Titles, titles) && slices.Equal(s.Tasks, tasks)
	}

	await("first snapshot", func() bool {
		return shows("1", "live", []string{"one"}, []string{"task"}) && shows("2", "live", []string{"two"}, nil)
	})

	conn, err := pgx.Connect(ctx, h.PG.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx) //nolint:errcheck
	snapshots := h.Auth.OpenCount()
	var txID string
	if err := conn.QueryRow(ctx, "UPDATE todo_lists SET title = 'renamed' WHERE id = 1 RETURNING pg_current_xact_id()::text").Scan(&txID); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintln(stdin, txID); err != nil {
		t.Fatal(err)
	}
	await("synced", func() bool { return last[txID].Synced == txID })
	if !shows("1", "live", []string{"renamed"}, []string{"task"}) {
		t.Errorf("after synced(): %+v; want the change on screen", last["1"])
	}
	if got := h.Auth.OpenCount(); got != snapshots {
		t.Errorf("synced() took %d snapshots; want the change from the stream (it falls back to a snapshot after 5 s, so the machine may be too slow)", got-snapshots)
	}

	// A task reaches the list through a transaction that touches the list too.
	snapshots = h.Auth.OpenCount()
	mustExec(ctx, t, h.PG, `UPDATE todo_lists SET title = title WHERE id = 1;
		INSERT INTO tasks (id, todo_list_id, title) VALUES (8, 1, 'added')`)
	await("inserted task", func() bool { return shows("1", "live", []string{"renamed"}, []string{"task", "added"}) })
	mustExec(ctx, t, h.PG, `UPDATE todo_lists SET title = title WHERE id = 1;
		DELETE FROM tasks WHERE id = 8`)
	await("deleted task", func() bool { return shows("1", "live", []string{"renamed"}, []string{"task"}) })
	if got := h.Auth.OpenCount(); got != snapshots {
		t.Errorf("a task inserted and deleted took %d snapshots; want both from the stream", got-snapshots)
	}

	// Sent as one query, so both statements share a transaction.
	mustExec(ctx, t, h.PG, `UPDATE tasks SET todo_list_id = 2 WHERE id = 7;
		UPDATE todo_lists SET title = title WHERE id IN (1, 2)`)
	await("moved task", func() bool {
		return shows("1", "live", []string{"renamed"}, nil) && shows("2", "live", []string{"two"}, []string{"task"})
	})

	mustExec(ctx, t, h.PG, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name LIKE 'walera%'")
	mustExec(ctx, t, h.PG, "UPDATE todo_lists SET title = 'missed' WHERE id = 2")
	gaps := map[string]bool{}
	await("replication gap", func() bool {
		for _, list := range []string{"1", "2"} {
			gaps[list] = gaps[list] || last[list].State == "stale" && last[list].Reason == "replication_gap"
		}
		return gaps["1"] && gaps["2"] && shows("1", "live", []string{"renamed"}, nil) && shows("2", "live", []string{"missed"}, []string{"task"})
	})

	h.Auth.Revoke("usr")
	await("revoked", func() bool { return shows("1", "stopped", nil, nil) && shows("2", "stopped", nil, nil) })
	for _, list := range []string{"1", "2"} {
		if s := last[list]; s.Reason != "http_error" || s.HTTPStatus != http.StatusUnauthorized {
			t.Errorf("revoked: %+v; want http_error with status 401", s)
		}
	}

	_ = stdin.Close() // the program exits
	if err := cmd.Wait(); err != nil || stderr.String() != "" {
		t.Errorf("the client: %v; want a clean exit and nothing on stderr:\n%s", err, stderr)
	}
}
