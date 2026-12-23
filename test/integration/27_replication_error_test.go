//go:build integration

package integration

import (
	"context"
	"strings"
	"testing"
	"time"
)

// PostgreSQL can end the replication, or skip changes, on a connection that
// stays open. Walera must reconnect by itself.
func Test27ReplicationErrorReconnects(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	h.Auth.SetMap("tok", "u", []string{"users"}, map[string][]string{"users": {"id", "email"}})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	expectGap := func(stmts ...string) {
		t.Helper()
		events, errCh, closeFn := h.Client.Connect(ctx, "users/1", "tok")
		defer closeFn()
		for _, sql := range stmts {
			mustExec(ctx, t, h.PG, sql)
		}
		if ev := awaitEvent(t, events, errCh, "error", 20*time.Second); !strings.Contains(string(ev.Data), "replication_gap") {
			t.Fatalf("error = %s; want replication_gap", ev.Data)
		}
	}
	// The setting holds from the next connection on and must not hide the warning
	// that a dropped publication gives since PostgreSQL 18. Before, it was an error.
	expectGap("ALTER DATABASE walera_test SET client_min_messages = 'error'",
		"SELECT pg_cancel_backend(active_pid) FROM pg_replication_slots")
	expectGap("DROP PUBLICATION cdc_sse_streamer",
		"INSERT INTO users (id, email) VALUES (2, 'b@example.com')")

	mustExec(ctx, t, h.PG, "CREATE PUBLICATION cdc_sse_streamer FOR TABLE users")
	events, errCh, closeFn := h.Client.Connect(ctx, "users/1", "tok")
	defer closeFn()
	mustExec(ctx, t, h.PG, "INSERT INTO users (id, email) VALUES (1, 'a@example.com')")
	awaitEvent(t, events, errCh, "tx", 20*time.Second)
}
