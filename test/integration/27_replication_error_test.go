//go:build integration

package integration

import (
	"context"
	"strings"
	"testing"
	"time"
)

// After an ERROR PostgreSQL drops the slot but keeps the connection open, so
// Walera must reconnect by itself.
func Test27ReplicationErrorReconnects(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	h.Auth.SetMap("tok", "u", []string{"users"}, map[string][]string{"users": {"id", "email"}})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	events, errCh, closeFn := h.Client.Connect(ctx, "users/1", "tok")
	defer closeFn()
	// The way to an ERROR that all PostgreSQL versions share: since 18 a dropped
	// publication is only a warning.
	mustExec(ctx, t, h.PG, "SELECT pg_cancel_backend(active_pid) FROM pg_replication_slots")
	if ev := awaitEvent(t, events, errCh, "error", 20*time.Second); !strings.Contains(string(ev.Data), "replication_gap") {
		t.Fatalf("error = %s; want replication_gap", ev.Data)
	}

	events, errCh, closeFn = h.Client.Connect(ctx, "users/1", "tok")
	defer closeFn()
	mustExec(ctx, t, h.PG, "INSERT INTO users (id, email) VALUES (1, 'a@example.com')")
	awaitEvent(t, events, errCh, "tx", 20*time.Second)
}
