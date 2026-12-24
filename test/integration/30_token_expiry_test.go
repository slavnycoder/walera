//go:build integration

package integration

import (
	"context"
	"net/http"
	"testing"
	"time"
)

// The token is needed only to open: the stream outlives it.
func Test30TokenExpiry(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	h.Auth.SetMap("test-token", "test-user", []string{"users"}, map[string][]string{"users": {"id", "email"}})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	events, errCh, closeFn := h.Client.Connect(ctx, "users/42", "test-token")
	defer closeFn()
	for h.Auth.RequestCount() < 1 && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}

	h.Auth.ExpireToken("test-token")
	for base := h.Auth.RequestCount(); h.Auth.RequestCount() < base+2 && ctx.Err() == nil; {
		time.Sleep(50 * time.Millisecond) // two re-checks, TTL 1 s
	}
	if err := h.PG.Exec(ctx, "INSERT INTO users (id, email, name) VALUES (42, 'a@b.c', 'Alice')"); err != nil {
		t.Fatal(err)
	}
	if p := readTxEvent(ctx, t, h, events, errCh); len(p.Changes) != 1 || p.Changes[0].PK != "42" {
		t.Errorf("changes = %+v; want the inserted row", p.Changes)
	}
	if status, _ := rawHandshake(ctx, h.Binary.BaseURL(), "users/42", "test-token"); status != http.StatusUnauthorized {
		t.Errorf("a new stream with the expired token: status = %d; want 401", status)
	}
}
