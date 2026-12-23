//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// PostgreSQL 19 needs no wal_level = logical: it raises replica, its default,
// by itself while a logical slot exists.
func Test24DefaultWALLevel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pg := NewPG(t, "-c", "wal_level=replica")
	conn, err := pgx.Connect(ctx, pg.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background()) //nolint:errcheck
	var level string
	var version int
	if err := conn.QueryRow(ctx,
		"SELECT current_setting('wal_level'), current_setting('server_version_num')::int",
	).Scan(&level, &version); err != nil {
		t.Fatal(err)
	}
	if level != "replica" {
		t.Fatalf("wal_level = %s, want replica", level)
	}
	if version < 190000 {
		t.Skip("needs PostgreSQL 19")
	}

	auth := NewMockAuth(t)
	auth.SetMap("tok", "u", []string{"users"}, map[string][]string{"users": {"id", "email"}})
	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	bin.WaitForReplication(t, 15*time.Second)
	events, errCh, closeFn := NewClient(bin.BaseURL()).Connect(ctx, "users/42", "tok")
	defer closeFn()

	if err := pg.Exec(ctx, "INSERT INTO users (id, email, name) VALUES (42, 'a@b.c', 'Alice')"); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-events:
		if ev.Type != "tx" {
			t.Fatalf("got %q (%s), want tx", ev.Type, ev.Data)
		}
	case err := <-errCh:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatalf("no change arrived; stderr:\n%s", bin.Stderr())
	}
}
