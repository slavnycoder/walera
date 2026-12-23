//go:build integration

package integration

import (
	"context"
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

	// Two connections: pg_stat_activity does not change within a transaction.
	var conns [2]*pgx.Conn
	for i := range conns {
		conn, err := pgx.Connect(ctx, pg.DSN)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(context.Background()) //nolint:errcheck
		conns[i] = conn
	}
	tx, err := conns[0].Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "CREATE PUBLICATION cdc_sse_streamer FOR TABLE public.users"); err != nil {
		t.Fatal(err)
	}

	committed := make(chan error, 1)
	go func() {
		for waiting := false; !waiting; time.Sleep(20 * time.Millisecond) {
			if err := conns[1].QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE query LIKE 'CREATE PUBLICATION%' AND wait_event_type = 'Lock')`).Scan(&waiting); err != nil {
				committed <- err
				return
			}
		}
		committed <- tx.Commit(ctx)
	}()

	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL(), WithBootstrapAuto("public.users"))
	if err := <-committed; err != nil {
		t.Fatalf("the other instance: %v", err)
	}
	bin.WaitForReplication(t, 15*time.Second)
}
