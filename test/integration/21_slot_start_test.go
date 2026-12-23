//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/wal"
	"github.com/walera/walera/internal/walconn"
)

// Test21CommitAtSlotStart: slot creation waits for the running transactions
// twice. One begun during the second wait can commit exactly where the slot
// starts, and a stream opened at CurrentLSN must still receive it.
//
// The reader runs in this process because only its callback can commit before
// START_REPLICATION.
func Test21CommitAtSlotStart(t *testing.T) {
	t.Parallel()
	pg := NewPG(t)
	// PostgreSQL's own WAL records can take the place at the slot's start.
	const attempts = 5
	for i := range attempts {
		if commitAtSlotStart(t, pg, 3*i) {
			return
		}
		t.Logf("attempt %d: the commit did not land at the slot's start", i+1)
	}
	t.Fatalf("no commit landed at the slot's start in %d attempts: nothing was tested", attempts)
}

// commitAtSlotStart reports whether the commit landed exactly at the slot's
// start. It uses three list ids after base.
func commitAtSlotStart(t *testing.T, pg *PG, base int) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	begin := func(id int) (tx pgx.Tx, xid string) {
		conn, err := pgx.Connect(ctx, pg.DSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		if tx, err = conn.Begin(ctx); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRow(ctx, "INSERT INTO todo_lists (id, title) VALUES ($1, 'x') RETURNING pg_current_xact_id()::text", base+id).Scan(&xid); err != nil {
			t.Fatal(err)
		}
		return tx, xid
	}
	// commitOnceAwaited commits tx when slot creation is waiting for it.
	commitOnceAwaited := func(tx pgx.Tx, xid string, before func()) {
		for awaited := false; !awaited; time.Sleep(20 * time.Millisecond) {
			if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND transactionid::text = $1)", xid).Scan(&awaited); err != nil {
				t.Fatal(err)
			}
		}
		before()
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}

	var start pglogrepl.LSN
	var slotStart pglogrepl.LSN
	last := make(chan pgx.Tx, 1)
	cfg := wal.Defaults()
	cfg.ReplicationDSN = walconn.ReplicationDSN(pg.ReplicationDSN())
	cfg.PublicationName = "cdc_sse_streamer"
	var reader *wal.Reader
	reader, txCh := wal.New(cfg, wal.Deps{
		Logger: zerolog.Nop(),
		OnSlotCreated: func() {
			start = reader.CurrentLSN()
			if !reader.Connected() {
				t.Error("not connected in OnSlotCreated; the streams it drops would be refused when they come back")
			}
			select {
			case tx := <-last:
				if err := tx.QueryRow(ctx, "SELECT confirmed_flush_lsn FROM pg_replication_slots").Scan(&slotStart); err != nil {
					t.Error(err)
				}
				if err := tx.Commit(ctx); err != nil {
					t.Error(err)
				}
			case <-ctx.Done():
			}
		},
	})

	a, aXID := begin(1)
	done := make(chan struct{})
	go func() { defer close(done); _ = reader.Run(ctx) }()
	defer func() { cancel(); <-done }() // the next attempt needs the slot gone
	var b pgx.Tx
	var bXID string
	commitOnceAwaited(a, aXID, func() { b, bXID = begin(2) })
	commitOnceAwaited(b, bXID, func() {
		c, _ := begin(3)
		last <- c
	})

	select {
	case tx := <-txCh:
		if tx.CommitLSN <= start {
			t.Errorf("CommitLSN = %s, CurrentLSN at slot creation = %s; a new stream would skip this transaction", tx.CommitLSN, start)
		}
		return tx.CommitLSN == slotStart
	case <-ctx.Done():
		t.Fatal("the transaction was not streamed")
		return false
	}
}
