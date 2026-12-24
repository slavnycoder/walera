//go:build integration

package integration

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A second root counts even when its row has a date RFC 3339 cannot express.
func Test31SecondRootWithUnusualDate(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	h.Auth.SetMap("tok", "u", []string{"lists", "items"}, map[string][]string{"lists": {"id", "due"}, "items": {"id", "note"}})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustExec(ctx, t, h.PG, `CREATE TABLE lists (id int PRIMARY KEY, due timestamptz);
		CREATE TABLE items (id int PRIMARY KEY, note text);
		INSERT INTO lists VALUES (1), (2);
		ALTER PUBLICATION cdc_sse_streamer ADD TABLE lists, items`)

	events, errCh, closeFn := h.Client.Connect(ctx, "lists/1", "tok")
	defer closeFn()
	mustExec(ctx, t, h.PG, "UPDATE lists SET due = '0044-03-15 00:00:00+00 BC' WHERE id = 1")
	if ev := awaitEvent(t, events, errCh, "tx", 20*time.Second); !strings.Contains(string(ev.Data), `"due":"0044-03-15 00:00:00+00 BC"`) {
		t.Errorf("tx = %s; want the date as text", ev.Data)
	}
	mustExec(ctx, t, h.PG, `BEGIN;
		UPDATE lists SET due = now() WHERE id = 1;
		UPDATE lists SET due = '10000-01-01 00:00:00+00' WHERE id = 2;
		INSERT INTO items VALUES (9, 'private to list 2');
		COMMIT`)
	if ev := awaitEvent(t, events, errCh, "error", 20*time.Second); !strings.Contains(string(ev.Data), "multi_root") {
		t.Errorf("error = %s; want multi_root", ev.Data)
	}
}

// The column of another index must not pass for the primary key.
func Test31ReplicaIdentityUsingIndex(t *testing.T) {
	t.Parallel()
	h := NewHarness(t)
	h.Auth.SetMap("tok", "u", []string{"members"}, map[string][]string{"members": {"id", "name"}})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustExec(ctx, t, h.PG, `CREATE TABLE members (id int PRIMARY KEY, name text, email text NOT NULL UNIQUE);
		ALTER PUBLICATION cdc_sse_streamer ADD TABLE members`)

	events, errCh, closeFn := h.Client.Connect(ctx, "members/all", "tok")
	defer closeFn()
	mustExec(ctx, t, h.PG, "INSERT INTO members VALUES (1, 'ann', 'hidden-1@example.com')")
	awaitEvent(t, events, errCh, "tx", 20*time.Second)
	// Changed while Walera runs, then back: only the row in between is skipped.
	mustExec(ctx, t, h.PG, "ALTER TABLE members REPLICA IDENTITY USING INDEX members_email_key")
	mustExec(ctx, t, h.PG, "INSERT INTO members VALUES (2, 'bob', 'hidden-2@example.com')")
	mustExec(ctx, t, h.PG, "ALTER TABLE members REPLICA IDENTITY DEFAULT")
	mustExec(ctx, t, h.PG, "INSERT INTO members VALUES (3, 'cid', 'hidden-3@example.com')")
	if ev := awaitEvent(t, events, errCh, "tx", 20*time.Second); !strings.Contains(string(ev.Data), `"pk":"3"`) || strings.Contains(string(ev.Data), "hidden") {
		t.Errorf("tx = %s; want row 3 without its email", ev.Data)
	}
}
