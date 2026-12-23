//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

// pgoutput prints values by the settings of the session, which a database can
// change. Walera must not depend on them.
func Test25ServerSettingsDoNotChangeValues(t *testing.T) {
	t.Parallel()
	pg := NewPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, sql := range []string{
		"ALTER DATABASE walera_test SET datestyle = 'SQL, DMY'",
		"ALTER DATABASE walera_test SET intervalstyle = 'postgres_verbose'",
		"ALTER DATABASE walera_test SET timezone = 'Asia/Tokyo'",
		"ALTER DATABASE walera_test SET bytea_output = 'escape'",
		"ALTER DATABASE walera_test SET extra_float_digits = 0",
		"ALTER DATABASE walera_test SET client_encoding = 'LATIN1'",
		"CREATE TABLE samples (id int PRIMARY KEY, ts timestamp, tz timestamptz, d date, b bytea, i interval, i2 interval, i0 interval, f float8, s text)",
		"ALTER PUBLICATION cdc_sse_streamer ADD TABLE samples",
	} {
		if err := pg.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}

	auth := NewMockAuth(t)
	auth.SetMap("tok", "u", []string{"samples"}, map[string][]string{"samples": {"id", "ts", "tz", "d", "b", "i", "i2", "i0", "f", "s"}})
	// The URL's own settings must not win either.
	bin := SpawnBinary(t, pg.DSN+"&DateStyle=German", pg.ReplicationDSN(), auth.URL())
	bin.WaitForReplication(t, 15*time.Second)
	events, errCh, closeFn := NewClient(bin.BaseURL()).Connect(ctx, "samples/1", "tok")
	defer closeFn()

	// The escape keeps the INSERT itself out of client_encoding.
	if err := pg.Exec(ctx, `INSERT INTO samples VALUES (1, '2026-02-01 03:04:05.5', '2026-02-01 03:04:05+02', '2026-02-01', '\x00ff',
		'1 year 2 mons -3 days -04:05:06.7', '25:00:00', '0', 0.1::float8 + 0.2::float8, U&'caf\00E9')`); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-events:
		var tx struct {
			Changes []struct{ Data map[string]any }
		}
		if err := json.Unmarshal(ev.Data, &tx); err != nil || len(tx.Changes) != 1 {
			t.Fatalf("got %s %s (%v)", ev.Type, ev.Data, err)
		}
		want := map[string]any{
			"id": 1.0, "ts": "2026-02-01T03:04:05.5Z", "tz": "2026-02-01T01:04:05Z", "d": "2026-02-01", "b": "AP8=",
			"i": "P1Y2M-3DT-4H-5M-6.7S", "i2": "PT25H", "i0": "PT0S", "f": 0.30000000000000004, "s": "café",
		}
		if got := tx.Changes[0].Data; !reflect.DeepEqual(got, want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
	case err := <-errCh:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatalf("no change arrived; stderr:\n%s", bin.Stderr())
	}
}

// A SQL_ASCII database takes any bytes, and PostgreSQL cannot convert them to
// UTF-8: asked to, it ends the replication.
func Test25SQLASCIIDatabase(t *testing.T) {
	t.Parallel()
	pg := NewPG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustExec(ctx, t, pg, "CREATE DATABASE ascii ENCODING 'SQL_ASCII' TEMPLATE template0 LOCALE 'C'")
	mustExec(ctx, t, pg, "ALTER DATABASE ascii SET client_encoding = 'UTF8'")
	pg.DSN = strings.Replace(pg.DSN, "/walera_test", "/ascii", 1)
	mustExec(ctx, t, pg, "CREATE TABLE samples (id int PRIMARY KEY, s text)")
	mustExec(ctx, t, pg, "CREATE PUBLICATION cdc_sse_streamer FOR TABLE samples")

	auth := NewMockAuth(t)
	auth.SetMap("tok", "u", []string{"samples"}, map[string][]string{"samples": {"id", "s"}})
	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	bin.WaitForReplication(t, 15*time.Second)
	events, errCh, closeFn := NewClient(bin.BaseURL()).Connect(ctx, "samples/all", "tok")
	defer closeFn()

	mustExec(ctx, t, pg, `INSERT INTO samples VALUES (1, E'caf\xff')`)
	mustExec(ctx, t, pg, "INSERT INTO samples VALUES (2, 'next')")
	for _, want := range []string{"caf\uFFFD", "next"} {
		p := decodeTxPayload(t, awaitEvent(t, events, errCh, "tx", 20*time.Second).Data)
		if got := p.Changes[0].Data["s"]; got != want {
			t.Errorf("s = %q; want %q", got, want)
		}
	}
}
