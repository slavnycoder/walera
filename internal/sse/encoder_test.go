package sse

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/walera/walera/internal/wal"
)

var fixedCommitTS = time.Date(2026, 5, 15, 12, 30, 45, 123456789, time.UTC)

func buildTx(commitLSN pglogrepl.LSN, txID uint32, changes []wal.Change) wal.Tx {
	return wal.Tx{
		ID:        txID,
		CommitLSN: commitLSN,
		CommitTS:  fixedCommitTS,
		Changes:   changes,
	}
}

// The whole frame, byte for byte: HTML in values is escaped, and a transaction
// without changes still has the key.
func TestEncoder_FrameBytes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		changes []wal.Change
		want    string
	}{
		{"insert_update_delete", []wal.Change{
			{Schema: "public", Table: "orders", Op: wal.OpInsert, PK: "1", PKCol: "id", Data: map[string]any{"note": "<b>&\n", "id": "1"}},
			{Schema: "public", Table: "orders", Op: wal.OpUpdate, PK: "1", PKCol: "id", Data: map[string]any{"paid": nil, "qty": 3}},
			{Schema: "public", Table: "items", Op: wal.OpDelete, PK: "7", PKCol: "id"},
		}, `[{"op":"insert","table":"orders","pk":"1","data":{"id":"1","note":"\u003cb\u003e\u0026\n"}},` +
			`{"op":"update","table":"orders","pk":"1","data":{"paid":null,"qty":3}},` +
			`{"op":"delete","table":"items","pk":"7"}]`},
		{"no_changes", nil, `[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := "event: tx\nid: 4294967295\ndata: " +
				`{"tx_id":4294967295,"commit_ts":"2026-05-15T12:30:45.123456789Z","changes":` + tc.want + "}\n\n"
			got, tooLarge := NewEncoder(len(want)).Encode(buildTx(0x100, math.MaxUint32, tc.changes))
			if string(got) != want || tooLarge {
				t.Errorf("Encode = %q, %v\nwant     %q", got, tooLarge, want)
			}
			if got, tooLarge := NewEncoder(len(want) - 1).Encode(buildTx(0x100, math.MaxUint32, tc.changes)); got != nil || !tooLarge {
				t.Errorf("one byte over the cap: Encode = %q, %v; want nil, true", got, tooLarge)
			}
		})
	}
}

func TestErrorFrame(t *testing.T) {
	t.Parallel()
	for reason, want := range map[string]string{
		"slow_consumer": "event: error\ndata: {\"reason\":\"slow_consumer\"}\n\n",
		`a"b`:           "event: error\ndata: {\"reason\":\"a\\\"b\"}\n\n",
	} {
		if got := string(errorFrame(reason)); got != want {
			t.Errorf("errorFrame(%q) = %q; want %q", reason, got, want)
		}
	}
}

func TestConstantFrames(t *testing.T) {
	t.Parallel()
	if got, want := string(heartbeatBytes), ":\n\n"; got != want {
		t.Errorf("heartbeat = %q; want %q", got, want)
	}
	if got, want := string(shutdownBytes), "event: shutdown\ndata: {\"reason\":\"service_restart\"}\n\n"; got != want {
		t.Errorf("shutdown = %q; want %q", got, want)
	}
}

// An empty tx frame would hide the transaction; reporting overflow ends the stream.
func TestEncoder_UnencodableValueIsNotSent(t *testing.T) {
	t.Parallel()
	tx := buildTx(pglogrepl.LSN(0x100), 7, []wal.Change{
		{Table: "users", Op: wal.OpInsert, PK: "1", Data: map[string]any{"score": math.NaN()}},
	})
	if out, overflow := NewEncoder(1 << 20).Encode(tx); out != nil || !overflow {
		t.Errorf("Encode = %q, %v; want nil, true", out, overflow)
	}
}

func TestInitialDataFrame(t *testing.T) {
	t.Parallel()
	got := string(initialDataFrame(json.RawMessage("{\n  \"k\": 1,\n  \"v\": [1, 2]\n}")))
	if want := "event: initial_data\ndata: {\"k\":1,\"v\":[1,2]}\n\n"; got != want {
		t.Errorf("initialDataFrame = %q; want %q", got, want)
	}
	for _, raw := range []string{"", "null", "  null  ", "{not json"} {
		if got := initialDataFrame(json.RawMessage(raw)); got != nil {
			t.Errorf("initialDataFrame(%q) = %q; want nil", raw, got)
		}
	}
}
