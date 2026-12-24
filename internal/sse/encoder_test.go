package sse

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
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

func TestEncoder_TxInsert(t *testing.T) {
	t.Parallel()

	enc := NewEncoder(0)

	tx := buildTx(pglogrepl.LSN(0x16B23A8), 7777, []wal.Change{
		{
			Schema: "public",
			Table:  "users",
			Op:     wal.OpInsert,
			PK:     "42",
			PKCol:  "id",
			Data:   map[string]any{"id": "42", "name": "alice"},
		},
	})

	out, overflow := enc.Encode(tx)
	if overflow {
		t.Fatalf("unexpected overflow=true with cap=0 (disabled)")
	}
	s := string(out)

	if !strings.HasPrefix(s, "event: tx\n") {
		t.Fatalf("frame must start with %q; got %q", "event: tx\n", s[:min(len(s), 32)])
	}
	if !strings.Contains(s, "id: 7777\n") {
		t.Fatalf("frame must contain %q; got: %s", "id: 7777\\n", s)
	}
	if strings.Contains(s, "commit_lsn") {
		t.Fatalf("frame must NOT contain %q (LSN removed from wire); got: %s", "commit_lsn", s)
	}
	if !strings.Contains(s, "data: {") {
		t.Fatalf("frame must contain %q; got: %s", "data: {", s)
	}
	if !strings.HasSuffix(s, "}\n\n") {
		t.Fatalf("frame must end with %q; got tail %q", "}\\n\\n", s[len(s)-min(len(s), 8):])
	}

	const dataPrefix = "data: "
	dataStart := strings.Index(s, dataPrefix)
	if dataStart < 0 {
		t.Fatalf("no data: prefix in frame: %s", s)
	}
	dataStart += len(dataPrefix)
	dataEnd := strings.Index(s[dataStart:], "\n\n")
	if dataEnd < 0 {
		t.Fatalf("no \\n\\n terminator in frame: %s", s)
	}
	payload := s[dataStart : dataStart+dataEnd]

	var got struct {
		TxID     uint32 `json:"tx_id"`
		CommitTS string `json:"commit_ts"`
		Changes  []struct {
			Op    string         `json:"op"`
			Table string         `json:"table"`
			PK    string         `json:"pk"`
			Data  map[string]any `json:"data"`
		} `json:"changes"`
	}
	if err := json.Unmarshal([]byte(payload), &got); err != nil {
		t.Fatalf("data payload is not JSON: %v\npayload=%s", err, payload)
	}
	if got.TxID != 7777 {
		t.Errorf("tx_id = %d; want 7777", got.TxID)
	}
	if _, err := time.Parse(time.RFC3339Nano, got.CommitTS); err != nil {
		t.Errorf("commit_ts %q is not RFC3339Nano parseable: %v", got.CommitTS, err)
	}
	if len(got.Changes) != 1 {
		t.Fatalf("len(changes) = %d; want 1", len(got.Changes))
	}
	if got.Changes[0].Op != "insert" {
		t.Errorf("changes[0].op = %q; want %q", got.Changes[0].Op, "insert")
	}
	if got.Changes[0].Table != "users" {
		t.Errorf("changes[0].table = %q; want %q (bare table name)", got.Changes[0].Table, "users")
	}
	if got.Changes[0].PK != "42" {
		t.Errorf("changes[0].pk = %q; want %q", got.Changes[0].PK, "42")
	}
	if name, _ := got.Changes[0].Data["name"].(string); name != "alice" {
		t.Errorf("changes[0].data.name = %v; want %q", got.Changes[0].Data["name"], "alice")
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

func TestEncoder_RespectsPayloadCap(t *testing.T) {
	t.Parallel()

	enc := NewEncoder(100)
	tx := buildTx(pglogrepl.LSN(0x42), 99, []wal.Change{
		{
			Schema: "public",
			Table:  "users",
			Op:     wal.OpInsert,
			PK:     "1",
			PKCol:  "id",
			Data: map[string]any{
				"id":   "1",
				"name": strings.Repeat("x", 200),
			},
		},
	})

	out, overflow := enc.Encode(tx)
	if !overflow {
		t.Fatalf("expected overflow=true; got overflow=false, len(out)=%d", len(out))
	}
	if out != nil {
		t.Errorf("expected nil bytes on overflow; got %d bytes", len(out))
	}
}

// An empty tx frame would hide the transaction; reporting overflow ends the stream.
func TestEncoder_UnencodableValueIsNotSent(t *testing.T) {
	t.Parallel()
	tx := buildTx(pglogrepl.LSN(0x100), 7, []wal.Change{
		{Table: "users", Op: wal.OpInsert, PK: "1", Data: map[string]any{"score": math.NaN()}},
	})
	if out, overflow := NewEncoder(0).Encode(tx); out != nil || !overflow {
		t.Errorf("Encode = %q, %v; want nil, true", out, overflow)
	}
}

func TestEncoder_BelowCapEncodesNormally(t *testing.T) {
	t.Parallel()

	enc := NewEncoder(10 * 1024 * 1024)
	tx := buildTx(pglogrepl.LSN(0x7), 8, []wal.Change{
		{Schema: "public", Table: "users", Op: wal.OpInsert, PK: "1", PKCol: "id", Data: map[string]any{"id": "1"}},
	})

	out, overflow := enc.Encode(tx)
	if overflow {
		t.Fatalf("unexpected overflow=true for small event under 10 MiB cap")
	}
	if !bytes.HasPrefix(out, []byte("event: tx\n")) {
		t.Errorf("frame must start with %q; got %q", "event: tx\n", out[:min(len(out), 32)])
	}
}

func TestInitialDataFrame(t *testing.T) {
	t.Parallel()

	raw := json.RawMessage(`{"foo":1,"bar":"baz"}`)
	out := initialDataFrame(raw)
	got := string(out)
	want := "event: initial_data\ndata: {\"foo\":1,\"bar\":\"baz\"}\n\n"
	if got != want {
		t.Errorf("initialDataFrame = %q\nwant               %q", got, want)
	}
}

func TestInitialDataFrame_CompactsWhitespace(t *testing.T) {
	t.Parallel()

	raw := json.RawMessage("{\n  \"k\": 1,\n  \"v\": [1, 2]\n}")
	out := initialDataFrame(raw)
	if bytes.Count(out, []byte("\n")) != 3 {
		t.Errorf("frame must contain exactly 3 newlines (event LF + data LF + terminator LF); got %d in %q",
			bytes.Count(out, []byte("\n")), out)
	}
	if !bytes.Contains(out, []byte(`data: {"k":1,"v":[1,2]}`)) {
		t.Errorf("compacted payload missing in frame: %q", out)
	}
}

func TestInitialDataFrame_EmptyAndNull(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		in   json.RawMessage
	}{
		{"nil", nil},
		{"empty", json.RawMessage("")},
		{"null", json.RawMessage("null")},
		{"null_with_space", json.RawMessage("  null  ")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out := initialDataFrame(tc.in)
			if out != nil {
				t.Errorf("frame = %q; want nil (absent payload)", out)
			}
		})
	}
}

func TestInitialDataFrame_MalformedJSONReturnsNil(t *testing.T) {
	t.Parallel()

	out := initialDataFrame(json.RawMessage(`{not json`))
	if out != nil {
		t.Errorf("frame = %q; want nil on malformed JSON", out)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
