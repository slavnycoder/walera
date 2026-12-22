package wal_test

import (
	"strings"
	"testing"

	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

// JSON has no NaN: a float the encoder rejects would empty the whole transaction.
func TestNonFiniteFloatEncodesToNormalFrame(t *testing.T) {
	t.Parallel()
	v, err := wal.MapValue(wal.OIDFloat8, []byte("NaN"), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := wal.Tx{ID: 7, Changes: []wal.Change{
		{Table: "items", Op: wal.OpInsert, PK: "1", PKCol: "id", Data: map[string]any{"id": 1, "score": v}},
	}}
	frame, _ := sse.NewEncoder(0).Encode(router.Event{Tx: tx})
	want := `"changes":[{"op":"insert","table":"items","pk":"1","data":{"id":1,"score":"NaN"}}]`
	if !strings.Contains(string(frame), want) {
		t.Fatalf("frame %q does not contain %s", frame, want)
	}
}
