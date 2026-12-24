package sse

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/walera/walera/internal/wal"
)

func BenchmarkEncodeTx(b *testing.B) {
	row := map[string]any{"id": "42", "status": "pending", "total_cents": "10000", "version": 7, "updated_at": "2026-12-23T18:15:42.123456Z"}
	wide := map[string]any{"id": "42", "doc": json.RawMessage(`{"text":"` + strings.Repeat("a", 1<<20) + `"}`)}
	for _, tc := range []struct {
		name    string
		changes int
		data    map[string]any
	}{{"one small row", 1, row}, {"10000 small rows", 10_000, row}, {"a row of 1 MB", 1, wide}} {
		b.Run(tc.name, func(b *testing.B) {
			tx := wal.Tx{ID: 1}
			for i := range tc.changes {
				tx.Changes = append(tx.Changes, wal.Change{Table: "orders", Op: wal.OpUpdate, PK: fmt.Sprint(i), Data: tc.data})
			}
			b.ReportAllocs()
			for b.Loop() {
				frame, tooLarge := EncodeTx(tx, 10<<20)
				if tooLarge {
					b.Fatal("the frame is too large")
				}
				b.SetBytes(int64(len(frame)))
			}
		})
	}
}
