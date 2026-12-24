package wal

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/rs/zerolog"
)

// BenchmarkDecodeTx decodes one committed transaction from pgoutput messages.
func BenchmarkDecodeTx(b *testing.B) {
	columns := []testColumn{
		{name: "id", dataType: pgtype.Int8OID, flags: 1}, {name: "title", dataType: pgtype.TextOID}, {name: "done", dataType: pgtype.BoolOID},
		{name: "qty", dataType: pgtype.Int4OID}, {name: "price", dataType: pgtype.NumericOID}, {name: "meta", dataType: pgtype.JSONBOID},
		{name: "updated_at", dataType: pgtype.TimestamptzOID},
	}
	update := encodeUpdateMsg(1, []string{"42", "item 42", "t", "7", "10.50", `{"color": "red", "size": 3}`, "2026-12-23 18:15:42.123456+00"})

	for _, rows := range []int{1, 100} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			ctx := context.Background()
			r := newReaderForTest(nil, zerolog.Nop())
			txBld, relCache := newTxBuilder(), newRelationCache(nil)
			process := func(msg []byte) {
				if err := r.processWALMessage(ctx, msg, txBld, relCache); err != nil {
					b.Fatal(err)
				}
			}
			process(encodeRelationMsg(1, "public", "items", columns))
			begin, commit := encodeBeginMsg(1, 100), encodeCommitMsg(100)

			b.ReportAllocs()
			for b.Loop() {
				process(begin)
				for range rows {
					process(update)
				}
				process(commit)
				if tx := <-r.txCh; len(tx.Changes) != rows {
					b.Fatalf("decoded %d changes, want %d", len(tx.Changes), rows)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		})
	}
}
