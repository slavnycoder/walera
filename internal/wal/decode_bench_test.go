package wal

import (
	"context"
	"fmt"
	"strings"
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
			txBld, relCache := &txBuilder{}, newRelationCache(nil)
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

// BenchmarkDecodeTypes maps one value of each type that costs more than a copy.
func BenchmarkDecodeTypes(b *testing.B) {
	for _, tc := range []struct {
		name string
		oid  uint32
		raw  string
	}{
		{"int4", pgtype.Int4OID, "123456"},
		{"timestamptz", pgtype.TimestamptzOID, "2026-12-23 18:15:42.123456+00"},
		{"jsonb 64KB", pgtype.JSONBOID, `{"text": "` + strings.Repeat("a", 64<<10) + `"}`},
		{"bytea 64KB", pgtype.ByteaOID, `\x` + strings.Repeat("ab", 64<<10)},
		{"int4[] 1000", pgtype.Int4ArrayOID, "{1" + strings.Repeat(",123456", 999) + "}"},
		{"text[] 1000", pgtype.TextArrayOID, "{a" + strings.Repeat(`,"b c"`, 999) + "}"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			raw := []byte(tc.raw)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := mapValue(tc.oid, raw, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
