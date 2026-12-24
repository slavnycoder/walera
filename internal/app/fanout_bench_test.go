package app

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

const benchGrant = `{"user_id":"u","tables":{
	"orders":["id","customer_name","total_cents","status","created_at","updated_at"],
	"line_items":["id","orders_id","sku","qty","unit_price_cents","updated_at"],
	"grant_%d":["id"]}}`

// BenchmarkFanOut routes one transaction to table streams through the real
// filter and encoder; only the network is left out. Streams with equal grants
// share a frame, so grants is the number of different ones.
func BenchmarkFanOut(b *testing.B) {
	const ts = "2026-12-23T18:15:42.123456Z"
	order := wal.Change{Schema: "public", Table: "orders", Op: wal.OpUpdate, PK: "42", PKCol: "id", Data: map[string]any{
		"id": "42", "customer_name": "customer-42", "total_cents": "10000", "status": "pending", "created_at": ts, "updated_at": ts,
	}}
	item := wal.Change{Schema: "public", Table: "line_items", Op: wal.OpInsert, PK: "7", PKCol: "id", Data: map[string]any{
		"id": "7", "orders_id": "42", "sku": "SKU-7", "qty": 3, "unit_price_cents": "500", "updated_at": ts,
	}}
	nested := []wal.Change{order}
	for range 24 {
		nested = append(nested, item, order)
	}

	for _, changes := range [][]wal.Change{{order}, nested} {
		for _, size := range []struct{ subs, grants int }{{1, 1}, {100, 1}, {1000, 1}, {1000, 10}, {1000, 1000}} {
			b.Run(fmt.Sprintf("changes=%d/subs=%d/grants=%d", len(changes), size.subs, size.grants), func(b *testing.B) {
				bc := router.New(router.Defaults(), router.Deps{
					Logger: zerolog.Nop(), Metrics: metrics.New(), Encoder: sse.NewEncoder(maxPayloadBytes),
				})
				frames := 0
				for i := range size.subs {
					grant, err := auth.ParseWhitelist(fmt.Appendf(nil, benchGrant, i%size.grants)) // each stream parses its own
					if err != nil {
						b.Fatal(err)
					}
					sub := router.NewSubscriber(router.SubscriberConfig{
						Kind: router.KindWildcard, Schema: "public", Table: "orders",
						Send: func([]byte) bool { frames++; return true },
					})
					sub.Activate(grant)
					bc.Register(sub)
				}
				b.ReportAllocs()
				for b.Loop() {
					txCh := make(chan wal.Tx, 1)
					txCh <- wal.Tx{ID: 1, CommitLSN: 1, Changes: changes}
					close(txCh)
					if err := bc.Ingest(context.Background(), txCh); err != nil {
						b.Fatal(err)
					}
				}
				if frames != b.N*size.subs {
					b.Fatalf("delivered %d frames, want %d", frames, b.N*size.subs)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(frames), "ns/frame")
			})
		}
	}
}

// BenchmarkLargeTx routes transactions whose cost must not be multiplied by the
// number of streams: no other stream gets anything meanwhile.
func BenchmarkLargeTx(b *testing.B) {
	change := func(table string, pk int) wal.Change {
		return wal.Change{Schema: "public", Table: table, Op: wal.OpUpdate, PK: strconv.Itoa(pk), PKCol: "id", Data: map[string]any{"id": pk, "a": "x", "b": "y"}}
	}
	var bulk, sameRow []wal.Change
	for i := range 100_000 {
		bulk = append(bulk, change("items", i))
	}
	bulk = append(bulk, change("orders", 42))
	for range 1000 {
		sameRow = append(sameRow, change("orders", 42))
	}
	for _, tc := range []struct {
		name         string
		kind         router.Kind
		table, pk    string
		subs, grants int
		changes      []wal.Change
	}{
		{"over the cap, 20 grants", router.KindWildcard, "items", "", 20, 20, bulk},
		{"100k hidden rows, 1000 viewers of a row", router.KindExact, "orders", "42", 1000, 1, bulk},
		{"a row changed 1000 times, 10000 viewers", router.KindExact, "orders", "42", 10_000, 1, sameRow},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				bc := router.New(router.Defaults(), router.Deps{
					Logger: zerolog.Nop(), Metrics: metrics.New(), Encoder: sse.NewEncoder(maxPayloadBytes),
				})
				for i := range tc.subs {
					grant, err := auth.ParseWhitelist(fmt.Appendf(nil, `{"user_id":"u","tables":{%q:["a"],"grant_%d":[]}}`, tc.table, i%tc.grants))
					if err != nil {
						b.Fatal(err)
					}
					sub := router.NewSubscriber(router.SubscriberConfig{
						Kind: tc.kind, Schema: "public", Table: tc.table, PK: tc.pk, Send: func([]byte) bool { return true },
					})
					sub.Activate(grant)
					bc.Register(sub)
				}
				txCh := make(chan wal.Tx, 1)
				txCh <- wal.Tx{ID: 1, CommitLSN: 1, Changes: tc.changes}
				close(txCh)
				b.StartTimer()
				if err := bc.Ingest(context.Background(), txCh); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
