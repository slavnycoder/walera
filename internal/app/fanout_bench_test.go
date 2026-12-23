package app

import (
	"context"
	"fmt"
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
	order := wal.Change{Schema: "public", Table: "orders", Op: wal.OpUpdate, PK: "42", PKCol: "id", Changed: map[string]any{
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
					Logger: zerolog.Nop(), Metrics: metrics.New(), Encoder: sse.NewEncoder(defaultHTTP().MaxPayloadBytes),
				})
				frames := 0
				for i := range size.subs {
					grant, err := auth.ParseWhitelist(fmt.Appendf(nil, benchGrant, i%size.grants)) // each stream parses its own
					if err != nil {
						b.Fatal(err)
					}
					sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: "orders"})
					sub.WireSendFunc(func([]byte) bool { frames++; return true })
					sub.Activate(grant.Filter)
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
