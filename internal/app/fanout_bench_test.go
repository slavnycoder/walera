package app

import (
	"context"
	"fmt"
	"testing"
	"time"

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

	for _, tx := range []struct {
		name    string
		changes []wal.Change
	}{{"changes=1", []wal.Change{order}}, {"changes=49", nested}} {
		for _, size := range []struct{ subs, grants int }{{1, 1}, {100, 1}, {1000, 1}, {1000, 10}, {1000, 1000}} {
			subs := size.subs
			b.Run(fmt.Sprintf("%s/subs=%d/grants=%d", tx.name, subs, size.grants), func(b *testing.B) {
				bc := router.New(router.Defaults(), router.Deps{
					Logger: zerolog.Nop(), Metrics: metrics.New(), Encoder: sse.NewEncoder(defaultHTTP().MaxPayloadBytes),
				})
				frames := 0
				for i := range subs {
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
					txCh <- wal.Tx{ID: 1, CommitLSN: 1, CommitTS: time.Unix(0, 0), Changes: tx.changes}
					close(txCh)
					if err := bc.Ingest(context.Background(), txCh); err != nil {
						b.Fatal(err)
					}
				}
				if frames != b.N*subs {
					b.Fatalf("delivered %d frames, want %d", frames, b.N*subs)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(frames), "ns/frame")
			})
		}
	}
}
