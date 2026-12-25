package router

import (
	"context"
	"strconv"
	"testing"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/wal"
)

const benchRows = 10_000

// newRowRouter has one stream for each of benchRows rows.
func newRowRouter() *Broadcaster {
	bc := New(Defaults(), Deps{
		Logger: zerolog.Nop(), Metrics: metrics.New(),
		Encode: func(wal.Tx) ([]byte, bool) { return []byte("frame"), false },
	})
	for i := range benchRows {
		bc.Register(newRowSubscriber(i))
	}
	return bc
}

func newRowSubscriber(row int) *Subscriber {
	sub := NewSubscriber(SubscriberConfig{
		Kind: KindExact, Schema: "public", Table: "orders", PK: strconv.Itoa(row),
		Send: func([]byte) bool { return true },
	})
	sub.Activate(&testGrant{key: "all", filter: allowAll})
	return sub
}

// BenchmarkRouteExact changes one of many watched rows.
func BenchmarkRouteExact(b *testing.B) {
	bc := newRowRouter()
	tx := wal.Tx{ID: 1, CommitLSN: 1, Changes: []wal.Change{mkChange(wal.OpUpdate, "public", "orders", "42")}}
	b.ReportAllocs()
	for b.Loop() {
		bc.routeTx(tx)
	}
}

// BenchmarkRegister opens and closes streams on all cores while transactions are routed.
func BenchmarkRegister(b *testing.B) {
	bc := newRowRouter()
	ctx, cancel := context.WithCancel(context.Background())
	routed := make(chan struct{})
	go func() {
		defer close(routed)
		tx := wal.Tx{ID: 1, CommitLSN: 1, Changes: []wal.Change{mkChange(wal.OpUpdate, "public", "orders", "42")}}
		for ctx.Err() == nil {
			bc.routeTx(tx)
		}
	}()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			sub := newRowSubscriber(benchRows)
			bc.Register(sub)
			bc.Deregister(sub)
		}
	})
	cancel()
	<-routed
}
