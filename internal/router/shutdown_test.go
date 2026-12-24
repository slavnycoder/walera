package router

import (
	"context"
	"sync"
	"testing"

	"github.com/walera/walera/internal/wal"
)

func TestBroadcaster_Shutdown(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	exact, wild, late := mkExactSub("users", "42"), mkWildcardSub("users"), mkExactSub("users", "42")
	b.Register(exact.Subscriber)
	b.Register(wild.Subscriber)
	b.Shutdown()
	b.Register(late.Subscriber)
	for name, sub := range map[string]*testSub{"exact": exact, "wildcard": wild, "late": late} {
		if got := sub.Reason(); got != "shutdown" {
			t.Errorf("%s: Reason = %q; want shutdown", name, got)
		}
	}

	empty, _ := mkBroadcaster(10000)
	empty.Shutdown() // has nobody to wait for
}

func TestBroadcaster_DropAll_KeepsAcceptingNew(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	subs := []*testSub{mkExactSub("users", "42"), mkExactSub("users", "43"), mkWildcardSub("users")}
	for _, s := range subs {
		b.Register(s.Subscriber)
	}
	if n := b.DropAll("replication_gap"); n != 3 {
		t.Errorf("DropAll = %d; want 3", n)
	}
	for i, s := range subs {
		if got := s.Reason(); got != "replication_gap" {
			t.Errorf("sub %d Reason = %q; want replication_gap", i, got)
		}
	}
	late := mkExactSub("users", "42")
	b.Register(late.Subscriber)
	if got := late.Reason(); got != "" {
		t.Errorf("new subscriber dropped with %q; want alive", got)
	}
}

// Streams open and end while transactions are routed and the service stops. A
// stream that registers during Shutdown must learn of it, or it holds up the exit.
func TestBroadcaster_ShutdownRace(t *testing.T) {
	t.Parallel()
	for range 200 {
		b, _ := mkBroadcaster(10000)
		ctx, cancel := context.WithCancel(t.Context())
		txCh := make(chan wal.Tx)
		go func() {
			for i := range 1000 {
				select {
				case txCh <- mkTx(100, uint32(i), mkChange(wal.OpUpdate, "public", "users", "42")):
				case <-ctx.Done():
					return
				}
			}
		}()
		ingested, _ := runIngest(b, ctx, txCh)
		var wg sync.WaitGroup
		subs := make([]*Subscriber, 8)
		for i := range subs {
			subs[i] = NewSubscriber(SubscriberConfig{Kind: KindExact, Schema: "public", Table: "users", PK: "42", Send: func([]byte) bool { return true }})
			wg.Go(func() {
				b.Register(subs[i])
				subs[i].Activate(&testGrant{"all", allowAll})
			})
		}
		wg.Go(b.Shutdown)
		wg.Wait()
		for _, sub := range subs {
			if got := sub.Reason(); got != "shutdown" {
				t.Fatalf("Reason = %q; want shutdown", got)
			}
			b.Deregister(sub)
		}
		cancel()
		<-ingested
	}
}
