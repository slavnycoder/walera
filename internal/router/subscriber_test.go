package router

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/walera/walera/internal/wal"
)

func newTestSubscriber() *Subscriber {
	return NewSubscriber(
		SubscriberConfig{
			Kind:   KindExact,
			Schema: "public",
			Table:  "users",
			PK:     "42",
		},
	)
}

func TestSubscriber_DropIsIdempotent(t *testing.T) {
	t.Parallel()
	sub := newTestSubscriber()

	sub.Drop("slow_consumer")
	sub.Drop("slow_consumer")

	if got, want := sub.Reason(), "slow_consumer"; got != want {
		t.Errorf("Reason after two drops: got %q; want %q", got, want)
	}

	select {
	case <-sub.Done():

	case <-time.After(100 * time.Millisecond):
		t.Fatal("subscriber Done channel was not closed within 100ms of Drop")
	}
}

func TestSubscriber_DropDifferentReasonsKeepsFirst(t *testing.T) {
	t.Parallel()
	sub := newTestSubscriber()

	sub.Drop("slow_consumer")
	sub.Drop("tx_too_large")

	if got, want := sub.Reason(), "slow_consumer"; got != want {
		t.Errorf("Reason after racing drops: got %q; want %q", got, want)
	}
}

func TestSubscriber_ReasonEmptyBeforeDrop(t *testing.T) {
	t.Parallel()
	sub := newTestSubscriber()
	if got := sub.Reason(); got != "" {
		t.Errorf("Reason on fresh subscriber: got %q; want \"\"", got)
	}
}

func TestSubscriber_IDIsHex32(t *testing.T) {
	t.Parallel()
	sub := newTestSubscriber()
	id := sub.ID()
	if got, want := len(id), 32; got != want {
		t.Errorf("len(ID()): got %d; want %d (id=%q)", got, want, id)
	}
	if _, err := hex.DecodeString(id); err != nil {
		t.Errorf("ID() is not valid hex: %v (id=%q)", err, id)
	}
}

func TestSubscriber_IDFromOptsIsUsed(t *testing.T) {
	t.Parallel()
	sub := NewSubscriber(
		SubscriberConfig{
			ID:     "explicit-id-12345",
			Kind:   KindExact,
			Schema: "public",
			Table:  "users",
			PK:     "1",
		},
	)
	if got, want := sub.ID(), "explicit-id-12345"; got != want {
		t.Errorf("ID(): got %q; want %q", got, want)
	}
}

func TestSubscriber_AccessorsReflectOpts(t *testing.T) {
	t.Parallel()
	sub := newTestSubscriber()
	if got, want := sub.Kind(), KindExact; got != want {
		t.Errorf("Kind(): got %q; want %q", got, want)
	}
	if got, want := sub.KindString(), "exact"; got != want {
		t.Errorf("KindString(): got %q; want %q", got, want)
	}
	if got, want := sub.Schema(), "public"; got != want {
		t.Errorf("Schema(): got %q; want %q", got, want)
	}
	if got, want := sub.Table(), "users"; got != want {
		t.Errorf("Table(): got %q; want %q", got, want)
	}
	if got, want := sub.PK(), "42"; got != want {
		t.Errorf("PK(): got %q; want %q", got, want)
	}
	if sub.Done() == nil {
		t.Error("Done() returned nil")
	}
}

func TestSubscriber_SendPassesFrameAndResult(t *testing.T) {
	t.Parallel()
	for _, want := range []bool{true, false} {
		var got string
		sub := NewSubscriber(SubscriberConfig{Send: func(frame []byte) bool { got = string(frame); return want }})
		if ok := sub.Send([]byte("frame")); ok != want || got != "frame" {
			t.Errorf("Send passed %q and returned %v; want %q, %v", got, ok, "frame", want)
		}
	}
}

// Whoever sees Done closed reads the reason of the first drop, however many race.
func TestSubscriber_ReasonIsSetBeforeDone(t *testing.T) {
	t.Parallel()
	for range 2000 {
		sub := newTestSubscriber()
		dropped := make(chan struct{}, 2)
		for _, reason := range []string{"slow_consumer", "shutdown"} {
			go func() { sub.Drop(reason); dropped <- struct{}{} }()
		}
		<-sub.Done()
		first := sub.Reason()
		<-dropped
		<-dropped
		if last := sub.Reason(); first == "" || last != first {
			t.Fatalf("Reason = %q once Done closed, then %q; want one reason", first, last)
		}
	}
}

// A transaction racing with Activate is delivered or reported, never lost.
func TestSubscriber_ActivateRace_NothingLost(t *testing.T) {
	t.Parallel()
	for range 5000 {
		sub := newTestSubscriber()
		start := make(chan struct{})
		admitted := make(chan bool, 1)
		go func() {
			<-start
			ok := sub.admit()
			if ok {
				sub.filter(wal.Change{}) // must be visible by now
			}
			admitted <- ok
		}()
		close(start)
		clean := sub.Activate(testGrant{"all", allowAll})
		if !<-admitted && clean {
			t.Fatal("transaction neither delivered nor reported as missed")
		}
	}
}
