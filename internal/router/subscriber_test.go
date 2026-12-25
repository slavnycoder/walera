package router

import (
	"testing"

	"github.com/walera/walera/internal/wal"
)

// Whoever sees Done closed reads the reason of the first drop, however many race.
func TestSubscriber_ReasonIsSetBeforeDone(t *testing.T) {
	t.Parallel()
	for range 2000 {
		sub := NewSubscriber(SubscriberConfig{})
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
		sub := NewSubscriber(SubscriberConfig{})
		start := make(chan struct{})
		admitted := make(chan bool, 1)
		go func() {
			<-start
			ok := sub.admit()
			if ok {
				sub.grant.Filter(wal.Change{}) // must be visible by now
			}
			admitted <- ok
		}()
		close(start)
		clean := sub.Activate(&testGrant{"all", allowAll})
		if !<-admitted && clean {
			t.Fatal("transaction neither delivered nor reported as missed")
		}
	}
}
