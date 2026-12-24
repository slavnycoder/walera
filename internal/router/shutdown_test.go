package router

import "testing"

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
