package router

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

func TestIndex_AddLookupRemove_MultipleSubscribers(t *testing.T) {
	t.Parallel()
	idx := newIndex()
	const key = "public.users:42"

	a := &Subscriber{ID: "a"}
	b := &Subscriber{ID: "b"}

	idx.Add(key, a)
	idx.Add(key, b)

	subs := idx.Lookup(key)
	if len(subs) != 2 || !slices.Contains(subs, a) || !slices.Contains(subs, b) {
		t.Fatalf("Lookup after two Adds: got %v; want both %p and %p", subs, a, b)
	}
	if got, want := len(idx.Snapshot()), 2; got != want {
		t.Errorf("Len after two Adds: got %d; want %d", got, want)
	}

	subs[0] = nil
	if got := idx.Lookup(key); len(got) != 2 || !slices.Contains(got, a) || !slices.Contains(got, b) {
		t.Errorf("mutating Lookup result leaked into index: got %v", got)
	}

	idx.Remove(key, a)
	subs = idx.Lookup(key)
	if len(subs) != 1 || subs[0] != b {
		t.Errorf("Lookup after removing a: got %v; want [%p]", subs, b)
	}
	if got, want := len(idx.Snapshot()), 1; got != want {
		t.Errorf("Len after removing a: got %d; want %d", got, want)
	}

	idx.Remove(key, a)
	if got, want := len(idx.Snapshot()), 1; got != want {
		t.Errorf("Len after removing a twice: got %d; want %d", got, want)
	}

	idx.Remove(key, b)
	if got := idx.Lookup(key); len(got) != 0 {
		t.Errorf("Lookup after removing both: got %v; want nil", got)
	}
	if got, want := len(idx.Snapshot()), 0; got != want {
		t.Errorf("Len after removing both: got %d; want %d", got, want)
	}
}

func TestIndex_RemoveUnknown(t *testing.T) {
	t.Parallel()
	idx := newIndex()
	sub := &Subscriber{ID: "test"}
	const unknownKey = "public.unknown:999"

	// Remove on an unknown key should not panic or create a record
	idx.Remove(unknownKey, sub)

	if got := len(idx.Snapshot()); got != 0 {
		t.Errorf("Len after Remove on unknown key: got %d; want 0", got)
	}
	// Verify no internal record was created
	if got := idx.Lookup(unknownKey); len(got) != 0 {
		t.Errorf("Lookup after Remove on unknown key: got %v; want nil", got)
	}

	other := &Subscriber{ID: "other"}
	idx.Add("public.users", other)
	idx.Remove("public.users", sub)
	if got := idx.Lookup("public.users"); len(got) != 1 || got[0] != other {
		t.Errorf("Lookup after removing a subscriber that was not there: got %v; want [%p]", got, other)
	}
}

func TestIndexConcurrent(t *testing.T) {
	t.Parallel()
	idx := newIndex()

	const (
		G = 256
		N = 1024
	)
	var wg sync.WaitGroup
	for g := range G {
		wg.Go(func() {
			for i := range N {
				key := fmt.Sprintf("public.users:%d", g*N+i)
				sub := &Subscriber{}
				idx.Add(key, sub)
				if got := idx.Lookup(key); len(got) != 1 || got[0] != sub {
					t.Errorf("Lookup(%q) = %v; want [%p]", key, got, sub)
				}
				idx.Remove(key, sub)
			}
		})
	}
	wg.Wait()

	if got, want := len(idx.Snapshot()), 0; got != want {
		t.Errorf("len(idx.Snapshot()) after all Removes: got %d; want %d", got, want)
	}
}
