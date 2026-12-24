package auth

import (
	"runtime"
	"testing"
	"time"
)

func TestGrantCache(t *testing.T) {
	t.Parallel()
	var c grantCache
	get := func(tables string) *Grant {
		t.Helper()
		g, err := c.get([]byte(tables))
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	a := get(`{"orders":["id","total"]}`)
	if get(`{"orders":["id","total"]}`) != a {
		t.Error("the same answer is parsed and kept twice")
	}
	if b := get(`{"orders":["id"]}`); b == a || b.Key() == a.Key() {
		t.Error("two different answers share a grant")
	}
	if _, err := c.get([]byte(`{"orders":null}`)); err == nil {
		t.Error("null columns are accepted")
	}
	runtime.KeepAlive(a)

	// Nobody holds them now: tokens come and go, the cache must not grow.
	for deadline := time.Now().Add(5 * time.Second); c.size() > 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d grants without a stream are still kept", c.size())
		}
		runtime.GC()
	}
}

func (c *grantCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.grants)
}
