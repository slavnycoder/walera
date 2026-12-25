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
	const text = `{"orders":["id","total"]}`
	a := get(text)
	if get(text) != a {
		t.Error("the same answer is parsed and kept twice")
	}
	if b := get(`{"orders":["id"]}`); b == a || b.Key() == a.Key() {
		t.Error("two different answers share a grant")
	}
	c.forget(text) // the late cleanup of an earlier copy
	if get(text) != a {
		t.Error("a grant in use is forgotten")
	}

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

func TestGrant_KeyFor(t *testing.T) {
	t.Parallel()
	grants := []string{
		`{}`, `{"a":[]}`, `{"a":["x"]}`, `{"b":["x"]}`, `{"a":["x"],"b":[]}`, `{"a":["x"],"b":["x"]}`, `{"a":["x","y"],"c":["z"]}`,
		`{"a":["-"]}`, `{"a":["{}"]}`, `{"a":["x\",\"y"]}`, // names that look like parts of a key
	}
	for _, tc := range []struct {
		tables []string
		want   int // different keys
	}{
		{[]string{"a"}, 7},       // not granted, no columns, x, x and y, the odd names
		{[]string{"a", "a"}, 7},  // tables of two schemas
		{[]string{"a", "b"}, 10}, // all of them
		{[]string{"z"}, 1},
	} {
		keys := map[string]bool{}
		for _, tables := range grants {
			g, err := parseGrant([]byte(tables))
			if err != nil {
				t.Fatal(err)
			}
			keys[g.KeyFor(tc.tables)] = true
		}
		if len(keys) != tc.want {
			t.Errorf("%v: %d different keys, want %d: %v", tc.tables, len(keys), tc.want, keys)
		}
	}
}
