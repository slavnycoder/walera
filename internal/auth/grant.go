package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"weak"

	"github.com/walera/walera/internal/wal"
)

// Grant is what a user may see. Streams for which the backend sent the same
// tables share one, so it is never changed.
type Grant struct {
	Tables map[string]map[string]struct{}

	key string
}

// Key is equal for two grants if and only if they expose the same tables and
// columns, so that their streams can share frames and a re-check can tell a
// changed grant. It is the full list, not a hash: a collision would show one
// user the columns of another.
func (g *Grant) Key() string { return g.key }

// Filter may read nothing of the grant that Key leaves out, or users with
// different rights would share frames.
func (g *Grant) Filter(c wal.Change) (wal.Change, bool) {
	cols, ok := g.Tables[c.Table]
	if !ok {
		// Return a zero Change so table, PK, and row content never leak even
		// if a caller ignores drop=true (covers PK-only OpDelete events too).
		return wal.Change{}, true
	}

	out := c
	out.Data = nil
	if c.Undecoded {
		return out, false // which columns changed is unknown; the router closes the stream
	}

	switch c.Op {
	case wal.OpInsert, wal.OpUpdate:
		out.Data = make(map[string]any, len(c.Data))
		keptNonPK := false
		for k, v := range c.Data {
			if k == c.PKCol {
				out.Data[k] = v
				continue
			}
			if _, allow := cols[k]; allow {
				out.Data[k] = v
				keptNonPK = true
			}
		}
		// Such an update would tell the client that a hidden column changed.
		if c.Op == wal.OpUpdate && !keptNonPK {
			return wal.Change{}, true
		}
		return out, false

	case wal.OpDelete:
		return out, false

	default:
		return wal.Change{}, true
	}
}

func parseGrant(tables []byte) (*Grant, error) {
	var lists map[string][]string
	if len(tables) > 0 { // the backend may leave them out
		if err := json.Unmarshal(tables, &lists); err != nil {
			return nil, fmt.Errorf("tables: %w", err) // parsed apart from the answer, it lost the name
		}
	}
	g := &Grant{Tables: make(map[string]map[string]struct{}, len(lists))}
	for table, columns := range lists {
		if columns == nil {
			return nil, errors.New("auth: ParseWhitelist: the columns of a table are null; send [] for the primary key alone, or leave the table out")
		}
		set := make(map[string]struct{}, len(columns))
		for _, c := range columns {
			set[c] = struct{}{}
		}
		g.Tables[table] = set
	}
	key, _ := json.Marshal(g.Tables) // sorts the keys at every level; strings cannot fail
	g.key = string(key)
	return g, nil
}

// grantCache keeps one grant for equal answers while any stream uses it: a large
// one takes far more memory than its text, and much longer to parse than to look
// up. Answers are compared as text, not by hash, for the reason given at Key.
type grantCache struct {
	mu     sync.Mutex
	grants map[string]weak.Pointer[Grant]
}

var grants grantCache

func (c *grantCache) get(tables []byte) (*Grant, error) {
	c.mu.Lock()
	g := c.grants[string(tables)].Value()
	c.mu.Unlock()
	if g != nil {
		return g, nil
	}
	g, err := parseGrant(tables)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	text := string(tables)
	if other := c.grants[text].Value(); other != nil {
		return other, nil // another stream was faster
	}
	if c.grants == nil {
		c.grants = make(map[string]weak.Pointer[Grant])
	}
	c.grants[text] = weak.Make(g)
	runtime.AddCleanup(g, c.forget, text)
	return g, nil
}

func (c *grantCache) forget(text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.grants[text].Value() == nil { // or it has been parsed again meanwhile
		delete(c.grants, text)
	}
}
