package auth

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/walera/walera/internal/wal"
)

type Whitelist struct {
	UserID string

	Tables map[string]map[string]struct{}

	TTLSeconds int

	// InitialData is the raw JSON value the auth backend wants delivered to
	// the client as the first SSE frame after handshake. nil when the backend
	// omits the field (default — no initial payload).
	InitialData json.RawMessage
}

func (m *Whitelist) Allowed(table, column string) bool {
	if m == nil {
		return false
	}
	cols, ok := m.Tables[table]
	if !ok {
		return false
	}
	_, ok = cols[column]
	return ok
}

// SameTables reports whether both grants expose the same tables and columns.
func (m *Whitelist) SameTables(o *Whitelist) bool {
	return maps.EqualFunc(m.Tables, o.Tables, maps.Equal)
}

// Key is equal for two grants only if they expose the same tables and columns,
// so that their streams can share frames. It is the full list, not a hash: a
// collision would show one user the columns of another.
func (m *Whitelist) Key() string {
	tables := make(map[string][]string, len(m.Tables))
	for table, cols := range m.Tables {
		tables[table] = slices.Sorted(maps.Keys(cols))
	}
	key, _ := json.Marshal(tables) // sorts the tables; strings cannot fail
	return string(key)
}

func (m *Whitelist) Filter(c wal.Change) (wal.Change, bool) {
	if m == nil {
		return wal.Change{}, true
	}
	cols, ok := m.Tables[c.Table]
	if !ok {
		// Return a zero Change so table, PK, and row content never leak even
		// if a caller ignores drop=true (covers PK-only OpDelete events too).
		return wal.Change{}, true
	}

	out := c
	out.Data = nil
	out.Changed = nil

	switch c.Op {
	case wal.OpInsert:
		out.Data = make(map[string]any, len(c.Data))
		for k, v := range c.Data {
			if k == c.PKCol {
				out.Data[k] = v
				continue
			}
			if _, allow := cols[k]; allow {
				out.Data[k] = v
			}
		}
		return out, false

	case wal.OpUpdate:
		out.Changed = make(map[string]any, len(c.Changed))
		keptNonPK := false
		for k, v := range c.Changed {
			if k == c.PKCol {
				out.Changed[k] = v
				continue
			}
			if _, allow := cols[k]; allow {
				out.Changed[k] = v
				keptNonPK = true
			}
		}
		if !keptNonPK {
			return wal.Change{}, true
		}
		return out, false

	case wal.OpDelete:
		return out, false

	default:
		return wal.Change{}, true
	}
}

type wireMap struct {
	UserID      string              `json:"user_id"`
	Tables      map[string][]string `json:"tables"`
	TTLSeconds  int                 `json:"ttl_seconds"`
	InitialData json.RawMessage     `json:"initial_data,omitempty"`
}

func ParseWhitelist(body []byte) (*Whitelist, error) {
	var w wireMap
	if err := json.Unmarshal(body, &w); err != nil {
		return nil, err
	}
	if w.UserID == "" {
		return nil, errors.New("auth: ParseWhitelist: user_id empty")
	}

	m := &Whitelist{
		UserID:      w.UserID,
		TTLSeconds:  w.TTLSeconds,
		Tables:      make(map[string]map[string]struct{}, len(w.Tables)),
		InitialData: w.InitialData,
	}
	for tbl, cols := range w.Tables {
		set := make(map[string]struct{}, len(cols))
		for _, c := range cols {
			set[c] = struct{}{}
		}
		m.Tables[tbl] = set
	}
	return m, nil
}
