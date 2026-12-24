package auth

import (
	"encoding/json"
	"errors"
	"maps"
	"time"

	"github.com/walera/walera/internal/wal"
)

// maxExpiry tells Unix seconds from milliseconds, which would never end a stream,
// and from a duration, which would end it at once.
const maxExpiry = 366 * 24 * time.Hour

type Whitelist struct {
	UserID string

	Tables map[string]map[string]struct{}

	TTLSeconds int

	ExpiresAt int64 // Unix seconds, ends the stream; 0 = never

	// InitialData is the raw JSON value the auth backend wants delivered to
	// the client as the first SSE frame after handshake. nil when the backend
	// omits the field (default — no initial payload).
	InitialData json.RawMessage
}

// SameTables reports whether both grants expose the same tables and columns.
func (m *Whitelist) SameTables(o *Whitelist) bool {
	return maps.EqualFunc(m.Tables, o.Tables, maps.Equal)
}

// Key is equal for two grants only if they expose the same tables and columns,
// so that their streams can share frames. It is the full list, not a hash: a
// collision would show one user the columns of another.
func (m *Whitelist) Key() string {
	key, _ := json.Marshal(m.Tables) // sorts the keys at every level; strings cannot fail
	return string(key)
}

// Filter may read nothing of the grant that Key and SameTables leave out, or
// users with different rights would share frames.
func (m *Whitelist) Filter(c wal.Change) (wal.Change, bool) {
	cols, ok := m.Tables[c.Table]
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

type wireMap struct {
	UserID      string              `json:"user_id"`
	Tables      map[string][]string `json:"tables"`
	TTLSeconds  int                 `json:"ttl_seconds"`
	ExpiresAt   int64               `json:"expires_at"`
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
	if w.ExpiresAt != 0 && time.Until(time.Unix(w.ExpiresAt, 0)).Abs() > maxExpiry {
		return nil, errors.New("auth: ParseWhitelist: expires_at is over a year from now; it must be a point in time, in Unix seconds")
	}

	m := &Whitelist{
		UserID:      w.UserID,
		TTLSeconds:  w.TTLSeconds,
		ExpiresAt:   w.ExpiresAt,
		Tables:      make(map[string]map[string]struct{}, len(w.Tables)),
		InitialData: w.InitialData,
	}
	for tbl, cols := range w.Tables {
		if cols == nil {
			return nil, errors.New("auth: ParseWhitelist: the columns of a table are null; send [] for the primary key alone, or leave the table out")
		}
		set := make(map[string]struct{}, len(cols))
		for _, c := range cols {
			set[c] = struct{}{}
		}
		m.Tables[tbl] = set
	}
	return m, nil
}
