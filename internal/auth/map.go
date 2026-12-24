package auth

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"time"

	"github.com/walera/walera/internal/wal"
)

// maxExpiry tells Unix seconds from milliseconds, which would never end a stream.
const maxExpiry = 366 * 24 * time.Hour

type Whitelist struct {
	UserID string

	Tables map[string]map[string]struct{}

	TTLSeconds int

	ExpiresAt time.Time // ends the stream; zero for never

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
		var wrong *json.UnmarshalTypeError
		if errors.As(err, &wrong) {
			wrong.Value, _, _ = strings.Cut(wrong.Value, " ") // "number 1.5": the error goes to the log
		}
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
	if w.ExpiresAt != 0 {
		// Year 1 is Go's zero time, which would mean "never"; 1970 is just as past.
		m.ExpiresAt = time.Unix(max(w.ExpiresAt, 1), 0)
		if time.Until(m.ExpiresAt) > maxExpiry {
			return nil, errors.New("auth: ParseWhitelist: expires_at is over a year away; it must be Unix time in seconds")
		}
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
