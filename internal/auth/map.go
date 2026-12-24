package auth

import (
	"encoding/json"
	"errors"
	"time"
)

// maxExpiry tells Unix seconds from milliseconds, which would never end a stream,
// and from a duration, which would end it at once.
const maxExpiry = 366 * 24 * time.Hour

type Whitelist struct {
	UserID string

	Grant *Grant // not embedded: the router must get this shared pointer, not a Whitelist of each stream

	TTLSeconds int

	ExpiresAt int64 // Unix seconds, ends the stream; 0 = never

	// InitialData is the raw JSON value the auth backend wants delivered to
	// the client as the first SSE frame after handshake. nil when the backend
	// omits the field (default — no initial payload).
	InitialData json.RawMessage
}

type wireMap struct {
	UserID      string          `json:"user_id"`
	Tables      json.RawMessage `json:"tables"`
	TTLSeconds  int             `json:"ttl_seconds"`
	ExpiresAt   int64           `json:"expires_at"`
	InitialData json.RawMessage `json:"initial_data,omitempty"`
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

	grant, err := grants.get(w.Tables)
	if err != nil {
		return nil, err
	}
	return &Whitelist{
		UserID:      w.UserID,
		Grant:       grant,
		TTLSeconds:  w.TTLSeconds,
		ExpiresAt:   w.ExpiresAt,
		InitialData: w.InitialData,
	}, nil
}
