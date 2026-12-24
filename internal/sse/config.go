package sse

import (
	"time"

	"github.com/walera/walera/internal/wal"
)

type Config struct {
	CORSOrigins []string // in the form CanonicalOrigin returns

	HeartbeatInterval time.Duration

	WriteTimeout time.Duration

	// ExactBuffer and WildcardBuffer are how many frames a stream may queue.
	ExactBuffer    int
	WildcardBuffer int

	// DefaultTTL is how often a grant is checked again unless the
	// backend sends a TTL.
	DefaultTTL time.Duration

	ForwardedHeaders []string

	Aliases wal.Aliases
}

// Defaults are the settings of a stream; WALERA_AUTH_TTL changes the TTL, and
// nothing changes the others. The rest of Config has no default.
func Defaults() Config {
	return Config{
		HeartbeatInterval: 15 * time.Second,
		WriteTimeout:      5 * time.Second,
		ExactBuffer:       64,
		WildcardBuffer:    512,
		DefaultTTL:        time.Minute,
	}
}
