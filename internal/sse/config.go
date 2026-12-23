package sse

import (
	"time"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

type Config struct {
	Addr string

	CORSOrigins []string

	HeartbeatInterval time.Duration

	MaxPayloadBytes int

	WriteTimeout time.Duration

	Router router.Config

	Auth auth.Config

	Aliases wal.Aliases

	MaxHeaderBytes int
}
