package auth

import (
	"context"
	"crypto/rand"
	"errors"
	mathrand "math/rand/v2"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/router"
)

// maxBackendTTL bounds how long a revoked right can outlive a mistake in
// ttl_seconds, such as milliseconds or a timestamp.
const maxBackendTTL = time.Hour

var refreshBackoffs = []time.Duration{1 * time.Second, 3 * time.Second, 9 * time.Second}

type SessionConfig struct {
	InitialMap *Whitelist // immutable: a changed grant ends the stream

	Channel string

	// DefaultTTL applies unless the backend sent its own; it is not capped.
	DefaultTTL time.Duration
}

type SessionDeps struct {
	Sub *router.Subscriber

	Client *Client

	Logger zerolog.Logger
}

func validateSessionDeps(deps SessionDeps) {
	if deps.Sub == nil {
		panic("auth.NewSession: Deps.Sub is required")
	}
	if deps.Client == nil {
		panic("auth.NewSession: Deps.Client is required")
	}
}

// Session re-checks the grant of a live stream and drops its subscriber once
// the grant is no longer confirmed.
type Session struct {
	cfg  SessionConfig
	deps SessionDeps
	ttl  time.Duration
}

func NewSession(cfg SessionConfig, deps SessionDeps) *Session {
	validateSessionDeps(deps)
	ttl := cfg.DefaultTTL
	if s := int64(cfg.InitialMap.TTLSeconds); s > 0 {
		ttl = time.Duration(min(s, int64(maxBackendTTL/time.Second))) * time.Second
	}
	return &Session{cfg: cfg, deps: deps, ttl: ttl}
}

// Recheck compares a fresh answer with the grant the stream was opened with.
// A client cannot patch its state to a different grant, so any difference
// drops the subscriber and the client reconnects for a new snapshot.
func (s *Session) Recheck(fresh *Whitelist) bool {
	grant, sub := s.cfg.InitialMap, s.deps.Sub
	switch {
	case fresh.UserID != grant.UserID || fresh.Tables[sub.Table] == nil:
		sub.Drop("auth_revoked")
		return false
	case !grant.SameTables(fresh):
		sub.Drop("grants_changed")
		return false
	}
	return true
}

// RefreshLoop runs until ctx is done; the caller cancels it when Sub is dropped.
func (s *Session) RefreshLoop(ctx context.Context) {
	if at := s.cfg.InitialMap.ExpiresAt; at != 0 {
		// A timer of its own: a re-check may be waiting for its next attempt.
		defer time.AfterFunc(time.Until(time.Unix(at, 0)), func() { s.deps.Sub.Drop("auth_revoked") }).Stop()
	}

	// Streams opened together must not refresh together.
	jitter := time.Duration(mathrand.Int64N(int64(s.ttl / 2))) //nolint:gosec // G404: not security-sensitive
	select {
	case <-time.After(jitter):
	case <-ctx.Done():
		return
	}

	ticker := time.NewTicker(s.ttl)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Timers stop while the host is suspended and ignore clock steps.
			if at := s.cfg.InitialMap.ExpiresAt; at != 0 && time.Now().Unix() >= at {
				s.deps.Sub.Drop("auth_revoked")
				return
			}
			s.tryRefresh(ctx)
		}
	}
}

// tryRefresh re-checks the grant. Only an unavailable backend is retried;
// every other outcome confirms the grant or drops.
func (s *Session) tryRefresh(ctx context.Context) {
	for attempt := 0; ; attempt++ {
		fresh, err := s.deps.Client.RefreshSession(ctx, s.cfg.InitialMap.UserID, s.cfg.Channel, rand.Text())
		if ctx.Err() != nil {
			return // the stream is gone; nothing to refresh or report
		}
		if err == nil {
			s.Recheck(fresh)
			return
		}
		s.deps.Logger.Warn().
			Err(err).
			Str("subscriber_id", s.deps.Sub.ID).
			Str("user_id", s.cfg.InitialMap.UserID).
			Str("result", resultLabel(err)).
			Int("attempt", attempt).
			Str("docs", docsURL).
			Msg("auth permission refresh failed")

		var refused *RefusedError
		if errors.As(err, &refused) {
			s.deps.Sub.Drop("auth_revoked")
			return
		}
		if attempt == len(refreshBackoffs) {
			s.deps.Sub.Drop("auth_unavailable")
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(refreshBackoffs[attempt]):
		}
	}
}
