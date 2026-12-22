package auth

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	mathrand "math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

var initialJitterFunc = func(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return 0
	}
	half := int64(ttl / 2)
	if half <= 0 {
		return 0
	}
	return time.Duration(mathrand.Int64N(half)) //nolint:gosec // G404: refresh jitter to avoid thundering herd, not security-sensitive
}

var defaultBackoffs = []time.Duration{1 * time.Second, 3 * time.Second, 9 * time.Second}

type SubscriberConfig struct {
	InitialMap *Whitelist

	UserID string

	Channel string

	DefaultTTL time.Duration

	Backoffs []time.Duration

	// Bearer and Forwarded are the client's own credentials, replayed on every
	// refresh so logout and token expiry reach a live stream. Never logged.
	Bearer    string
	Forwarded ForwardedAuth
}

type SubscriberDeps struct {
	Sub *router.Subscriber

	Client *Client

	Logger zerolog.Logger

	NowFunc func() time.Time
}

func validateSubscriberDeps(deps SubscriberDeps) {
	if deps.Sub == nil {
		panic("auth.NewSubscriber: Deps.Sub is required")
	}
	if deps.Client == nil {
		panic("auth.NewSubscriber: Deps.Client is required")
	}
}

type Subscriber struct {
	Sub *router.Subscriber

	grant *Whitelist // immutable: a changed grant ends the stream

	client *Client
	bearer string
	fwd    ForwardedAuth

	lastRefresh atomic.Int64

	log zerolog.Logger

	userID  string
	channel string
	ttl     time.Duration

	now      func() time.Time
	backoffs []time.Duration
}

func NewSubscriber(cfg SubscriberConfig, deps SubscriberDeps) *Subscriber {
	validateSubscriberDeps(deps)
	now := deps.NowFunc
	if now == nil {
		now = time.Now
	}
	backoffs := cfg.Backoffs
	if backoffs == nil {
		backoffs = defaultBackoffs
	}
	// Periodic refresh is gated by the walera config (auth.default_ttl_seconds).
	// When the operator hasn't opted in (DefaultTTL <= 0), the feature stays
	// off — the auth-backend's per-response ttl_seconds cannot enable it.
	var ttl time.Duration
	if cfg.DefaultTTL > 0 {
		ttl = cfg.DefaultTTL
		if cfg.InitialMap != nil && cfg.InitialMap.TTLSeconds > 0 {
			ttl = time.Duration(cfg.InitialMap.TTLSeconds) * time.Second
		}
	}
	userID := cfg.UserID
	if userID == "" && cfg.InitialMap != nil {
		userID = cfg.InitialMap.UserID
	}
	s := &Subscriber{
		Sub:      deps.Sub,
		grant:    cfg.InitialMap,
		client:   deps.Client,
		bearer:   cfg.Bearer,
		fwd:      cfg.Forwarded,
		log:      deps.Logger,
		userID:   userID,
		channel:  cfg.Channel,
		ttl:      ttl,
		now:      now,
		backoffs: backoffs,
	}
	s.lastRefresh.Store(now().UnixNano())
	return s
}

func (s *Subscriber) ID() string { return s.Sub.ID() }

func (s *Subscriber) LastRefresh() time.Time {
	return time.Unix(0, s.lastRefresh.Load())
}

func (s *Subscriber) Filter(c wal.Change) (wal.Change, bool) { return s.grant.Filter(c) }

// Recheck compares a fresh answer with the grant the stream was opened with.
// A client cannot patch its state to a different grant, so any difference
// drops the subscriber and the client reconnects for a new snapshot.
func (s *Subscriber) Recheck(fresh *Whitelist) bool {
	table := tableFromChannel(s.channel)
	switch {
	case fresh == nil || table == "" || fresh.UserID != s.userID || fresh.Tables[table] == nil:
		s.Sub.Drop("auth_revoked")
		return false
	case !s.grant.SameTables(fresh):
		s.Sub.Drop("grants_changed")
		return false
	}
	s.lastRefresh.Store(s.now().UnixNano())
	return true
}

func (s *Subscriber) RefreshLoop(ctx context.Context) {
	jitter := initialJitterFunc(s.ttl)
	if jitter > 0 {
		select {
		case <-time.After(jitter):
		case <-ctx.Done():
			return
		case <-s.Sub.Done():
			return
		}
	}

	if s.ttl <= 0 {
		return
	}
	ticker := time.NewTicker(s.ttl)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.Sub.Done():
			return
		case <-ticker.C:
			s.tryRefresh(ctx)
		}
	}
}

type attemptResult int

const (
	attemptOK          attemptResult = iota // grant confirmed
	attemptDropped                          // subscriber dropped
	attemptUnavailable                      // *ErrUnavailable (transient backend failure)
	attemptFailed                           // other (non-revoked, non-unavailable) error
)

// applyFetched confirms the grant or drops; transient errors are left to the caller.
func (s *Subscriber) applyFetched(fresh *Whitelist, err error) attemptResult {
	if err == nil {
		if s.Recheck(fresh) {
			return attemptOK
		}
		return attemptDropped
	}
	if isRevokedErr(err) {
		s.Sub.Drop("auth_revoked")
		return attemptDropped
	}
	if _, isUnavailable := err.(*ErrUnavailable); !isUnavailable {
		return attemptFailed
	}
	return attemptUnavailable
}

// tryRefresh re-opens the session with the client's credentials. Only
// *ErrUnavailable is retried; every other outcome confirms the grant or drops.
func (s *Subscriber) tryRefresh(ctx context.Context) {
	for attempt := 0; ; attempt++ {
		fresh, err := s.client.OpenSession(ctx, s.bearer, s.fwd, s.channel, newRequestID())
		if ctx.Err() != nil {
			return // the stream is gone; nothing to refresh or report
		}
		if err != nil {
			s.logRefreshError(err, attempt)
		}
		switch s.applyFetched(fresh, err) {
		case attemptOK, attemptDropped:
			return
		case attemptFailed:
			s.Sub.Drop("auth_unavailable")
			return
		case attemptUnavailable:
		}
		if attempt == len(s.backoffs) {
			s.Sub.Drop("auth_unavailable")
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-s.Sub.Done():
			return
		case <-time.After(s.backoffs[attempt]):
		}
	}
}

func tableFromChannel(channel string) string {
	table, _, _ := strings.Cut(channel, ":")
	if table == "" {
		return ""
	}
	if _, suffix, ok := strings.Cut(table, "."); ok {
		table = suffix
	}
	return table
}

func isRevokedErr(err error) bool {
	switch err.(type) {
	case *ErrUnauthorized, *ErrForbidden, *ErrNotFound:
		return true
	}
	return false
}

func refreshResultLabel(err error) string {
	if err == nil {
		return "ok"
	}
	switch err.(type) {
	case *ErrUnauthorized:
		return "unauthorized"
	case *ErrForbidden:
		return "forbidden"
	case *ErrNotFound:
		return "not_found"
	}
	return "unavailable"
}

// logRefreshError emits a warn-level entry on every failed refresh attempt
// while the TTL feature is enabled (ttl > 0). The docs link gives on-call
// engineers a direct pointer to the auth contract without leaking the
// channel or permission payload.
func (s *Subscriber) logRefreshError(err error, attempt int) {
	if s.ttl <= 0 {
		return
	}
	s.log.Warn().
		Err(err).
		Str("subscriber_id", s.Sub.ID()).
		Str("user_id", s.userID).
		Str("result", refreshResultLabel(err)).
		Int("attempt", attempt).
		Str("docs", DocsURL).
		Msg("auth permission refresh failed")
}

func newRequestID() string {
	var buf [16]byte
	if _, err := cryptorand.Read(buf[:]); err != nil {
		panic("auth: crypto/rand.Read failed: " + err.Error())
	}
	return hex.EncodeToString(buf[:])
}
