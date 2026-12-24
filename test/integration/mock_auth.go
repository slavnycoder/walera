//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const authSecret = "integration-secret-0123456789abcdef"

type permissionResponse struct {
	UserID     string              `json:"user_id"`
	Tables     map[string][]string `json:"tables"`
	TTLSeconds int                 `json:"ttl_seconds"`

	InitialData json.RawMessage `json:"initial_data,omitempty"`
}

type MockAuth struct {
	server *httptest.Server

	mu    sync.RWMutex
	users map[string]string             // "Bearer token" or "cookie=value" -> user
	perms map[string]permissionResponse // by user

	// lastOpenCookies / lastOpenHeaders capture exactly what the most recent
	// opening carried, so tests can assert allowlisted credentials reached the
	// backend and non-allowlisted ones were stripped.
	lastOpenCookies []*http.Cookie
	lastOpenHeaders http.Header

	snapshot func(channel string) json.RawMessage
	opens    atomic.Int64

	failMode    atomic.Bool
	openDelayNs atomic.Int64
	requests    atomic.Int64
}

func NewMockAuth(t *testing.T) *MockAuth {
	t.Helper()
	m := &MockAuth{
		users: make(map[string]string),
		perms: make(map[string]permissionResponse),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/auth/permissions", m.servePermissions)
	m.server = httptest.NewServer(mux)
	t.Cleanup(func() {
		m.server.Close()
	})
	return m
}

func (m *MockAuth) URL() string { return m.server.URL }

// SetMap lets the bearer token open streams as userID and replaces the user's
// permissions.
func (m *MockAuth) SetMap(token, userID string, tables []string, fields map[string][]string) {
	m.grant("Bearer "+token, userID, tables, fields)
}

// SetCookieMap is SetMap for a session cookie.
func (m *MockAuth) SetCookieMap(cookieName, cookieValue, userID string, tables []string, fields map[string][]string) {
	m.grant(cookieName+"="+cookieValue, userID, tables, fields)
}

func (m *MockAuth) grant(credential, userID string, tables []string, fields map[string][]string) {
	tbl := make(map[string][]string, len(tables))
	for _, t := range tables {
		tbl[t] = append([]string{}, fields[t]...)
	}
	m.mu.Lock()
	m.users[credential] = userID
	m.perms[userID] = permissionResponse{UserID: userID, Tables: tbl, TTLSeconds: 1}
	m.mu.Unlock()
}

// LastOpenCookies returns the cookies the most recent opening carried (a copy,
// safe to read after the call).
func (m *MockAuth) LastOpenCookies() []*http.Cookie {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]*http.Cookie(nil), m.lastOpenCookies...)
}

// LastOpenHeaders returns the headers the most recent opening carried (a clone,
// safe to read after the call).
func (m *MockAuth) LastOpenHeaders() http.Header {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastOpenHeaders.Clone()
}

func (m *MockAuth) SetTTL(token string, ttlSeconds int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	user := m.users["Bearer "+token]
	p, ok := m.perms[user]
	if !ok {
		return errors.New("mock auth: SetTTL: token has no map; call SetMap first")
	}
	p.TTLSeconds = ttlSeconds
	m.perms[user] = p
	return nil
}

// Revoke takes all permissions from the user until the next SetMap.
func (m *MockAuth) Revoke(userID string) {
	m.mu.Lock()
	delete(m.perms, userID)
	m.mu.Unlock()
}

// ExpireToken makes the token useless for opening; the user keeps the rights.
func (m *MockAuth) ExpireToken(token string) {
	m.mu.Lock()
	delete(m.users, "Bearer "+token)
	m.mu.Unlock()
}

func (m *MockAuth) FailMode(on bool) { m.failMode.Store(on) }

// SetOpenDelay injects an artificial latency into servePermissions so tests can
// exercise the handshake's auth-call timeout and the global-slot release path.
func (m *MockAuth) SetOpenDelay(d time.Duration) { m.openDelayNs.Store(int64(d)) }

func (m *MockAuth) RequestCount() int64 { return m.requests.Load() }

// SetSnapshot supplies initial_data for openings.
func (m *MockAuth) SetSnapshot(fn func(channel string) json.RawMessage) {
	m.mu.Lock()
	m.snapshot = fn
	m.mu.Unlock()
}

// OpenCount is the number of authorized openings, each with a snapshot;
// refused ones are not counted.
func (m *MockAuth) OpenCount() int64 { return m.opens.Load() }

func (m *MockAuth) snapshotFor(channel string) json.RawMessage {
	m.opens.Add(1)
	m.mu.RLock()
	fn := m.snapshot
	m.mu.RUnlock()
	if fn == nil {
		return nil
	}
	return fn(channel)
}

func (m *MockAuth) servePermissions(w http.ResponseWriter, r *http.Request) {
	m.requests.Add(1)
	if r.Header.Get("X-Walera-Secret") != authSecret {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Channel string  `json:"channel"`
		UserID  *string `json:"user_id"` // set in a re-check, absent in an opening
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if d := m.openDelayNs.Load(); d > 0 {
		time.Sleep(time.Duration(d))
	}
	if m.failMode.Load() {
		http.Error(w, `{"reason":"unavailable"}`, http.StatusServiceUnavailable)
		return
	}

	var user string
	if body.UserID != nil {
		user = *body.UserID
	} else {
		user = m.openingUser(r)
	}
	m.mu.RLock()
	resp, ok := m.perms[user]
	m.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"reason":"revoked"}`))
		return
	}
	if body.UserID == nil {
		resp.InitialData = m.snapshotFor(body.Channel)
	}
	_, _ = w.Write(mustJSON(resp))
}

// openingUser records what the opening carried and returns whose it is, or "".
func (m *MockAuth) openingUser(r *http.Request) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastOpenCookies = r.Cookies()
	m.lastOpenHeaders = r.Header.Clone()
	if bearer := r.Header.Get("Authorization"); bearer != "" {
		return m.users[bearer]
	}
	for _, ck := range r.Cookies() {
		if user, ok := m.users[ck.Name+"="+ck.Value]; ok {
			return user
		}
	}
	return ""
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic("mock auth: json.Marshal: " + err.Error())
	}
	return b
}
