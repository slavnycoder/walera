//go:build integration

package integration

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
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
	t      *testing.T
	server *httptest.Server

	mu         sync.RWMutex
	permsByTok map[string]permissionResponse
	permsByUID map[string]permissionResponse
	tokUser    map[string]string
	revoked    map[string]bool

	// cookieAuth maps a session-cookie name -> cookie value -> permissions, so
	// an OpenSession with no bearer but a known cookie still resolves a user.
	cookieAuth map[string]map[string]permissionResponse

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
		t:          t,
		permsByTok: make(map[string]permissionResponse),
		permsByUID: make(map[string]permissionResponse),
		tokUser:    make(map[string]string),
		revoked:    make(map[string]bool),
		cookieAuth: make(map[string]map[string]permissionResponse),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/auth/permissions", m.servePermissions)
	mux.HandleFunc("/_admin/revoke", m.serveAdminRevoke)
	m.server = httptest.NewServer(mux)
	t.Cleanup(func() {
		m.server.Close()
	})
	return m
}

func (m *MockAuth) URL() string { return m.server.URL }

func (m *MockAuth) SetMap(token, userID string, tables []string, fields map[string][]string) {
	tbl := make(map[string][]string, len(tables))
	for _, t := range tables {
		if cols, ok := fields[t]; ok {
			tbl[t] = append([]string(nil), cols...)
		} else {
			tbl[t] = []string{}
		}
	}
	resp := permissionResponse{
		UserID:     userID,
		Tables:     tbl,
		TTLSeconds: 1,
	}
	m.mu.Lock()
	m.permsByTok[token] = resp
	m.permsByUID[userID] = resp
	m.tokUser[token] = userID
	delete(m.revoked, userID)
	m.mu.Unlock()
}

// SetCookieMap registers a session cookie (name=value) that resolves to the
// given user and table/field whitelist. An OpenSession with no bearer but a
// matching cookie authenticates as this user. The user is also registered in
// permsByUID, which answers the re-checks: they name the user and carry no
// cookie.
func (m *MockAuth) SetCookieMap(cookieName, cookieValue, userID string, tables []string, fields map[string][]string) {
	tbl := make(map[string][]string, len(tables))
	for _, t := range tables {
		if cols, ok := fields[t]; ok {
			tbl[t] = append([]string(nil), cols...)
		} else {
			tbl[t] = []string{}
		}
	}
	resp := permissionResponse{
		UserID:     userID,
		Tables:     tbl,
		TTLSeconds: 1,
	}
	m.mu.Lock()
	if m.cookieAuth[cookieName] == nil {
		m.cookieAuth[cookieName] = make(map[string]permissionResponse)
	}
	m.cookieAuth[cookieName][cookieValue] = resp
	m.permsByUID[userID] = resp
	delete(m.revoked, userID)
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
	p, ok := m.permsByTok[token]
	if !ok {
		return errors.New("mock auth: SetTTL: token has no map; call SetMap first")
	}
	p.TTLSeconds = ttlSeconds
	m.permsByTok[token] = p
	if uid := m.tokUser[token]; uid != "" {
		m.permsByUID[uid] = p
	}
	return nil
}

func (m *MockAuth) Revoke(userID string) {
	m.mu.Lock()
	m.revoked[userID] = true
	m.mu.Unlock()
}

// ExpireToken makes the token useless for opening; the user keeps the rights.
func (m *MockAuth) ExpireToken(token string) {
	m.mu.Lock()
	delete(m.permsByTok, token)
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

	if body.UserID != nil {
		m.serveRecheck(w, r, *body.UserID)
		return
	}

	// Record exactly what reached the backend so tests can assert allowlisted
	// credentials were forwarded and non-allowlisted ones were stripped.
	m.mu.Lock()
	m.lastOpenCookies = r.Cookies()
	m.lastOpenHeaders = r.Header.Clone()
	m.mu.Unlock()

	authHdr := r.Header.Get("Authorization")
	token, hasBearer := strings.CutPrefix(authHdr, "Bearer ")

	// Bearer path: resolve the token against the registered token map.
	if hasBearer && token != "" {
		m.mu.RLock()
		resp, ok := m.permsByTok[token]
		userID := m.tokUser[token]
		revoked := userID != "" && m.revoked[userID]
		m.mu.RUnlock()

		if revoked {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"reason":"revoked"}`))
			return
		}
		if !ok {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"reason":"unknown_token"}`))
			return
		}

		resp.InitialData = m.snapshotFor(body.Channel)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(mustJSON(resp))
		return
	}

	// Bearer-less path: resolve via a registered session cookie.
	resp, userID, ok := m.resolveCookieAuth(r)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"reason":"missing_credentials"}`))
		return
	}
	m.mu.RLock()
	revoked := userID != "" && m.revoked[userID]
	m.mu.RUnlock()
	if revoked {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"reason":"revoked"}`))
		return
	}

	resp.InitialData = m.snapshotFor(body.Channel)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(mustJSON(resp))
}

func (m *MockAuth) serveRecheck(w http.ResponseWriter, r *http.Request, userID string) {
	for _, name := range []string{"Authorization", "Cookie"} {
		if len(r.Header.Values(name)) != 0 {
			m.t.Errorf("mock auth: a re-check carries %s; want only the user_id", name)
		}
	}
	m.mu.RLock()
	resp, ok := m.permsByUID[userID]
	revoked := m.revoked[userID]
	m.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	if revoked || !ok {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"reason":"revoked"}`))
		return
	}
	_, _ = w.Write(mustJSON(resp))
}

// resolveCookieAuth looks for any request cookie whose name+value was
// registered via SetCookieMap and returns its permissions.
func (m *MockAuth) resolveCookieAuth(r *http.Request) (permissionResponse, string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, ck := range r.Cookies() {
		byValue, ok := m.cookieAuth[ck.Name]
		if !ok {
			continue
		}
		if resp, ok := byValue[ck.Value]; ok {
			return resp, resp.UserID, true
		}
	}
	return permissionResponse{}, "", false
}

func (m *MockAuth) serveAdminRevoke(w http.ResponseWriter, r *http.Request) {
	user := r.URL.Query().Get("user")
	if user == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	m.Revoke(user)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic("mock auth: json.Marshal: " + err.Error())
	}
	return b
}
