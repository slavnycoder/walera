package sse

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/walera/walera/internal/auth"
)

type reasonBody struct {
	Reason string `json:"reason"`
}

var requestIDRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func validRequestID(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	return requestIDRe.MatchString(s)
}

// clientIP is the TCP peer; it only feeds the client_ip log field.
func (h *Handler) clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (h *Handler) writeStatusOnlyError(w http.ResponseWriter, r *http.Request, status, retryAfterSeconds int) {
	handleCORS(w, r, h.cfg.CORSOrigins)
	writeNoSniff(w)
	if retryAfterSeconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
	}
	w.WriteHeader(status)
}

func (h *Handler) writeAuthError(w http.ResponseWriter, r *http.Request, err error) {
	var refused *auth.RefusedError
	if errors.As(err, &refused) {
		h.relayRefusal(w, r, refused.Status, refused.Body)
		return
	}
	h.writeStatusOnlyError(w, r, http.StatusServiceUnavailable, 5)
}

// relayRefusal bounds the write: the body may be large, and the request holds a
// global slot meanwhile. net/http clears the deadline once the response is flushed.
func (h *Handler) relayRefusal(w http.ResponseWriter, r *http.Request, status int, body []byte) {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(h.cfg.WriteTimeout))
	handleCORS(w, r, h.cfg.CORSOrigins)
	writeNoSniff(w)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (h *Handler) writeJSONReason(w http.ResponseWriter, r *http.Request, status int, reason string) {
	handleCORS(w, r, h.cfg.CORSOrigins)
	writeNoSniff(w)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(reasonBody{Reason: reason})
}

// credentials are the client's own; they are replayed on every refresh.
type credentials struct {
	requestID string
	bearer    string
	fwd       auth.ForwardedAuth
}

// limitKey identifies the credentials in the opening limit. Never log it.
func (cr credentials) limitKey() string {
	sum := sha256.New()
	_, _ = fmt.Fprintf(sum, "%q %q", cr.bearer, cr.fwd.Headers) // fmt sorts map keys
	for _, c := range cr.fwd.Cookies {
		_, _ = fmt.Fprintf(sum, " %q=%q", c.Name, c.Value)
	}
	return string(sum.Sum(nil))
}

// readCredentials writes the error response on failure. It strips the
// credentials from the request so only the returned copy stays in memory.
func (h *Handler) readCredentials(w http.ResponseWriter, r *http.Request) (credentials, bool) {
	var cr credentials
	if t, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		cr.bearer = t
	}
	cr.fwd = h.authClient.ForwardedFromRequest(r)
	r.Header.Del("Authorization")
	r.Header.Del("Cookie")
	for name := range cr.fwd.Headers {
		r.Header.Del(name)
	}
	if cr.bearer == "" && cr.fwd.Empty() {
		h.writeStatusOnlyError(w, r, http.StatusUnauthorized, 0)
		return cr, false
	}
	cr.requestID = r.Header.Get("X-Request-ID")
	if cr.requestID == "" {
		cr.requestID = rand.Text()
	} else if !validRequestID(cr.requestID) {
		h.writeJSONError(w, r, http.StatusBadRequest, "invalid_request_id")
		return cr, false
	}
	return cr, true
}

// fetchSession returns the grant and the ready-to-send snapshot frame. The raw
// snapshot is detached: the grant lives as long as the stream.
func (h *Handler) fetchSession(ctx context.Context, cr credentials, channel string) (*auth.Whitelist, []byte, error) {
	grant, err := h.authClient.OpenSession(ctx, cr.bearer, cr.fwd, channel, cr.requestID)
	if err != nil {
		return nil, nil, err
	}
	snapshot := initialDataFrame(grant.InitialData)
	grant.InitialData = nil
	return grant, snapshot, nil
}
