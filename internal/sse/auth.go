package sse

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/walera/walera/internal/auth"
)

var requestIDRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func (h *Handler) writeStatusOnlyError(w http.ResponseWriter, r *http.Request, status, retryAfterSeconds int) {
	h.setCommonHeaders(w, r)
	if retryAfterSeconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
	}
	w.WriteHeader(status)
}

func (h *Handler) writeAuthError(w http.ResponseWriter, r *http.Request, err error) {
	var refused *auth.RefusedError
	if !errors.As(err, &refused) {
		h.writeStatusOnlyError(w, r, http.StatusServiceUnavailable, 5)
		return
	}
	// The body may be large, and the request holds a global slot while it is
	// written. net/http clears the deadline once the response is flushed.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(h.cfg.WriteTimeout))
	h.setCommonHeaders(w, r)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(refused.Status)
	_, _ = w.Write(refused.Body)
}

// writeJSON answers {"key":"value"}.
func (h *Handler) writeJSON(w http.ResponseWriter, r *http.Request, status int, key, value string) {
	h.setCommonHeaders(w, r)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{key: value})
}

// credentials are the client's own; only opening the stream needs them.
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
// credentials from the request, which lives as long as the stream.
func (h *Handler) readCredentials(w http.ResponseWriter, r *http.Request) (credentials, bool) {
	var cr credentials
	if t, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		cr.bearer = t
	}
	cr.fwd = h.deps.Auth.ForwardedFromRequest(r)
	r.Header.Del("Authorization")
	r.Header.Del("Cookie")
	for name := range cr.fwd.Headers {
		r.Header.Del(name)
	}
	// Over HTTP/1.1 all header values share one array, so the remaining headers
	// would keep the deleted ones in memory. Copies of r share the map: fill it anew.
	maps.Copy(r.Header, r.Header.Clone())
	if cr.bearer == "" && cr.fwd.Empty() {
		h.writeStatusOnlyError(w, r, http.StatusUnauthorized, 0)
		return cr, false
	}
	cr.requestID = r.Header.Get("X-Request-ID")
	if cr.requestID == "" {
		cr.requestID = rand.Text()
	} else if !requestIDRe.MatchString(cr.requestID) {
		h.writeJSON(w, r, http.StatusBadRequest, "error", "invalid_request_id")
		return cr, false
	}
	return cr, true
}

// fetchSession returns the grant and the ready-to-send snapshot frame. The raw
// snapshot is detached: the grant lives as long as the stream.
func (h *Handler) fetchSession(ctx context.Context, cr credentials, channel string) (*auth.Whitelist, []byte, error) {
	grant, err := h.deps.Auth.OpenSession(ctx, cr.bearer, cr.fwd, channel, cr.requestID)
	if err != nil {
		return nil, nil, err
	}
	snapshot := initialDataFrame(grant.InitialData)
	grant.InitialData = nil
	return grant, snapshot, nil
}
