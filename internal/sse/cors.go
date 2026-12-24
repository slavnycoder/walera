package sse

import (
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// CanonicalOrigin returns scheme://host in lower case and without the default
// port, the form origins are compared in.
func CanonicalOrigin(s string) (string, bool) {
	u, err := url.Parse(s)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", false
	}
	scheme, host := strings.ToLower(u.Scheme), strings.ToLower(u.Host)
	// Browsers leave out the default port.
	switch scheme {
	case "http":
		host = strings.TrimSuffix(host, ":80")
	case "https":
		host = strings.TrimSuffix(host, ":443")
	}
	return scheme + "://" + host, true
}

// setCommonHeaders sets what every response the handler writes has, and the time
// a client has to take it: a refusal may be large and holds a global slot. A
// stream goes on to set its own deadlines.
func (h *Handler) setCommonHeaders(w http.ResponseWriter, r *http.Request) {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(h.cfg.WriteTimeout))
	hdr := w.Header()
	hdr.Set("Cache-Control", "no-store") // rows, or a refusal meant for one user
	hdr.Set("X-Content-Type-Options", "nosniff")
	hdr.Add("Vary", "Origin")

	origin := r.Header.Get("Origin")
	if canon, ok := CanonicalOrigin(origin); ok && slices.Contains(h.cfg.CORSOrigins, canon) {
		hdr.Set("Access-Control-Allow-Origin", origin)
		hdr.Set("Access-Control-Allow-Credentials", "true")
		hdr.Set("Timing-Allow-Origin", origin)
	}
}

func (h *Handler) servePreflight(w http.ResponseWriter, r *http.Request) {
	h.setCommonHeaders(w, r)
	w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", h.corsAllowHeaders)
	w.Header().Set("Access-Control-Max-Age", "86400")
	w.WriteHeader(http.StatusNoContent)
}
