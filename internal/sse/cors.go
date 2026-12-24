package sse

import (
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// CanonicalOrigin returns scheme://host in lower case, the form origins are
// compared in.
func CanonicalOrigin(s string) (string, bool) {
	u, err := url.Parse(s)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", false
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host), true
}

// setCommonHeaders sets what every response the handler writes has.
func (h *Handler) setCommonHeaders(w http.ResponseWriter, r *http.Request) {
	hdr := w.Header()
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
