package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

const authSecret = "bench-secret-bench-secret-bench-secret" //nolint:gosec // not a secret

// backend is the operator's auth backend; the token is the user's id.
type backend struct {
	delay    time.Duration
	ttl      int                         // seconds, 0 = Walera's default
	tables   func(user string) string    // the granted tables, as JSON
	snapshot func(channel string) []byte // nil = no initial_data
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Channel string `json:"channel"`
		UserID  string `json:"user_id"`
	}
	if r.URL.Path != "/auth/permissions" || json.NewDecoder(r.Body).Decode(&body) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	time.Sleep(b.delay)
	user, opening := body.UserID, false
	if user == "" {
		user, opening = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), true
	}
	answer := map[string]any{"user_id": user, "tables": json.RawMessage(b.tables(user))}
	if b.ttl > 0 {
		answer["ttl_seconds"] = b.ttl
	}
	if opening && b.snapshot != nil {
		answer["initial_data"] = json.RawMessage(b.snapshot(body.Channel))
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(answer)
}
