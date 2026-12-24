package auth_test

import (
	"strings"
	"testing"

	"github.com/walera/walera/internal/auth"
)

func validCfg() auth.Config {
	cfg := auth.Defaults()
	cfg.BackendURL = "https://auth.example/test"
	return cfg
}

func TestValidate_RejectsZeroTTL(t *testing.T) {
	cfg := validCfg()
	cfg.DefaultTTLSeconds = 0
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "WALERA_AUTH_TTL") {
		t.Fatalf("Validate: err = %v; want WALERA_AUTH_TTL rejected", err)
	}
}

func TestValidate_ForwardedHeaders_RejectsReserved(t *testing.T) {
	for _, name := range []string{
		"Authorization", "Host", "Content-Length", "Content-Type", "Accept",
		"Connection", "Transfer-Encoding", "Cookie", "X-Request-ID", "Origin",
		"authorization", "x-request-id", // any case
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validCfg()
			cfg.ForwardedHeaders = []string{name}
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "reserved header managed by Walera") {
				t.Fatalf("Validate: err = %v; want reserved-header rejection for %q", err, name)
			}
		})
	}
}

// The backend URL may carry credentials, so errors name the variable only.
func TestValidate_BackendURLRules(t *testing.T) {
	cases := []struct {
		name string
		url  string
		want string
	}{
		{"bad scheme", "ftp://user:hunter2@example.com", "scheme must be"},
		{"empty host", "https://", "host is empty"},
		{"unparseable URL", "https://user:hunter2@example.com/\x7f", "is not a valid URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCfg()
			cfg.BackendURL = tc.url
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "WALERA_AUTH_URL") || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate: err = %v; want WALERA_AUTH_URL %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "hunter2") {
				t.Fatalf("err = %q; leaked URL credentials", err)
			}
		})
	}
}
