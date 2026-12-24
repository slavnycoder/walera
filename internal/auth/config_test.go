package auth_test

import (
	"strings"
	"testing"

	"github.com/walera/walera/internal/auth"
)

func validCfg() auth.Config {
	cfg := auth.Defaults()
	cfg.BackendURL = "https://auth.example/test"
	cfg.Secret = strings.Repeat("s", 32)
	return cfg
}

func TestValidate_ForwardedHeaders_RejectsReserved(t *testing.T) {
	for _, name := range []string{
		"Authorization", "Host", "Content-Length", "Content-Type", "Accept",
		"Connection", "Transfer-Encoding", "Cookie", "X-Request-ID", "Origin", "X-Walera-Secret",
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

func TestValidate_Secret(t *testing.T) {
	for name, tc := range map[string]struct{ secret, want string }{
		"missing":  {"", "WALERA_AUTH_SECRET is required"},
		"short":    {"hunter2" + strings.Repeat("s", 24), "at least 32"},
		"space":    {"hunter2 " + strings.Repeat("s", 32), "at least 32"},
		"newline":  {"hunter2" + strings.Repeat("s", 32) + "\n", "line breaks"},
		"no ASCII": {"hunter2" + strings.Repeat("я", 32), "at least 32"},
		"fits":     {"hunter2" + strings.Repeat("s", 25), ""},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validCfg()
			cfg.Secret = tc.secret
			err := cfg.Validate()
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("Validate: err = %v; want %q", err, tc.want)
			}
			if err != nil && strings.Contains(err.Error(), "hunter2") {
				t.Errorf("the secret is in the error: %v", err)
			}
		})
	}
}
