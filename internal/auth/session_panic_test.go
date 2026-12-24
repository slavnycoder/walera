package auth

import (
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
)

func validSessionConfig() SessionConfig {
	return SessionConfig{
		InitialMap: &Whitelist{
			UserID:     "u1",
			Tables:     map[string]map[string]struct{}{"orders": {"id": struct{}{}}},
			TTLSeconds: 60,
		},
		Channel:    "public.orders:1",
		DefaultTTL: 60 * time.Second,
	}
}

func validSessionDeps(t *testing.T) SessionDeps {
	t.Helper()
	rsub := router.NewSubscriber(
		router.SubscriberConfig{
			Kind:   router.KindExact,
			Schema: "public",
			Table:  "orders",
			PK:     "1",
		},
	)

	c := New(Config{
		BackendURL:     "http://127.0.0.1:1",
		RequestTimeout: time.Second,
	}, Deps{Logger: zerolog.Nop(), Metrics: metrics.New()})
	return SessionDeps{
		Sub:    rsub,
		Client: c,
		Logger: zerolog.Nop(),
	}
}

func TestNewSession_PanicsOnNilDeps(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		mutate  func(d *SessionDeps)
		wantMsg string
	}{
		{
			name:    "Sub",
			mutate:  func(d *SessionDeps) { d.Sub = nil },
			wantMsg: "auth.NewSession: Deps.Sub is required",
		},
		{
			name:    "Client",
			mutate:  func(d *SessionDeps) { d.Client = nil },
			wantMsg: "auth.NewSession: Deps.Client is required",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			deps := validSessionDeps(t)
			tc.mutate(&deps)
			assertPanicsWithValue(t, tc.wantMsg, func() {
				_ = NewSession(validSessionConfig(), deps)
			})
		})
	}
}
