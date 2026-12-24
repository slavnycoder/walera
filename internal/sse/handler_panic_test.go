package sse

import (
	"testing"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/metrics"
)

func validDeps() Deps {
	return Deps{
		Broadcaster: &fakeBroadcaster{},
		WAL:         &stubWAL{},
		Auth:        &auth.Client{},
		Limits:      &limits.Limits{},
		Metrics:     metrics.New(),
	}
}

func TestNewHandler_PanicsOnNilDeps(t *testing.T) {
	t.Parallel()
	for name, unset := range map[string]func(d *Deps){
		"Broadcaster": func(d *Deps) { d.Broadcaster = nil },
		"WAL":         func(d *Deps) { d.WAL = nil },
		"Auth":        func(d *Deps) { d.Auth = nil },
		"Limits":      func(d *Deps) { d.Limits = nil },
		"Metrics":     func(d *Deps) { d.Metrics = nil },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			deps := validDeps()
			unset(&deps)
			defer func() {
				if got, want := recover(), "sse.NewHandler: Deps."+name+" is required"; got != want {
					t.Errorf("panic = %v; want %q", got, want)
				}
			}()
			NewHandler(Config{}, deps)
		})
	}
}
