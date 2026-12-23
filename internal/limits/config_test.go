package limits_test

import (
	"strings"
	"testing"
	"time"

	"github.com/walera/walera/internal/limits"
)

func TestDefaults(t *testing.T) {
	cfg := limits.Defaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Defaults().Validate: %v", err)
	}
	if cfg.GlobalConcurrent != 50000 {
		t.Errorf("GlobalConcurrent = %d; want 50000", cfg.GlobalConcurrent)
	}
	if cfg.PerUserConcurrentMax != 100 {
		t.Errorf("PerUserConcurrentMax = %d; want 100", cfg.PerUserConcurrentMax)
	}
	if cfg.OpeningMax != 10 || cfg.OpenWait != 10*time.Second {
		t.Errorf("OpeningMax, OpenWait = %d, %v; want 10, 10s", cfg.OpeningMax, cfg.OpenWait)
	}
}

func TestValidate_RequiresPositiveGlobalConcurrent(t *testing.T) {
	cfg := limits.Defaults()
	cfg.GlobalConcurrent = 0
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "WALERA_MAX_CONNECTIONS must be > 0") {
		t.Fatalf("Validate: err = %v; want WALERA_MAX_CONNECTIONS > 0", err)
	}
}

func TestValidate_RequiresPositivePerUserConcurrent(t *testing.T) {
	cfg := limits.Defaults()
	cfg.PerUserConcurrentMax = 0
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "WALERA_MAX_STREAMS_PER_USER must be > 0") {
		t.Fatalf("Validate: err = %v; want per-user limit > 0", err)
	}
}

func TestValidate_RequiresPositiveOpening(t *testing.T) {
	cfg := limits.Defaults()
	cfg.OpeningMax, cfg.OpenWait = 0, 0
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "opening limit must be > 0") || !strings.Contains(err.Error(), "open wait must be > 0") {
		t.Fatalf("Validate: err = %v; want both named", err)
	}
}
