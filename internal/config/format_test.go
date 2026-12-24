package config_test

import (
	"testing"

	"github.com/walera/walera/internal/config"
)

func TestFormatError(t *testing.T) {
	for remediation, want := range map[string]string{
		"use 1": "WALERA_X must be 0 or 1; use 1",
		"":      "WALERA_X must be 0 or 1",
	} {
		if got := config.FormatError("WALERA_X", "must be 0 or 1", remediation).Error(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}
