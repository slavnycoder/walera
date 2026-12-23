package wal

import (
	"regexp"
	"strings"
	"testing"
)

func TestConfig_NewSlotName(t *testing.T) {
	cfg := Defaults()
	for _, tc := range []struct{ name, hostname, want string }{
		{"sanitized", "Host-1.local", `^walera_host_1_local_[0-9a-f]{8}$`},
		{"longest kept whole", strings.Repeat("a", 47), `^walera_a{47}_[0-9a-f]{8}$`},
		// Kubernetes puts the unique part of a pod name at the end.
		{"long keeps its end", strings.Repeat("a", 50) + "-7d9f-x2x4z", `^walera_a{36}_7d9f_x2x4z_[0-9a-f]{8}$`},
		{"non-ASCII", "сервер", `^walera_{7}_[0-9a-f]{8}$`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cfg.NewSlotName(tc.hostname)
			if !regexp.MustCompile(tc.want).MatchString(got) {
				t.Errorf("NewSlotName(%q) = %q; want %s", tc.hostname, got, tc.want)
			}
		})
	}
}

// Containers on the host network share a hostname, and each is PID 1.
func TestConfig_NewSlotName_SameHostDiffers(t *testing.T) {
	cfg := Defaults()
	if a, b := cfg.NewSlotName("host"), cfg.NewSlotName("host"); a == b {
		t.Errorf("two slots on one host are both named %q", a)
	}
}
