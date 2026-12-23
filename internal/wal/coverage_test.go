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

func TestSplitArrayElements(t *testing.T) {
	t.Run("simple unquoted", func(t *testing.T) {
		got, err := splitArrayElements("a,b,c")
		if err != nil {
			t.Fatalf("error: %v", err)
		}
		want := []string{"a", "b", "c"}
		if strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("got %v; want %v", got, want)
		}
	})

	t.Run("quoted with escapes", func(t *testing.T) {
		got, err := splitArrayElements(`"a,b","c\"d","e\\f"`)
		if err != nil {
			t.Fatalf("error: %v", err)
		}

		if len(got) != 3 || got[0] != "a,b" || got[1] != `c"d` || got[2] != `e\f` {
			t.Errorf("got %v", got)
		}
	})

	t.Run("NULL passthrough", func(t *testing.T) {
		got, err := splitArrayElements("a,NULL,c")
		if err != nil {
			t.Fatalf("error: %v", err)
		}
		if len(got) != 3 || got[1] != "NULL" {
			t.Errorf("got %v; expected NULL marker preserved", got)
		}
	})

	t.Run("empty input", func(t *testing.T) {
		got, err := splitArrayElements("")
		if err != nil {
			t.Fatalf("error: %v", err)
		}
		if len(got) != 0 {
			t.Errorf("got %v; want empty slice", got)
		}
	})

	t.Run("unterminated quote — best-effort", func(t *testing.T) {

		if _, err := splitArrayElements(`"unterminated`); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})
}
