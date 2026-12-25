package app

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/limits"
)

func TestCgroupMemoryLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, self string
		files      map[string]string
		want       int64
	}{
		{"a container", "0::/\n", map[string]string{"memory.max": "268435456\n"}, 256 << 20},
		{"a systemd unit", "0::/system.slice/walera.service\n", map[string]string{"system.slice/walera.service/memory.max": "268435456\n"}, 256 << 20},
		{"the parent has less", "0::/pod/walera\n", map[string]string{"pod/walera/memory.max": "max\n", "pod/memory.max": "134217728\n"}, 128 << 20},
		{"a group outside the namespace", "0::/../walera\n", map[string]string{"memory.max": "268435456\n"}, 256 << 20},
		{"cgroup v1 and v2", "5:memory:/\n0::/walera\n1:name=systemd:/walera\n", map[string]string{"walera/memory.max": "268435456\n"}, 256 << 20},
		{"cgroup v1", "5:memory:/docker/x\n", map[string]string{"memory/memory.limit_in_bytes": "268435456\n"}, 256 << 20},
		{"cgroup v1 without a limit", "5:memory:/\n", map[string]string{"memory/memory.limit_in_bytes": "9223372036854771712\n"}, 0},
		{"no limit", "0::/\n", map[string]string{"memory.max": "max\n"}, 0},
		{"no cgroups", "", nil, 0},
		{"nonsense", "0::/\n", map[string]string{"memory.max": "lots\n"}, 0},
	} {
		root := t.TempDir()
		for name, content := range tc.files {
			file := filepath.Join(root, name)
			if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got := cgroupMemoryLimit(root, tc.self); got != tc.want {
			t.Errorf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestFitConnections(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		limit     int64
		set, want int
		log       string
	}{
		{"256 MB, nothing set", 256 << 20, 0, 3686, "fewer connections"},
		{"256 MB, a number that fits", 256 << 20, 2000, 2000, ""},
		{"256 MB, a number that does not", 256 << 20, 20_000, 20_000, "may run out of memory"},
		{"16 GB", 16 << 30, 0, 50_000, ""},
	} {
		cfg := &AppConfig{Limits: limits.Defaults()}
		if tc.set > 0 {
			cfg.Limits.GlobalConcurrent, cfg.connectionsSet = tc.set, true
		}
		var log bytes.Buffer
		fitConnections(cfg, tc.limit, zerolog.New(&log))
		if cfg.Limits.GlobalConcurrent != tc.want {
			t.Errorf("%s: %d connections, want %d", tc.name, cfg.Limits.GlobalConcurrent, tc.want)
		}
		if got := log.String(); tc.log == "" && got != "" || !strings.Contains(got, tc.log) {
			t.Errorf("%s: log %q, want %q", tc.name, got, tc.log)
		}
	}
}
