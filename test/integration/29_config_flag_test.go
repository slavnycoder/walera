//go:build integration

package integration

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Walera must not run without the file, and so without its aliases, unnoticed.
// Nothing listens on the database port: a start that gets that far ends there.
func Test29ConfigFlag(t *testing.T) {
	t.Parallel()
	const connect = "connect to PostgreSQL"
	named := writeTOML(t, "auth_ttl = '1m'")
	for name, tc := range map[string]struct {
		args    []string
		inDir   bool // walera.toml in the working directory
		want    string
		connect bool
	}{
		"no file":           {nil, false, "no walera.toml in the working directory", true},
		"default file":      {nil, true, `"path":"walera.toml"`, true},
		"named file":        {[]string{"--config", named}, true, `"path":"` + named + `"`, true},
		"named, absent":     {[]string{"--config", "absent.toml"}, true, "absent.toml: no such file", false},
		"empty path":        {[]string{"--config", ""}, true, "the path is empty", false},
		"argument in front": {[]string{"WALERA_DATABASE_URL=postgres://u:hunter2@db/x", "--config", "absent.toml"}, true, "unexpected argument", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(binaryPath(), tc.args...) //nolint:gosec // G204: fixed test binary path
			cmd.Dir = t.TempDir()
			cmd.Env = []string{
				"WALERA_DATABASE_URL=postgres://u:p@127.0.0.1:1/db", "WALERA_AUTH_URL=https://auth.example",
				"WALERA_LOG_LEVEL=error", "WALERA_AUTH_SECRET=" + authSecret,
			}
			if tc.inDir {
				if err := os.WriteFile(filepath.Join(cmd.Dir, "walera.toml"), []byte("auth_ttl = '2m'"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), tc.want) || strings.Contains(string(out), connect) != tc.connect || strings.Contains(string(out), "hunter2") {
				t.Errorf("err = %v; want %q, connecting: %v; output:\n%s", err, tc.want, tc.connect, out)
			}
		})
	}
}
