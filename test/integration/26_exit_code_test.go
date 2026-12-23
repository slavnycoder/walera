//go:build integration

package integration

import (
	"context"
	"net"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Supervisors restart on a non-zero exit code.
func Test26ExitCode(t *testing.T) {
	t.Parallel()
	pg, auth := NewPG(t), NewMockAuth(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	busy := exec.CommandContext(ctx, binaryPath()) //nolint:gosec // G204: fixed test binary path
	busy.Env = []string{
		"WALERA_DATABASE_URL=" + pg.DSN, "WALERA_AUTH_URL=" + auth.URL(), "WALERA_AUTH_ALLOW_PLAINTEXT=1",
		"WALERA_PUBLICATION=cdc_sse_streamer", "WALERA_ADDR=" + ln.Addr().String(),
	}
	out, _ := busy.CombinedOutput()
	if code := busy.ProcessState.ExitCode(); code != 1 || !strings.Contains(string(out), "address already in use") {
		t.Errorf("busy port: exit code %d, want 1; output:\n%s", code, out)
	}

	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	bin.WaitForReplication(t, 15*time.Second)
	if err := bin.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := bin.wait(); err != nil {
		t.Errorf("SIGTERM: %v, want exit code 0", err)
	}
}
