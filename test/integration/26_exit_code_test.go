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

	"github.com/jackc/pgx/v5"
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
		"WALERA_AUTH_SECRET=" + authSecret,
	}
	out, _ := busy.CombinedOutput()
	if code := busy.ProcessState.ExitCode(); code != 1 || !strings.Contains(string(out), "address already in use") {
		t.Errorf("busy port: exit code %d, want 1; output:\n%s", code, out)
	}

	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL())
	bin.WaitForReplication(t, 15*time.Second)
	conn, err := pgx.Connect(ctx, pg.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx) //nolint:errcheck
	ordinary := -1
	// The server may take a moment to end the backend of a closed connection.
	for deadline := time.Now().Add(2 * time.Second); ordinary != 0 && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()").Scan(&ordinary); err != nil {
			t.Fatal(err)
		}
	}
	if ordinary != 0 {
		t.Errorf("%d ordinary connections stay open after the startup checks, want 0", ordinary)
	}
	if err := bin.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := bin.wait(); err != nil {
		t.Errorf("SIGTERM: %v, want exit code 0", err)
	}
}

// A supervisor that stops Walera while PostgreSQL does not answer must not see a failure.
func Test26SignalDuringStartupChecks(t *testing.T) {
	t.Parallel()
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close() //nolint:errcheck

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stderr syncBuffer
	cmd := exec.CommandContext(ctx, binaryPath()) //nolint:gosec // G204: fixed test binary path
	cmd.Env = []string{
		"WALERA_DATABASE_URL=postgres://u@" + silent.Addr().String() + "/db?sslmode=disable",
		"WALERA_AUTH_URL=https://auth.example",
		"WALERA_AUTH_SECRET=" + authSecret,
	}
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if err := silent.(*net.TCPListener).SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	conn, err := silent.Accept()
	if err != nil {
		t.Fatalf("Walera did not connect: %v; stderr:\n%s", err, stderr.String())
	}
	defer conn.Close() //nolint:errcheck

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	if out := stderr.String(); err != nil || strings.Contains(out, `"level":"fatal"`) || !strings.Contains(out, "connect to PostgreSQL") {
		t.Errorf("SIGTERM: %v, want exit code 0, no fatal error and the step that waited; stderr:\n%s", err, out)
	}
}
