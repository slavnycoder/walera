//go:build integration

package integration

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func binaryPath() string {
	if abs, err := filepath.Abs("../../testbin/cdc-sse"); err == nil {
		return abs
	}
	return "./testbin/cdc-sse"
}

type Harness struct {
	PG     *PG
	Auth   *MockAuth
	Binary *Binary
	Client *Client
}

type SpawnBinaryOption func(*spawnConfig)

type spawnConfig struct {
	withoutPlaintextEnv bool
	globalConcurrent    int
	maxStreamsPerUser   int
	forwardedCookies    []string
	forwardedHeaders    []string
	bootstrapAutoTables []string
	configFile          string
}

func WithoutPlaintextAllow() SpawnBinaryOption {
	return func(c *spawnConfig) { c.withoutPlaintextEnv = true }
}

// WithGlobalConcurrent sets WALERA_MAX_CONNECTIONS so the 503 admission
// path is reachable with a handful of held connections.
func WithGlobalConcurrent(n int) SpawnBinaryOption {
	return func(c *spawnConfig) { c.globalConcurrent = n }
}

// WithMaxStreamsPerUser sets WALERA_MAX_STREAMS_PER_USER.
func WithMaxStreamsPerUser(n int) SpawnBinaryOption {
	return func(c *spawnConfig) { c.maxStreamsPerUser = n }
}

// WithForwardedCookies sets WALERA_AUTH_FORWARD_COOKIES so the named client
// cookies are threaded from the SSE handshake into the OpenSession backend call.
func WithForwardedCookies(names ...string) SpawnBinaryOption {
	return func(c *spawnConfig) { c.forwardedCookies = append(c.forwardedCookies, names...) }
}

// WithForwardedHeaders sets WALERA_AUTH_FORWARD_HEADERS so the named client
// headers are threaded from the SSE handshake into the OpenSession backend call.
func WithForwardedHeaders(names ...string) SpawnBinaryOption {
	return func(c *spawnConfig) { c.forwardedHeaders = append(c.forwardedHeaders, names...) }
}

// WithBootstrapAuto sets WALERA_TABLES to the given explicit table list, for
// tests that exercise Walera's own publication-creation path (the publication
// they use must not exist yet).
func WithBootstrapAuto(tables ...string) SpawnBinaryOption {
	return func(c *spawnConfig) { c.bootstrapAutoTables = tables }
}

// WithConfigFile passes --config. The harness sets its own variables, and
// those win over the file.
func WithConfigFile(path string) SpawnBinaryOption {
	return func(c *spawnConfig) { c.configFile = path }
}

func NewHarness(t *testing.T, opts ...SpawnBinaryOption) *Harness {
	t.Helper()
	if _, err := os.Stat(binaryPath()); err != nil {
		t.Skipf("%s missing — run `make testbin` (or `go build -o testbin/cdc-sse ./cmd/cdc-sse`) first: %v", binaryPath(), err)
	}

	pg := NewPG(t)
	auth := NewMockAuth(t)
	bin := SpawnBinary(t, pg.DSN, pg.ReplicationDSN(), auth.URL(), opts...)
	bin.WaitForReplication(t, 15*time.Second)
	client := NewClient(bin.BaseURL())

	return &Harness{
		PG:     pg,
		Auth:   auth,
		Binary: bin,
		Client: client,
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *syncBuffer) waitFor(t *testing.T, substr string, d time.Duration) {
	t.Helper()
	for deadline := time.Now().Add(d); !strings.Contains(s.String(), substr); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no %q within %v in:\n%s", substr, d, s.String())
		}
	}
}

type Binary struct {
	cmd       *exec.Cmd
	wait      func() error // cmd.Wait, which may be called only once
	stderrBuf *syncBuffer
	addr      string
}

func (b *Binary) BaseURL() string { return b.addr }

func (b *Binary) Stderr() string { return b.stderrBuf.String() }

// WaitForStderr polls the binary's stderr until it contains substr.
func (b *Binary) WaitForStderr(t *testing.T, substr string, d time.Duration) {
	t.Helper()
	b.stderrBuf.waitFor(t, substr, d)
}

// WaitForReplication blocks until Walera streams from its first slot; before
// that it refuses streams. It cannot wait for a reconnect: the first start's
// log line would satisfy it at once.
func (b *Binary) WaitForReplication(t *testing.T, d time.Duration) {
	t.Helper()
	b.WaitForStderr(t, "replication started", d)
}

func (b *Binary) Signal(sig syscall.Signal) error {
	if b.cmd == nil || b.cmd.Process == nil {
		return fmt.Errorf("binary: no process")
	}
	return b.cmd.Process.Signal(sig)
}

func SpawnBinary(t *testing.T, pgDSN, replicationDSN, mockAuthURL string, opts ...SpawnBinaryOption) *Binary {
	t.Helper()

	_ = replicationDSN
	port := freePort(t)
	addr := "127.0.0.1:" + port

	sc := spawnConfig{}
	for _, opt := range opts {
		opt(&sc)
	}
	if sc.globalConcurrent == 0 {
		sc.globalConcurrent = 100
	}

	// The fixture publication is created by testdata/001_publication.sql, so
	// Walera only verifies it unless WithBootstrapAuto lists tables.
	env := []string{
		"WALERA_DATABASE_URL=" + pgDSN,
		"WALERA_AUTH_URL=" + mockAuthURL,
		"WALERA_AUTH_SECRET=" + authSecret,
		"WALERA_ADDR=" + addr,
		"WALERA_PUBLICATION=cdc_sse_streamer",
		"WALERA_AUTH_TTL=1s",
		"WALERA_MAX_CONNECTIONS=" + strconv.Itoa(sc.globalConcurrent),
		"WALERA_LOG_LEVEL=debug",
	}
	if sc.maxStreamsPerUser > 0 {
		env = append(env, "WALERA_MAX_STREAMS_PER_USER="+strconv.Itoa(sc.maxStreamsPerUser))
	}
	if !sc.withoutPlaintextEnv {
		env = append(env, "WALERA_AUTH_ALLOW_PLAINTEXT=1")
	}
	if len(sc.bootstrapAutoTables) > 0 {
		env = append(env, "WALERA_TABLES="+strings.Join(sc.bootstrapAutoTables, ","))
	}
	if len(sc.forwardedCookies) > 0 {
		env = append(env, "WALERA_AUTH_FORWARD_COOKIES="+strings.Join(sc.forwardedCookies, ","))
	}
	if len(sc.forwardedHeaders) > 0 {
		env = append(env, "WALERA_AUTH_FORWARD_HEADERS="+strings.Join(sc.forwardedHeaders, ","))
	}

	var args []string
	if sc.configFile != "" {
		args = append(args, "--config", sc.configFile)
	}

	stderrBuf := &syncBuffer{}
	cmd := exec.Command(binaryPath(), args...) //nolint:gosec // G204: fixed repo-relative test binary path, no external input
	cmd.Stderr = stderrBuf
	cmd.Stdout = nil
	// Host WALERA_* variables would either override the fixture or, being
	// unknown, fail startup.
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "WALERA_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, env...)

	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("binary start: %v", err)
	}
	wait := sync.OnceValue(cmd.Wait)

	t.Cleanup(func() {
		if cmd.Process == nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		doneCh := make(chan error, 1)
		go func() { doneCh <- wait() }()
		select {
		case err := <-doneCh:
			if err != nil {
				t.Logf("binary exited with error after SIGTERM: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Logf("binary did not exit on SIGTERM within 10s; sending SIGKILL\nstderr:\n%s", stderrBuf.String())
			_ = cmd.Process.Kill()
			if err := <-doneCh; err != nil {
				t.Logf("binary exited with error after SIGKILL: %v", err)
			}
		}
	})

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			_ = conn.Close()
			return &Binary{cmd: cmd, wait: wait, stderrBuf: stderrBuf, addr: "http://" + addr}
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("binary did not start listening at %s within 10s\nstderr:\n%s", addr, stderrBuf.String())
	return nil
}

// Below the range from which the kernel picks ports for outgoing connections: a
// port from there could be taken before Walera listens on it. The random start
// makes overlap unlikely between test processes that run at the same time.
var nextPort atomic.Uint32

func init() { nextPort.Store(20000 + rand.Uint32N(10000)) } //nolint:gosec // a port number is not a secret

func freePort(t *testing.T) string {
	t.Helper()
	var err error
	for range 100 {
		port := strconv.Itoa(int(nextPort.Add(1)))
		var l net.Listener
		if l, err = net.Listen("tcp", "127.0.0.1:"+port); err == nil {
			_ = l.Close()
			return port
		}
	}
	t.Fatalf("no free port: %v", err)
	return ""
}
