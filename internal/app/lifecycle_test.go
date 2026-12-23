package app

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

func init() {
	zerolog.TimeFieldFormat = time.RFC3339Nano
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newTestApp(
	t *testing.T,
	logSink *syncBuffer,
	shutdownDeadline time.Duration,
) *App {
	t.Helper()

	reg := metrics.New()
	enc := sse.NewEncoder(64 * 1024)

	bcast := router.New(router.Config{}, router.Deps{
		Logger:  zerolog.Nop(),
		Metrics: reg,
		Encoder: enc,
	})

	httpSrv := &http.Server{Addr: "127.0.0.1:0"}

	logger := zerolog.New(logSink).With().Timestamp().Logger()

	cfg := &AppConfig{}
	cfg.Shutdown.Deadline = ShutdownDeadline(shutdownDeadline)

	return &App{
		Config:      cfg,
		Logger:      logger,
		Metrics:     reg,
		RouterIndex: bcast,
		HTTPServer:  httpSrv,
	}
}

// A panic in one part must crash the process, not leave it running headless.
func TestApp_RunnablePanicCrashesProcess(t *testing.T) {
	if os.Getenv("WALERA_PANIC_CHILD") == "1" {
		a := &App{runs: []func(context.Context) error{
			func(context.Context) error { panic("boom") },
		}}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = a.Run(ctx)
		os.Exit(0) // reached only if the panic was swallowed
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestApp_RunnablePanicCrashesProcess$")
	cmd.Env = append(os.Environ(), "WALERA_PANIC_CHILD=1")
	err := cmd.Run()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 2 {
		t.Fatalf("child exit = %v; want exit code 2 (unrecovered panic)", err)
	}
}

func TestApp_Shutdown(t *testing.T) {
	t.Parallel()
	logSink := &syncBuffer{}
	a := newTestApp(t, logSink, 5*time.Second)
	sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: "t"})
	a.RouterIndex.Register(sub)
	txCh := make(chan wal.Tx, 1)
	txCh <- wal.Tx{} // nobody routes any more
	close(txCh)
	a.TxCh = txCh

	a.Shutdown()
	if got := sub.Reason(); got != "shutdown" {
		t.Errorf("subscriber dropped with %q, want shutdown", got)
	}
	if err := a.HTTPServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		t.Errorf("HTTP server after Shutdown: %v, want %v", err, http.ErrServerClosed)
	}
	if !strings.Contains(logSink.String(), "shutdown complete") {
		t.Errorf("log does not end the shutdown: %s", logSink)
	}
}
