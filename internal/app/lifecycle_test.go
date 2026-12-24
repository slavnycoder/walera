package app

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

func untilDone(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestApp_Run_ReturnsTheFirstFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("boom")
		others := make(chan struct{})
		a := &App{runs: []func(context.Context) error{
			func(context.Context) error { time.Sleep(time.Second); return boom },
			func(ctx context.Context) error { defer close(others); return untilDone(ctx) },
		}}
		if err := a.Run(t.Context()); !errors.Is(err, boom) {
			t.Errorf("Run = %v, want %v", err, boom)
		}
		<-others // stopped too: synctest reports a deadlock otherwise
	})
}

func TestApp_Run_SignalIsNotAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		a := &App{runs: []func(context.Context) error{untilDone, untilDone}}
		if err := a.Run(ctx); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	})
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
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		txCh := make(chan wal.Tx, 1)
		a := &App{
			logger: zerolog.New(&log),
			txCh:   txCh,
			broadcaster: router.New(router.Config{}, router.Deps{
				Logger: zerolog.Nop(), Metrics: metrics.New(), Encoder: sse.NewEncoder(1024),
			}),
			httpServer: &http.Server{},
		}
		sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: "t"})
		a.broadcaster.Register(sub)
		const readerStops = time.Second
		go func() {
			txCh <- wal.Tx{} // nobody routes any more
			time.Sleep(readerStops)
			close(txCh)
		}()

		start := time.Now()
		a.Shutdown()
		if d := time.Since(start); d != readerStops {
			t.Errorf("Shutdown took %v, want %v: until the WAL reader has closed the channel", d, readerStops)
		}
		if got := sub.Reason(); got != "shutdown" {
			t.Errorf("subscriber dropped with %q, want shutdown", got)
		}
		if err := a.httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("HTTP server after Shutdown: %v, want %v", err, http.ErrServerClosed)
		}
		if !strings.Contains(log.String(), "shutdown complete") {
			t.Errorf("log does not end the shutdown: %s", &log)
		}
	})
}
