package wal

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/rs/zerolog"
)

func TestReader_Run_BackoffAndReconnects(t *testing.T) {
	t.Parallel()

	transient := errors.New("simulated transient PG error")

	r, _ := New(Config{
		PostgresDSN:     "irrelevant",
		ReplicationDSN:  "irrelevant",
		PublicationName: "irrelevant",
		SlotNamePrefix:  "walera",
		Reconnect: ReconnectConfig{
			ResetAfterSuccessDuration: time.Hour,
		},
	}, Deps{Logger: zerolog.Nop()})

	r.rng = rand.New(rand.NewPCG(42, 42))

	r.computeBackoffFn = func(attempt int) time.Duration {
		return 5 * time.Millisecond
	}

	var calls atomic.Int32
	var lastObservedConnected atomic.Bool
	successCh := make(chan struct{}, 1)

	r.runOnceFn = func(ctx context.Context) error {
		n := calls.Add(1)

		r.connected.Store(true)
		defer r.connected.Store(false)
		lastObservedConnected.Store(true)

		if n <= 3 {

			return transient
		}

		successCh <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	runDone := make(chan error, 1)
	go func() {
		runDone <- r.Run(ctx)
	}()

	select {
	case <-successCh:
	case <-time.After(6 * time.Second):
		t.Fatalf("did not reach successful runOnce within 6s; calls=%d", calls.Load())
	}

	if !r.Connected() {
		t.Errorf("Connected() during successful attempt: false; want true")
	}

	cancel()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v; want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of ctx cancellation")
	}

	if got := calls.Load(); got < 4 {
		t.Errorf("runOnceFn calls: %d; want >= 4", got)
	}

	if r.Connected() {
		t.Errorf("Connected() after Run exit: true; want false (deferred Store(false) in runOnce)")
	}
}

func TestReader_Run_CtxCancelDuringBackoff(t *testing.T) {
	t.Parallel()

	r, _ := New(Config{
		SlotNamePrefix: "walera",
		Reconnect: ReconnectConfig{
			ResetAfterSuccessDuration: time.Hour,
		},
	}, Deps{Logger: zerolog.Nop()})

	r.runOnceFn = func(ctx context.Context) error {
		return errors.New("force transient")
	}

	r.computeBackoffFn = func(attempt int) time.Duration { return 30 * time.Second }

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- r.Run(ctx)
	}()

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run: %v; want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of cancel during backoff")
	}
}

func TestReader_ComputeBackoff_CurveAndJitterEnvelope(t *testing.T) {
	t.Parallel()

	r, _ := New(Config{SlotNamePrefix: "walera"}, Deps{Logger: zerolog.Nop()})

	r.rng = rand.New(rand.NewPCG(7, 11))

	curveBases := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
	}

	for attempt := 0; attempt < 10; attempt++ {
		got := r.computeBackoff(attempt)
		idx := attempt
		if idx >= len(curveBases) {
			idx = len(curveBases) - 1
		}
		base := curveBases[idx]
		lower := time.Duration(float64(base) * 0.75)
		upper := time.Duration(float64(base) * 1.25)
		if got < lower || got > upper {
			t.Errorf("computeBackoff(%d) = %v; want in [%v, %v] (base=%v)", attempt, got, lower, upper, base)
		}
	}
}

func TestReader_Run_ResetAfterSuccess(t *testing.T) {
	t.Parallel()

	r, _ := New(Config{
		SlotNamePrefix: "walera",
		Reconnect: ReconnectConfig{
			ResetAfterSuccessDuration: 50 * time.Millisecond,
		},
	}, Deps{Logger: zerolog.Nop()})

	var calls atomic.Int32
	r.computeBackoffFn = func(attempt int) time.Duration { return time.Millisecond }
	r.runOnceFn = func(ctx context.Context) error {
		n := calls.Add(1)

		switch n {
		case 1:
			time.Sleep(100 * time.Millisecond)
			return errors.New("transient after long success")
		case 2:
			return errors.New("immediate transient")
		default:
			<-ctx.Done()
			return ctx.Err()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- r.Run(ctx)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if calls.Load() < 3 {
		t.Fatalf("only %d calls within 5s; want >= 3", calls.Load())
	}

	cancel()
	<-runDone
}

// Connecting reads the certificate files again, so it can fail to parse a URL
// that was valid at startup; pgx quotes that URL.
func TestReader_ConnectErrorOmitsDSN(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "ca.pem")
	r, _ := New(Config{
		ReplicationDSN: "postgres://u@127.0.0.1:1/db?replication=database&password=s3cret&sslrootcert=" + missing,
	}, Deps{Logger: zerolog.Nop()})

	err := r.runOnce(t.Context())
	if err == nil || !strings.Contains(err.Error(), missing) {
		t.Fatalf("err = %v; want the missing file %s named", err, missing)
	}
	if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "postgres://") {
		t.Errorf("err = %q; contains the DSN", err)
	}
}

// fakePostgres accepts connections, answers the startup and the first queries
// of each, and then stays silent with the connection open. It returns host:port.
func fakePostgres(t *testing.T, answerStartup bool, queries int) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	serve := func(c net.Conn) {
		defer c.Close() //nolint:errcheck
		b := pgproto3.NewBackend(c, c)
		if _, err := b.ReceiveStartupMessage(); err != nil {
			return
		}
		if answerStartup {
			b.Send(&pgproto3.AuthenticationOk{})
			b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
		for left := queries; b.Flush() == nil; left-- {
			msg, err := b.Receive()
			if err != nil {
				return
			}
			q, ok := msg.(*pgproto3.Query)
			if !ok || left <= 0 {
				continue
			}
			if strings.HasPrefix(q.String, "CREATE_REPLICATION_SLOT") {
				b.Send(&pgproto3.RowDescription{Fields: make([]pgproto3.FieldDescription, 4)})
				b.Send(&pgproto3.DataRow{Values: [][]byte{[]byte("slot"), []byte("0/10"), nil, []byte("pgoutput")}})
			}
			b.Send(&pgproto3.CommandComplete{CommandTag: []byte("OK")})
			b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return l.Addr().String()
}

// The network can also be silent while the reader reconnects.
func TestReader_SetupTimeout(t *testing.T) {
	old := setupTimeout
	setupTimeout = 100 * time.Millisecond
	t.Cleanup(func() { setupTimeout = old })

	silent := fakePostgres(t, false, 0)
	for name, tc := range map[string]struct{ hosts, want string }{
		"connect":           {silent, "wal: replication connect"},
		"session settings":  {fakePostgres(t, true, 0), "wal: session settings"},
		"start replication": {fakePostgres(t, true, 2), "wal: StartReplication"},
		// Each address has its own time, or a dead first one would hide the next.
		"second address": {silent + "," + fakePostgres(t, true, 0), "wal: session settings"},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := New(Config{
				ReplicationDSN: "postgres://u@" + tc.hosts + "/db?sslmode=disable&replication=database",
				SlotNamePrefix: "walera",
			}, Deps{Logger: zerolog.Nop(), OnSlotCreated: func() {}})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			err := r.runOnce(ctx)
			if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) || !strings.HasPrefix(err.Error(), tc.want) {
				t.Errorf("runOnce = %v (test context: %v); want a timeout in %q", err, ctx.Err(), tc.want)
			}
		})
	}

	t.Run("shorter connect_timeout", func(t *testing.T) {
		setupTimeout = time.Minute
		r, _ := New(Config{ReplicationDSN: "postgres://u@" + silent + "/db?sslmode=disable&connect_timeout=1"}, Deps{Logger: zerolog.Nop()})
		start := time.Now()
		if err := r.runOnce(t.Context()); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 10*time.Second {
			t.Errorf("runOnce = %v after %v; want a timeout after 1s", err, time.Since(start))
		}
	})
}
