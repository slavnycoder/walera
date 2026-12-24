package wal

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/rs/zerolog"
)

func TestReader_Run_Backoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, _ := New(Config{}, Deps{Logger: zerolog.Nop()})
		ctx, cancel := context.WithCancel(t.Context())
		attempts := []struct{ lasts, backoff time.Duration }{
			{0, 1 * time.Second},
			{0, 2 * time.Second},
			{59 * time.Second, 4 * time.Second},
			{60 * time.Second, 1 * time.Second},
			{0, 2 * time.Second},
		}
		n := 0
		var failedAt time.Time
		r.runOnceFn = func(ctx context.Context) error {
			if n > 0 {
				assertBackoff(t, n-1, time.Since(failedAt), attempts[n-1].backoff)
			}
			if n == len(attempts) {
				cancel()
				return ctx.Err()
			}
			time.Sleep(attempts[n].lasts)
			n++
			failedAt = time.Now()
			return errors.New("transient")
		}
		if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v; want context.Canceled", err)
		}
		if n != len(attempts) {
			t.Errorf("%d attempts; want %d", n, len(attempts))
		}
	})
}

func TestReader_Run_CtxCancelDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, _ := New(Config{}, Deps{Logger: zerolog.Nop()})
		r.runOnceFn = func(context.Context) error { return errors.New("transient") }
		const lifetime = 100 * time.Millisecond // the first backoff is longer
		ctx, cancel := context.WithTimeout(t.Context(), lifetime)
		defer cancel()

		start := time.Now()
		if err := r.Run(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != lifetime {
			t.Errorf("Run = %v after %v; want the end of the context after %v", err, time.Since(start), lifetime)
		}
	})
}

func TestComputeBackoff(t *testing.T) {
	t.Parallel()
	curve := []time.Duration{1, 2, 4, 8, 16, 30, 30, 30}
	for attempt, base := range curve {
		assertBackoff(t, attempt, computeBackoff(attempt), base*time.Second)
	}
}

func assertBackoff(t *testing.T, attempt int, got, base time.Duration) {
	t.Helper()
	if got < base*3/4 || got > base*5/4 {
		t.Errorf("backoff after attempt %d = %v; want %v with 25%% of jitter", attempt, got, base)
	}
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

// fakePostgres accepts one connection, answers its first messages (the startup,
// then queries), and stays silent with the connection open. Further connections
// wait in the backlog, just as silent. It returns host:port.
func fakePostgres(t *testing.T, answers int) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close() //nolint:errcheck
		b := pgproto3.NewBackend(c, c)
		if _, err := b.ReceiveStartupMessage(); err != nil {
			return
		}
		if answers > 0 {
			b.Send(&pgproto3.AuthenticationOk{})
			b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
		for left := answers - 1; b.Flush() == nil; left-- {
			msg, err := b.Receive()
			if err != nil {
				return
			}
			q, ok := msg.(*pgproto3.Query)
			if ok && strings.HasPrefix(q.String, "SET ") && !strings.Contains(q.String, "SET wal_sender_timeout = '60s'") {
				t.Errorf("session settings without wal_sender_timeout: %s", q.String)
			}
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
	}()
	return l.Addr().String()
}

// The network can also be silent while the reader reconnects.
func TestReader_SetupTimeout(t *testing.T) {
	old := setupTimeout
	setupTimeout = 100 * time.Millisecond
	t.Cleanup(func() { setupTimeout = old })

	silent := fakePostgres(t, 0)
	for name, tc := range map[string]struct{ hosts, want string }{
		"connect":           {silent, "wal: replication connect"},
		"session settings":  {fakePostgres(t, 1), "wal: session settings"},
		"start replication": {fakePostgres(t, 3), "wal: StartReplication"},
		// Each address has its own time, or a dead first one would hide the next.
		"second address": {silent + "," + fakePostgres(t, 1), "wal: session settings"},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := New(Config{
				ReplicationDSN: "postgres://u@" + tc.hosts + "/db?sslmode=disable&replication=database",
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
