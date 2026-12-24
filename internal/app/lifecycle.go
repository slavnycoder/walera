package app

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

type App struct {
	logger      zerolog.Logger
	txCh        <-chan wal.Tx
	broadcaster *router.Broadcaster
	httpServer  *http.Server

	// runs are the parts of the service; an error from one stops them all.
	runs []func(context.Context) error
}

// Run serves until ctx is done (nil) or a part of the service fails (its error).
func (a *App) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	for _, run := range a.runs {
		go func() {
			if err := run(runCtx); err != nil {
				cancel(err)
			}
		}()
	}

	<-runCtx.Done()
	if ctx.Err() != nil {
		return nil
	}
	return context.Cause(runCtx)
}

const shutdownCap = 10 * time.Second

// Shutdown ends the streams and closes the connections. It follows Run, which
// has told the WAL reader to stop.
func (a *App) Shutdown() {
	shutdownStart := time.Now()
	forceTimer := time.AfterFunc(shutdownCap, func() {
		a.logger.Error().
			Dur("deadline", shutdownCap).
			Msg("shutdown: hard cap reached; forced exit")
		os.Exit(1)
	})
	defer forceTimer.Stop()

	a.broadcaster.Shutdown() // ends the streams the HTTP server waits for
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	if err := a.httpServer.Shutdown(ctx); err != nil {
		a.logger.Error().Err(err).Str("step", "http").Msg("srv.Shutdown error")
	}

	for range a.txCh { // wait for the reader: it closes its connection, then the channel
	}

	a.logger.Info().
		Int64("elapsed_ms", time.Since(shutdownStart).Milliseconds()).
		Msg("shutdown complete")
}
