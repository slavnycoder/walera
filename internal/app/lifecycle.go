package app

import (
	"context"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

// Run serves until ctx is done (nil) or a part of the service fails (its error).
func (a *App) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	if a.HealthServer != nil {
		a.HealthServer.StartReadinessProbe(runCtx)
	}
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

// Shutdown ends the streams and closes the connections. It follows Run, which
// has told the WAL reader to stop.
func (a *App) Shutdown() {
	shutdownStart := time.Now()
	forceTimer := time.AfterFunc(a.Config.Shutdown.Deadline.Duration(), func() {
		a.Logger.Error().
			Dur("deadline", a.Config.Shutdown.Deadline.Duration()).
			Msg("shutdown: hard cap reached; forced exit")
		os.Exit(1)
	})
	defer forceTimer.Stop()

	a.RouterIndex.Shutdown() // ends the streams the HTTP server waits for
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	if err := a.HTTPServer.Shutdown(ctx); err != nil {
		a.Logger.Error().Err(err).Str("step", "http").Msg("srv.Shutdown error")
	}

	for range a.TxCh { // wait for the reader: it closes its connection, then the channel
	}

	if a.AdminConn != nil {
		if err := (*pgx.Conn)(a.AdminConn).Close(context.Background()); err != nil {
			a.Logger.Warn().
				Err(err).
				Str("step", "admin_conn_close").
				Msg("admin conn close error")
		}
	}

	a.Logger.Info().
		Int64("elapsed_ms", time.Since(shutdownStart).Milliseconds()).
		Msg("shutdown complete")
}
