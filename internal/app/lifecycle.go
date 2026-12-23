package app

import (
	"context"
	"os"
	"sync"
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
// has stopped the WAL reader.
func (a *App) Shutdown() {
	shutdownStart := time.Now()
	forceTimer := time.AfterFunc(a.Config.Shutdown.Deadline.Duration(), func() {
		a.Logger.Error().
			Dur("deadline", a.Config.Shutdown.Deadline.Duration()).
			Msg("shutdown: hard cap reached; forced exit")
		os.Exit(1)
	})
	defer forceTimer.Stop()

	a.shutdownStep1Wave()
	for range a.TxCh { // closed once the reader has closed its connection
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

// shutdownStep1Wave stops the HTTP server and the router at once: the server
// waits for the streams, which end when the router drops them.
func (a *App) shutdownStep1Wave() {
	var wg sync.WaitGroup
	wg.Go(func() {
		stepStart := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
		defer cancel()
		if err := a.HTTPServer.Shutdown(ctx); err != nil {
			a.Logger.Error().Err(err).
				Str("step", "http").
				Int64("elapsed_ms", time.Since(stepStart).Milliseconds()).
				Msg("srv.Shutdown error")
			return
		}
		a.Logger.Info().
			Str("step", "http").
			Int64("elapsed_ms", time.Since(stepStart).Milliseconds()).
			Msg("http.Server shutdown complete")
	})
	wg.Go(func() {
		stepStart := time.Now()
		a.RouterIndex.Shutdown()
		a.Logger.Info().
			Str("step", "broadcast").
			Int64("elapsed_ms", time.Since(stepStart).Milliseconds()).
			Msg("router drain complete")
	})
	wg.Wait()
}
