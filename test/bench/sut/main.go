// Command sut is cmd/cdc-sse with pprof and a few limits open for experiments.
package main

import (
	"context"
	"net/http"
	_ "net/http/pprof" //nolint:gosec // on loopback, for the stand only
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"syscall"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/app"
)

func main() {
	logger := zerolog.New(os.Stderr).With().Timestamp().Logger()
	cfg, err := app.LoadConfig(os.Environ(), "")
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to load configuration")
	}
	for name, limit := range map[string]*int{
		"BENCH_OPENING_GLOBAL_MAX": &cfg.Limits.OpeningGlobalMax,
		"BENCH_EXACT_BUFFER":       &cfg.SSE.ExactBuffer,
		"BENCH_WILDCARD_BUFFER":    &cfg.SSE.WildcardBuffer,
	} {
		if v := os.Getenv(name); v != "" {
			if *limit, err = strconv.Atoi(v); err != nil {
				logger.Fatal().Str("variable", name).Msg("not a number")
			}
		}
	}
	runtime.SetMutexProfileFraction(100)
	runtime.SetBlockProfileRate(100_000) // ns
	go func() {
		err := http.ListenAndServe(os.Getenv("BENCH_PPROF_ADDR"), nil) //nolint:gosec // loopback
		logger.Fatal().Err(err).Msg("pprof")
	}()

	app.FitMemory(cfg, logger)
	logger = logger.Level(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := app.PrepareDatabase(ctx, cfg.WAL, logger); err != nil {
		logger.Fatal().Err(err).Msg("failed to prepare PostgreSQL")
	}
	a := app.InitializeApp(*cfg, logger)
	if err := a.Run(ctx); err != nil {
		logger.Fatal().Err(err).Msg("walera failed")
	}
	a.Shutdown()
}
