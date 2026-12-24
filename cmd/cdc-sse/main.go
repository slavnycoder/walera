package main

import (
	"context"
	"flag"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/app"
)

// version is set at build time with -ldflags "-X main.version=<tag>".
var version = "dev"

func main() {
	devLog := flag.Bool("dev-log", false, "enable human-readable console log output (stderr)")
	healthcheckFlag := flag.Bool("healthcheck", false, "perform a single GET to /healthz on the local server and exit 0 if 200, 1 otherwise (for distroless container HEALTHCHECK)")
	flag.Parse()

	if *healthcheckFlag {
		runHealthcheckProbe()
	}

	var out io.Writer = os.Stderr
	if *devLog {
		out = zerolog.ConsoleWriter{Out: os.Stderr}
	}
	logger := zerolog.New(out).With().Timestamp().Caller().Logger()
	logger.Info().Str("version", version).Msg("starting walera")

	cfg, err := app.LoadFromEnv(os.Environ())
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to load configuration")
	}
	logger = logger.Level(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := app.PrepareDatabase(ctx, cfg.WAL, logger); err != nil {
		if ctx.Err() != nil {
			logger.Info().Err(err).Msg("shutdown signal received during the startup checks")
			return
		}
		logger.Fatal().Err(err).Msg("failed to prepare PostgreSQL")
	}
	a := app.InitializeApp(*cfg, logger)

	runErr := a.Run(ctx)
	stop() // a second signal kills the process instead of waiting for Shutdown
	if runErr != nil {
		logger.Error().Err(runErr).Msg("walera failed; shutting down")
	} else {
		logger.Info().Msg("shutdown signal received; starting graceful shutdown sequence")
	}
	a.Shutdown()
	if runErr != nil {
		os.Exit(1) // supervisors restart on failure
	}
}
