package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"

	"go.uber.org/automaxprocs/maxprocs"

	"github.com/walera/walera/internal/app"
	"github.com/walera/walera/internal/walconn"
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

	var logger zerolog.Logger
	if *devLog {
		logger = zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr}).
			With().Timestamp().Caller().Logger()
	} else {
		logger = zerolog.New(os.Stderr).With().Timestamp().Caller().Logger()
	}

	undo, err := maxprocs.Set(maxprocs.Logger(func(format string, args ...interface{}) {
		logger.Info().Msgf("maxprocs: "+format, args...)
	}))
	if err != nil {
		logger.Warn().Err(err).Msg("automaxprocs.Set failed")
	}
	defer undo()
	logger.Info().Str("version", version).Msg("starting walera")

	cfg, err := app.LoadFromEnv(os.Environ())
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to load configuration")
	}
	if level, lvlErr := zerolog.ParseLevel(cfg.Log.Level); lvlErr == nil { // LoadFromEnv validated it
		logger = logger.Level(level)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	adminConn, err := walconn.NewAdminConn(ctx, cfg.WAL.PostgresDSN)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to connect to PostgreSQL (admin connection)")
	}

	if err := app.PrepareDatabase(ctx, cfg, logger, adminConn); err != nil {
		closeAdminConnOnErr(logger, adminConn, "PrepareDatabase failure")
		logger.Fatal().Err(err).Msg("failed to prepare PostgreSQL")
	}

	a, cleanup, err := app.InitializeApp(*cfg, logger, adminConn)
	if err != nil {

		closeAdminConnOnErr(logger, adminConn, "InitializeApp failure")
		logger.Fatal().Err(err).Msg("failed to initialize application")
	}
	defer cleanup()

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

func closeAdminConnOnErr(logger zerolog.Logger, c walconn.AdminConn, where string) {
	if cerr := (*pgx.Conn)(c).Close(context.Background()); cerr != nil {
		logger.Warn().Err(cerr).Str("where", where).
			Msg("failed to close admin conn during startup error cleanup")
	}
}
