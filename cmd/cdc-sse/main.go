package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"github.com/rs/zerolog"

	"go.uber.org/automaxprocs/maxprocs"

	"github.com/walera/walera/internal/app"
)

// version is set at build time with -ldflags "-X main.version=<tag>".
var version = "dev"

func main() {
	devLog := flag.Bool("dev-log", false, "enable human-readable console log output (stderr)")
	healthcheckFlag := flag.Bool("healthcheck", false, "perform a single GET to /healthz on the local server and exit 0 if 200, 1 otherwise (for distroless container HEALTHCHECK)")
	configFile := flag.String("config", "", "path of the TOML configuration file (default "+app.DefaultConfigFile+" in the working directory, if it exists)")
	flag.Parse()

	if *healthcheckFlag {
		runHealthcheckProbe(*configFile)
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

	cfg, err := app.LoadConfig(os.Environ(), *configFile)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to load configuration")
	}
	if level, lvlErr := zerolog.ParseLevel(cfg.Log.Level); lvlErr == nil { // LoadConfig validated it
		logger = logger.Level(level)
	}
	if cfg.File != "" {
		logger.Info().Str("path", cfg.File).Msg("using the configuration file")
	} else {
		logger.Info().Msg("no " + app.DefaultConfigFile + " in the working directory; using environment variables only")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := app.PrepareDatabase(ctx, cfg, logger); err != nil {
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
