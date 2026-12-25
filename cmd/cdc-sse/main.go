package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/app"
)

// version is set at build time with -ldflags "-X main.version=<tag>".
var version = "dev"

func main() {
	devLog := flag.Bool("dev-log", false, "enable human-readable console log output (stderr)")
	healthcheckFlag := flag.Bool("healthcheck", false, "perform a single GET to /healthz on the local server and exit 0 if 200, 1 otherwise (for distroless container HEALTHCHECK)")
	var configFile string
	flag.Func("config", "`path` of the TOML configuration file (default "+app.DefaultConfigFile+" in the working directory, if it exists)", func(path string) error {
		if path == "" { // an unset variable in a compose file; the default may be absent
			return errors.New("the path is empty")
		}
		configFile = path
		return nil
	})
	flag.Parse()
	if flag.NArg() > 0 { // the flags after it would be ignored, --config among them
		// Not printed: it can be a variable with a password, given without -e.
		fmt.Fprintln(os.Stderr, "unexpected argument: only flags are accepted")
		os.Exit(2)
	}

	if *healthcheckFlag {
		runHealthcheckProbe(configFile)
	}

	var out io.Writer = os.Stderr
	if *devLog {
		out = zerolog.ConsoleWriter{Out: os.Stderr}
	}
	logger := zerolog.New(out).With().Timestamp().Caller().Logger()
	logger.Info().Str("version", version).Msg("starting walera")

	cfg, err := app.LoadConfig(os.Environ(), configFile)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to load configuration")
	}
	// Before the level is applied: a missing file and a lowered limit must show at any level.
	if cfg.File != "" {
		logger.Info().Str("path", cfg.File).Msg("using the configuration file")
	} else {
		logger.Info().Msg("no " + app.DefaultConfigFile + " in the working directory; using environment variables only")
	}
	app.FitMemory(cfg, logger)
	logger = logger.Level(cfg.LogLevel)
	log.SetFlags(0)
	log.SetOutput(app.StdLog{Logger: logger})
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

// healthcheckTarget is the host:port the probe dials for addr: the
// configured host when it names one, loopback when it is a wildcard.
func healthcheckTarget(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "127.0.0.1:8080"
	}
	switch host {
	case "", "0.0.0.0", "::":
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

// No proxy: the probe asks this very container.
var probeClient = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{}}

func healthy(url string) bool {
	resp, err := probeClient.Get(url) //nolint:gosec // G704: self-probe, address from our own config
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func runHealthcheckProbe(configFile string) {
	if !healthy("http://" + healthcheckTarget(app.ListenAddr(configFile)) + "/healthz") {
		os.Exit(1)
	}
	os.Exit(0)
}
