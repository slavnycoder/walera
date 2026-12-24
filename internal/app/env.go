package app

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/config"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

// envVars is every variable Walera reads. Any other WALERA_* variable fails
// startup, so a typo or a v3 name never silently falls back to a default.
var envVars = []string{
	"WALERA_DATABASE_URL", "WALERA_AUTH_URL", "WALERA_ADDR", "WALERA_PUBLICATION",
	"WALERA_TABLES", "WALERA_CORS_ORIGINS", "WALERA_AUTH_TTL",
	"WALERA_AUTH_FORWARD_COOKIES", "WALERA_AUTH_FORWARD_HEADERS",
	"WALERA_AUTH_ALLOW_PLAINTEXT", "WALERA_MAX_CONNECTIONS",
	"WALERA_MAX_STREAMS_PER_USER", "WALERA_LOG_LEVEL",
}

// k8sServiceLinkRe matches the docker-link-style variables Kubernetes injects
// into every pod for each Service (enableServiceLinks defaults to true): a
// Service named "walera" or "walera-<anything>" (e.g. walera-postgresql)
// yields WALERA_*_SERVICE_HOST, WALERA_*_PORT_5432_TCP_ADDR and so on.
// Rejecting them would crash-loop Walera in its own namespace.
var k8sServiceLinkRe = regexp.MustCompile(
	`^WALERA_([A-Z0-9][A-Z0-9_]*_)?(SERVICE_HOST|SERVICE_PORT(_[A-Z0-9][A-Z0-9_]*)?|PORT(_[0-9]+_(TCP|UDP|SCTP)(_(PROTO|PORT|ADDR))?)?)$`,
)

// LoadConfig builds the configuration from environ (os.Environ() format) and the
// configuration file, see readFile; a variable that is set wins over the file.
// Errors name variables, never their values.
func LoadConfig(environ []string, configFile string) (*AppConfig, error) {
	env := map[string]string{}
	var unknown []string
	for _, kv := range environ {
		k, v, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(k, "WALERA_") {
			continue
		}
		if !slices.Contains(envVars, k) {
			if k8sServiceLinkRe.MatchString(k) {
				continue
			}
			unknown = append(unknown, k)
			continue
		}
		env[k] = v
	}
	var errs []error
	if len(unknown) > 0 {
		slices.Sort(unknown)
		errs = append(errs, fmt.Errorf("unknown environment variables: %s (see README for the list)", strings.Join(unknown, ", ")))
	}

	file, used, err := readFile(configFile)
	if err != nil {
		// Checking the rest would report everything the file sets as missing.
		return nil, fmt.Errorf("config: %w", errors.Join(append(errs, err)...))
	}
	errs = append(errs, file.fillEnv(env)...)

	cfg := &AppConfig{
		File:     used,
		Log:      LogConfig{Level: "info"},
		HTTP:     defaultHTTP(),
		WAL:      wal.Defaults(),
		Auth:     auth.Defaults(),
		Limits:   limits.Defaults(),
		Router:   router.Defaults(),
		Shutdown: ShutdownConfig{Deadline: ShutdownDeadline(10 * time.Second)},
	}

	// DeriveDSNs reports a missing WALERA_DATABASE_URL itself.
	admin, repl, err := wal.DeriveDSNs(env["WALERA_DATABASE_URL"]) // never echoes the DSN
	if err != nil {
		errs = append(errs, err)
	}
	cfg.WAL.PostgresDSN, cfg.WAL.ReplicationDSN = admin, repl
	cfg.Auth.BackendURL = env["WALERA_AUTH_URL"] // auth.Validate reports it missing
	if v := env["WALERA_ADDR"]; v != "" {
		cfg.HTTP.Addr = v
	}
	// Unquoted identifiers: PostgreSQL folds them to lower case, so fold here
	// too or catalog lookups by the configured name miss what CREATE made.
	if v := env["WALERA_PUBLICATION"]; v != "" {
		cfg.WAL.PublicationName = wal.PublicationName(strings.ToLower(v))
	}
	cfg.WAL.Tables = splitList(strings.ToLower(env["WALERA_TABLES"]))
	cfg.WAL.Aliases = file.Aliases
	cfg.HTTP.CORSOrigins = splitList(env["WALERA_CORS_ORIGINS"])
	cfg.Auth.ForwardedCookies = splitList(env["WALERA_AUTH_FORWARD_COOKIES"])
	cfg.Auth.ForwardedHeaders = splitList(env["WALERA_AUTH_FORWARD_HEADERS"])

	if v := env["WALERA_AUTH_TTL"]; v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			errs = append(errs, config.FormatError("WALERA_AUTH_TTL", "", "must be a duration >= 1s", "e.g. 60s or 5m"))
		} else {
			cfg.Auth.DefaultTTLSeconds = int(d / time.Second)
		}
	}
	switch env["WALERA_AUTH_ALLOW_PLAINTEXT"] {
	case "", "0":
	case "1":
		cfg.Auth.AllowPlaintext = true
	default:
		errs = append(errs, config.FormatError("WALERA_AUTH_ALLOW_PLAINTEXT", "", "must be 0 or 1", ""))
	}
	setLimit := func(name string, limit *int) {
		if v := env[name]; v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				errs = append(errs, config.FormatError(name, "", "must be a positive integer", ""))
			} else {
				*limit = n
			}
		}
	}
	setLimit("WALERA_MAX_CONNECTIONS", &cfg.Limits.GlobalConcurrent)
	setLimit("WALERA_MAX_STREAMS_PER_USER", &cfg.Limits.PerUserConcurrentMax)
	if v := env["WALERA_LOG_LEVEL"]; v != "" {
		switch lv := strings.ToLower(v); lv {
		case "debug", "info", "warn", "error":
			cfg.Log.Level = lv
		default:
			errs = append(errs, config.FormatError("WALERA_LOG_LEVEL", "", "must be debug, info, warn or error", ""))
		}
	}

	for _, v := range []interface{ Validate() error }{cfg.WAL, cfg.Auth, cfg.Limits, cfg.Router} {
		if err := v.Validate(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := validateHTTP(&cfg.HTTP); err != nil {
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		if used != "" { // a variable named below may have its value from there
			return nil, fmt.Errorf("config, with the file %s: %w", used, err)
		}
		return nil, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
