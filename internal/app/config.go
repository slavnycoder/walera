package app

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"unicode"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/config"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

// AppConfig holds the whole Config of each package, so InitializeApp only passes
// them on.
type AppConfig struct {
	File     string // the configuration file in use, if any
	LogLevel zerolog.Level
	Addr     string
	WAL      wal.Config
	Router   router.Config
	Auth     auth.Config
	SSE      sse.Config
	Limits   limits.Config

	connectionsSet bool // WALERA_MAX_CONNECTIONS is not the default
}

// validateHTTP checks Addr and CORSOrigins and, when valid, rewrites
// CORSOrigins to canonical scheme://host form. Errors never echo values.
func validateHTTP(c *AppConfig) error {
	var errs []error
	if _, portStr, err := net.SplitHostPort(c.Addr); err != nil {
		errs = append(errs, config.FormatError("WALERA_ADDR", "is not a valid host:port", `use ":8080" or "host:8080"`))
	} else if port, err := strconv.ParseUint(portStr, 10, 16); err != nil || port == 0 {
		errs = append(errs, config.FormatError("WALERA_ADDR", "port must be in [1, 65535]", `use ":8080" or "host:8080"`))
	}
	var canon []string
	for i, raw := range c.SSE.CORSOrigins {
		o, ok := sse.CanonicalOrigin(raw)
		if !ok {
			errs = append(errs, config.FormatError(fmt.Sprintf("WALERA_CORS_ORIGINS entry %d", i+1), "is not a valid URL with scheme and host", "e.g. https://app.example"))
			continue
		}
		if strings.ContainsFunc(o, func(r rune) bool { return r == '*' || r > unicode.MaxASCII }) {
			errs = append(errs, config.FormatError(fmt.Sprintf("WALERA_CORS_ORIGINS entry %d", i+1), "can never match: there are no wildcards, and browsers send international names in punycode", "list each origin, e.g. https://app.example"))
			continue
		}
		canon = append(canon, o)
	}
	if len(errs) > 0 {
		return fmt.Errorf("http config: validation failed: %w", errors.Join(errs...))
	}
	c.SSE.CORSOrigins = canon
	return nil
}
