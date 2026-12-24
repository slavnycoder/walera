package wal

import (
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/walera/walera/internal/config"
)

var pgIdentRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)

type PublicationName string

var pgQualifiedTableRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}\.[A-Za-z_][A-Za-z0-9_]{0,62}$`)

type Config struct {
	PostgresDSN string

	ReplicationDSN string

	PublicationName PublicationName

	// Tables (WALERA_TABLES) is the FOR TABLE list used to create a missing
	// publication and to cross-check an existing one.
	Tables []string

	Aliases Aliases

	SlotNamePrefix string

	SlotHeadroomMin int

	Reconnect ReconnectConfig
}

type ReconnectConfig struct {
	ResetAfterSuccessDuration time.Duration
}

// Defaults are Walera's WAL settings. Only PublicationName, Tables and Aliases
// are configurable; the DSNs come from WALERA_DATABASE_URL.
func Defaults() Config {
	return Config{
		PublicationName: "walera_pub",
		SlotNamePrefix:  "walera",
		SlotHeadroomMin: 2,
		Reconnect:       ReconnectConfig{ResetAfterSuccessDuration: 60 * time.Second},
	}
}

// NewSlotName differs on every call: instances may share a hostname, and after
// a lost connection PostgreSQL may keep the old slot for a while.
func (w Config) NewSlotName(hostname string) string {
	var b strings.Builder
	b.Grow(len(hostname))
	for _, r := range hostname {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r + ('a' - 'A'))
		default:
			b.WriteByte('_')
		}
	}
	host := b.String()                                // ASCII only by now
	suffix := fmt.Sprintf("_%08x", mathrand.Uint32()) //nolint:gosec // unique, not secret
	// PostgreSQL cuts names at 63 bytes, which would lose the suffix.
	room := 63 - len(w.SlotNamePrefix) - len("_") - len(suffix)
	return w.SlotNamePrefix + "_" + host[max(0, len(host)-room):] + suffix
}

// DeriveDSNs splits WALERA_DATABASE_URL into the admin and replication DSNs.
// Its errors never contain the DSN or pgx's error text: both can carry the
// password (userinfo or a password= query parameter).
func DeriveDSNs(base string) (admin, replication string, err error) {
	if base == "" {
		return "", "", errors.New("WALERA_DATABASE_URL is required")
	}
	if !strings.HasPrefix(base, "postgres://") && !strings.HasPrefix(base, "postgresql://") {
		return "", "", errors.New("WALERA_DATABASE_URL must be a postgres:// URL; see README.md#configuration")
	}
	invalid := config.FormatError("WALERA_DATABASE_URL", "",
		"is not a valid PostgreSQL URL (bad host/port/option)", "see README.md#configuration")
	adminURL, err := url.Parse(base)
	if err != nil {
		return "", "", invalid
	}
	for _, param := range strings.Split(adminURL.RawQuery, "&") {
		if param != "" && !strings.Contains(param, "=") {
			return "", "", config.FormatError("WALERA_DATABASE_URL", "",
				"has a parameter without a value", "write & in the password as %26")
		}
	}
	adminQuery := adminURL.Query()
	for key := range adminQuery {
		if strings.EqualFold(key, "replication") {
			delete(adminQuery, key)
		}
	}
	adminURL.RawQuery = adminQuery.Encode()
	admin = adminURL.String()

	if _, err := pgconn.ParseConfig(base); err != nil {
		return "", "", invalid
	}
	if _, err := pgx.ParseConfig(admin); err != nil { // stricter than pgconn, and what pgx.Connect uses
		return "", "", invalid
	}
	u := *adminURL
	q := u.Query()
	// Only pgx knows these; PostgreSQL refuses a connection that sends them.
	for _, name := range []string{"default_query_exec_mode", "statement_cache_capacity", "description_cache_capacity"} {
		q.Del(name)
	}
	q.Set("replication", "database")
	u.RawQuery = q.Encode()
	return admin, u.String(), nil
}

func (c Config) Validate() error {
	var errs []error
	if c.PublicationName != "" && !pgIdentRe.MatchString(string(c.PublicationName)) {
		errs = append(errs, config.FormatError(
			"WALERA_PUBLICATION",
			"",
			"must match PG identifier regex [A-Za-z_][A-Za-z0-9_]{0,62}",
			"choose an unquoted PostgreSQL identifier",
		))
	}
	if c.SlotNamePrefix != "" && !pgIdentRe.MatchString(c.SlotNamePrefix) {
		errs = append(errs, fmt.Errorf("wal: slot name prefix %q is not a PG identifier", c.SlotNamePrefix))
	}
	for i, t := range c.Tables {
		if !pgQualifiedTableRe.MatchString(t) {
			errs = append(errs, config.FormatError(
				fmt.Sprintf("WALERA_TABLES entry %d", i+1),
				"",
				"must be schema-qualified `schema.table` with each segment matching "+pgIdentRe.String(),
				"qualify each table as `<schema>.<table>`",
			))
		}
	}
	errs = append(errs, c.Aliases.validate()...)
	if c.SlotNamePrefix != "" && c.SlotNamePrefix == string(c.PublicationName) {
		errs = append(errs, config.FormatError(
			"WALERA_PUBLICATION",
			"",
			fmt.Sprintf("must differ from the replication slot prefix %q", c.SlotNamePrefix),
			"choose another publication name",
		))
	}
	if c.Reconnect.ResetAfterSuccessDuration <= 0 {
		errs = append(errs, errors.New("wal: reconnect reset duration must be > 0"))
	}
	if len(errs) > 0 {
		return fmt.Errorf("validation failed: %w", errors.Join(errs...))
	}
	return nil
}
