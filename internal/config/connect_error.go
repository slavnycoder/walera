package config

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
)

// ConnectError strips the database URL from an error of pgx.Connect or
// pgconn.Connect. pgx quotes a URL it cannot parse and hides only the password
// before the @, not ?password=.
func ConnectError(err error) error {
	var parseErr *pgconn.ParseConfigError
	if !errors.As(err, &parseErr) {
		return err
	}
	const msg = "cannot use the database URL"
	if cause := parseErr.Unwrap(); cause != nil {
		return fmt.Errorf("%s: %w", msg, cause)
	}
	return errors.New(msg)
}
