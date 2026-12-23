package config_test

import (
	"errors"
	"fmt"
	"io/fs"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/walera/walera/internal/config"
)

func TestConnectError(t *testing.T) {
	const dsn = "postgres://u@h/db?password=s3cret"
	other := errors.New("connection refused")
	for _, tc := range []struct {
		name string
		err  error
		want string
		is   error
	}{
		{"cause", pgconn.NewParseConfigError(dsn, "failed", fs.ErrNotExist), "cannot use the database URL: file does not exist", fs.ErrNotExist},
		{"no cause", pgconn.NewParseConfigError(dsn, "failed", nil), "cannot use the database URL", nil},
		{"wrapped", fmt.Errorf("connect: %w", pgconn.NewParseConfigError(dsn, "failed", fs.ErrNotExist)), "cannot use the database URL: file does not exist", fs.ErrNotExist},
		{"other error", other, "connection refused", other},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := config.ConnectError(tc.err)
			if got.Error() != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
			if tc.is != nil && !errors.Is(got, tc.is) {
				t.Errorf("%q does not wrap %q", got, tc.is)
			}
		})
	}
}
