package wal_test

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/walera/walera/internal/wal"
)

func TestDeriveDSNs(t *testing.T) {
	t.Run("empty rejected", func(t *testing.T) {
		_, _, err := wal.DeriveDSNs("")
		if err == nil || !strings.Contains(err.Error(), "WALERA_DATABASE_URL is required") {
			t.Fatalf("DeriveDSNs(\"\"): err = %v; want 'WALERA_DATABASE_URL is required'", err)
		}
	})

	t.Run("valid preserves sslmode and derives replication", func(t *testing.T) {
		base := "postgres://u:p@h:5432/db?sslmode=disable"
		admin, repl, err := wal.DeriveDSNs(base)
		if err != nil {
			t.Fatalf("DeriveDSNs: unexpected error: %v", err)
		}
		if admin != base {
			t.Errorf("admin = %q; want the base unchanged %q", admin, base)
		}
		if !strings.Contains(repl, "replication=database") {
			t.Errorf("repl = %q; want replication=database added", repl)
		}
		if !strings.Contains(repl, "sslmode=disable") {
			t.Errorf("repl = %q; want sslmode=disable preserved", repl)
		}
	})

	t.Run("unparseable rejected and redacted", func(t *testing.T) {
		_, _, err := wal.DeriveDSNs("postgres://u:topsecret@h/db?sslmode=bad\x00mode")
		if err == nil {
			t.Fatal("DeriveDSNs: err = nil; want parse error")
		}
		if !strings.Contains(err.Error(), "WALERA_DATABASE_URL") {
			t.Errorf("err = %q; want substring 'WALERA_DATABASE_URL'", err.Error())
		}
		if !strings.Contains(err.Error(), "is not a valid PostgreSQL URL") {
			t.Errorf("err = %q; want substring 'is not a valid PostgreSQL URL'", err.Error())
		}
		if strings.Contains(err.Error(), "topsecret") {
			t.Errorf("err leaks password: %s", err.Error())
		}
	})

	t.Run("bad option without a host rejected", func(t *testing.T) {
		if _, _, err := wal.DeriveDSNs("postgres://?target_session_attrs=bad"); err == nil {
			t.Error("err = nil; want the URL refused")
		}
	})

	// An empty template must not mean the local socket.
	t.Run("nothing to connect to rejected", func(t *testing.T) {
		for _, url := range []string{"postgres://", "postgresql://", "postgres://?replication=database", "postgres://?sslmode=disable"} {
			if _, _, err := wal.DeriveDSNs(url); err == nil || !strings.Contains(err.Error(), "is not a valid PostgreSQL URL") {
				t.Errorf("%s: err = %v; want the URL refused", url, err)
			}
		}
		for _, url := range []string{"postgres:///db", "postgres://u@"} {
			if _, _, err := wal.DeriveDSNs(url); err != nil {
				t.Errorf("%s, on the local socket: %v", url, err)
			}
		}
	})

	t.Run("base containing replication parameter is normalized", func(t *testing.T) {
		admin, repl, err := wal.DeriveDSNs("postgres://u:p@h/db?sslmode=disable&replication=database")
		if err != nil {
			t.Fatalf("DeriveDSNs: unexpected error: %v", err)
		}
		if strings.Contains(admin, "replication=") {
			t.Errorf("admin = %q; want replication parameter stripped", admin)
		}
		if !strings.Contains(admin, "sslmode=disable") {
			t.Errorf("admin = %q; want sslmode=disable preserved", admin)
		}
		if !strings.Contains(repl, "replication=database") {
			t.Errorf("repl = %q; want canonical replication=database added", repl)
		}
		if !strings.Contains(repl, "sslmode=disable") {
			t.Errorf("repl = %q; want sslmode=disable preserved", repl)
		}
	})
}

func TestDeriveDSNs_SettingsOnlyInParameters(t *testing.T) {
	admin, repl, err := wal.DeriveDSNs("postgres://?host=db&user=u")
	if err != nil {
		t.Fatal(err)
	}
	for name, dsn := range map[string]string{"ordinary": admin, "replication": repl} {
		cfg, err := pgconn.ParseConfig(dsn)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if cfg.Host != "db" || cfg.User != "u" {
			t.Errorf("%s connection goes to host %q as %q; want db and u", name, cfg.Host, cfg.User)
		}
	}
}

func TestDeriveDSNs_PgxOnlyParameters(t *testing.T) {
	admin, repl, err := wal.DeriveDSNs("postgres://u@h/db?default_query_exec_mode=exec&statement_cache_capacity=1&description_cache_capacity=2")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"default_query_exec_mode", "statement_cache_capacity", "description_cache_capacity"} {
		if !strings.Contains(admin, name) {
			t.Errorf("the ordinary connection lost %s", name)
		}
		if strings.Contains(repl, name) {
			t.Errorf("the replication connection has %s, which PostgreSQL refuses", name)
		}
	}
}

func TestDeriveDSNs_ParameterWithoutValue(t *testing.T) {
	_, _, err := wal.DeriveDSNs("postgres://u@h/db?password=ab&s3cret")
	if err == nil || !strings.Contains(err.Error(), "%26") || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("err = %v; want a hint about %%26 without the text itself", err)
	}
	for _, url := range []string{"postgres://u@h/db?", "postgres://u@h/db?sslmode=disable&", "postgres://u@h/db?&sslmode=disable", "postgres://u@h/db?application_name="} {
		if _, _, err := wal.DeriveDSNs(url); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
}

// net/url drops such a parameter without a word, a password or sslmode included.
func TestDeriveDSNs_UnreadableParameter(t *testing.T) {
	for _, url := range []string{"postgres://u@h/db?password=ab;s3cret&sslmode=disable", "postgres://u@h/db?sslmode=verify-full;s3cret=1", "postgres://u@h/db?password=%zzs3cret"} {
		_, _, err := wal.DeriveDSNs(url)
		if err == nil || !strings.Contains(err.Error(), "%3B") || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("err = %v; want a hint about %%3B without the text itself", err)
		}
	}
	if _, repl, err := wal.DeriveDSNs("postgres://u@h/db?password=ab%3Bcd"); err != nil || !strings.Contains(repl, "ab%3Bcd") {
		t.Errorf("escaped: %v; want it accepted", err)
	}
}

func TestValidate_Rejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*wal.Config)
		want   string
	}{
		{"publication not an identifier", func(c *wal.Config) { c.PublicationName = "bad-name" }, "WALERA_PUBLICATION"},
		{"publication too long", func(c *wal.Config) { c.PublicationName = strings.Repeat("a", 64) }, "PG identifier"},
		{"publication injection", func(c *wal.Config) { c.PublicationName = "pub'); DROP" }, "WALERA_PUBLICATION"},
		{"publication equals slot prefix", func(c *wal.Config) { c.PublicationName = "walera" }, "must differ from the replication slot prefix"},
		{"table not schema-qualified", func(c *wal.Config) { c.Tables = []string{"public.ok", "orders"} }, "WALERA_TABLES entry 2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := wal.Defaults()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate: err = %v; want substring %q", err, tc.want)
			}
		})
	}
}

func TestValidate_Accepts(t *testing.T) {
	for _, name := range []string{"walera_pub", "_x", "A1"} {
		cfg := wal.Defaults()
		cfg.PublicationName = name
		cfg.Tables = []string{"public.orders", "app.users"}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate(%q): %v", name, err)
		}
	}
}
