//go:build integration

package app

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/walera/walera/internal/wal"
)

func bootPGSuper(t *testing.T) (host string, port string) {
	t.Helper()
	ctx := context.Background()

	c, err := postgres.Run(ctx,
		cmp.Or(os.Getenv("TEST_POSTGRES_IMAGE"), "postgres:19-alpine"),
		postgres.WithDatabase("walera_test"),
		postgres.WithUsername("walera"),
		postgres.WithPassword("walera"),
		postgres.WithSQLDriver("pgx"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("postgres.Run: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(c)
	})

	h, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("container host: %v", err)
	}
	p, err := c.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatalf("mapped port: %v", err)
	}
	return h, p.Port()
}

func dsnFor(host, port, role, password string) string {
	return fmt.Sprintf("postgres://%s:%s@%s:%s/walera_test?sslmode=disable",
		role, password, host, port)
}

func connAs(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect as role: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func TestPublicationHasSchemas_RealPG(t *testing.T) {
	host, port := bootPGSuper(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn := connAs(t, ctx, dsnFor(host, port, "walera", "walera"))
	for _, ddl := range []string{
		"CREATE TABLE public.t1 (id int primary key)",
		"CREATE PUBLICATION pub_schema FOR TABLES IN SCHEMA public",
		"CREATE PUBLICATION pub_list FOR TABLE public.t1",
	} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	for name, want := range map[string]bool{"pub_schema": true, "pub_list": false} {
		got, err := publicationHasSchemas(ctx, conn, name)
		if err != nil || got != want {
			t.Errorf("%s: got %v, %v; want %v, nil", name, got, err, want)
		}
	}
}

// Which names PostgreSQL lists for a publication decides whether an alias fits.
func TestBootstrapPublication_AliasesRealPG(t *testing.T) {
	host, port := bootPGSuper(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn := connAs(t, ctx, dsnFor(host, port, "walera", "walera"))
	for _, ddl := range []string{
		`CREATE TABLE public."Order" (id int primary key)`,
		"CREATE TABLE public.events (id int primary key) PARTITION BY RANGE (id)",
		"CREATE TABLE public.events_1 PARTITION OF public.events FOR VALUES FROM (0) TO (10)",
		`CREATE PUBLICATION pub_leaf FOR TABLE public."Order", public.events`,
		`CREATE PUBLICATION pub_root FOR TABLE public."Order", public.events WITH (publish_via_partition_root)`,
	} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	for _, tc := range []struct {
		publication, table string
		tables             []string
		ok                 bool
	}{
		{"pub_leaf", "public.Order", nil, true},
		{"pub_leaf", "public.order", nil, false},
		{"pub_leaf", "public.events", nil, false},
		{"pub_leaf", "public.events_1", nil, true},
		{"pub_root", "public.events", nil, true},
		{"pub_root", "public.events_1", nil, false},
		{"pub_created", "public.events", []string{"public.events"}, false},
	} {
		err := bootstrapPublication(ctx, conn, bootstrapConfig{
			PublicationName: tc.publication, Tables: tc.tables, Aliases: wal.Aliases{tc.table: "alias"},
		}, zerolog.Nop())
		if tc.ok && err != nil || !tc.ok && (err == nil || !strings.Contains(err.Error(), "is not in the publication")) {
			t.Errorf("%s, alias of %s: err = %v; want ok = %v", tc.publication, tc.table, err, tc.ok)
		}
	}
}

func TestVerifyReplicationRole_AllCases(t *testing.T) {
	host, port := bootPGSuper(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	superDSN := dsnFor(host, port, "walera", "walera")
	superConn, err := pgx.Connect(ctx, superDSN)
	if err != nil {
		t.Fatalf("pgx.Connect superuser: %v", err)
	}
	defer superConn.Close(context.Background())

	for _, ddl := range []string{
		"CREATE ROLE repl_role WITH LOGIN REPLICATION PASSWORD 'pw'",
		"CREATE ROLE login_role WITH LOGIN PASSWORD 'pw'",
	} {
		if _, err := superConn.Exec(ctx, ddl); err != nil {
			t.Fatalf("provision role (%s): %v", ddl, err)
		}
	}

	t.Run("replication_role_passes", func(t *testing.T) {
		conn := connAs(t, ctx, dsnFor(host, port, "repl_role", "pw"))
		if err := verifyReplicationRole(ctx, conn, zerolog.Nop()); err != nil {
			t.Fatalf("expected nil for REPLICATION role, got: %v", err)
		}
	})

	t.Run("superuser_passes", func(t *testing.T) {
		conn := connAs(t, ctx, dsnFor(host, port, "walera", "walera"))
		if err := verifyReplicationRole(ctx, conn, zerolog.Nop()); err != nil {
			t.Fatalf("expected nil for superuser, got: %v", err)
		}
	})

	t.Run("login_only_fails_with_actionable_message", func(t *testing.T) {
		conn := connAs(t, ctx, dsnFor(host, port, "login_role", "pw"))
		err := verifyReplicationRole(ctx, conn, zerolog.Nop())
		if err == nil {
			t.Fatal("expected non-nil error for LOGIN-only role, got nil")
		}
		msg := err.Error()
		lower := strings.ToLower(msg)
		if !strings.Contains(msg, "login_role") {
			t.Errorf("error must name the role; got: %q", msg)
		}
		if !strings.Contains(msg, "ALTER ROLE") {
			t.Errorf("error must give the ALTER ROLE remedy; got: %q", msg)
		}
		if !strings.Contains(lower, "required") && !strings.Contains(lower, "prerequisite") {
			t.Errorf("error must state REPLICATION is required/prerequisite; got: %q", msg)
		}
		if !strings.Contains(lower, "replication") {
			t.Errorf("error must mention REPLICATION; got: %q", msg)
		}
		if strings.Contains(lower, "slot") {
			t.Errorf("error must NOT mention slot; got: %q", msg)
		}
		if !strings.Contains(msg, "docs/postgres.md#replication-role") {
			t.Errorf("error must reference the ops docs anchor; got: %q", msg)
		}
	})
}
