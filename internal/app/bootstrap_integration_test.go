//go:build integration

package app

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"slices"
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
		exists, _, got, _, err := lookupPublication(ctx, conn, name)
		if err != nil || !exists || got != want {
			t.Errorf("%s: exists = %v, schemas = %v, %v; want true, %v, nil", name, exists, got, err, want)
		}
	}
}

func TestPublicationLeavesOutChanges_RealPG(t *testing.T) {
	host, port := bootPGSuper(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn := connAs(t, ctx, dsnFor(host, port, "walera", "walera"))
	for _, ddl := range []string{
		"CREATE TABLE public.t1 (id int primary key, note text)",
		"CREATE TABLE public.t2 (id int primary key)",
		"CREATE PUBLICATION pub_default FOR TABLE public.t1 (id), public.t2",
		"CREATE PUBLICATION pub_insert FOR TABLE public.t1, public.t2 WITH (publish = 'insert')",
		"CREATE PUBLICATION pub_no_insert FOR TABLE public.t1, public.t2 WITH (publish = 'update, delete, truncate')",
		"CREATE PUBLICATION pub_where FOR TABLE public.t1, public.t2 WHERE (id > 4711)",
	} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	for _, tc := range []struct{ publication, want string }{ // "" for no warning
		{"pub_walera", ""}, // created here
		{"pub_walera", ""}, // and found by the next start
		{"pub_default", ""},
		{"pub_insert", `["update","delete"]`},
		{"pub_no_insert", `["insert"]`},
		{"pub_where", `["rows outside WHERE"]`},
	} {
		var log bytes.Buffer
		cfg := wal.Config{PublicationName: tc.publication, Tables: []string{"public.t1", "public.t2"}}
		if err := bootstrapPublication(ctx, conn, cfg, zerolog.New(&log)); err != nil {
			t.Fatalf("%s: %v", tc.publication, err)
		}
		got := log.String()
		if warned := strings.Contains(got, `"level":"warn"`); warned != (tc.want != "") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: log = %s; want a warning only for %q", tc.publication, got, tc.want)
		}
		if strings.Contains(got, "4711") {
			t.Errorf("%s: log = %s; shows the filter", tc.publication, got)
		}
	}
}

// Which names PostgreSQL lists for a publication decides whether an alias fits.
func TestPublicationTables_RealPG(t *testing.T) {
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
		"CREATE PUBLICATION pub_both FOR TABLE public.events, public.events_1",
	} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	for name, want := range map[string][]string{
		"pub_leaf": {"public.Order", "public.events_1"},
		"pub_root": {"public.Order", "public.events"},
		"pub_both": {"public.events_1"},
	} {
		got, err := publicationTables(ctx, conn, name)
		slices.Sort(got)
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("%s: got %q, %v; want %q, nil", name, got, err, want)
		}
	}
}

func TestPrereqs_RealPG(t *testing.T) {
	host, port := bootPGSuper(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	super := connAs(t, ctx, dsnFor(host, port, "walera", "walera"))
	for _, ddl := range []string{
		"CREATE ROLE repl_role WITH LOGIN REPLICATION PASSWORD 'pw'",
		"CREATE ROLE login_role WITH LOGIN PASSWORD 'pw'",
	} {
		if _, err := super.Exec(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	// The container runs with the default wal_level, replica.
	var version int
	if err := super.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		t.Fatal(err)
	}
	slots, err := verifyPGPrereqs(ctx, super, zerolog.Nop())
	if version >= 190000 && (err != nil || slots != 10) {
		t.Errorf("verifyPGPrereqs = %d, %v; want the default 10 slots", slots, err)
	}
	if version < 190000 && (err == nil || !strings.Contains(err.Error(), `"wal_level" does not meet Walera's prerequisites (actual="replica" required="logical")`)) {
		t.Errorf("verifyPGPrereqs: err = %v; want wal_level refused", err)
	}

	if err := verifyReplicationRole(ctx, super, zerolog.Nop()); err != nil {
		t.Errorf("superuser: %v", err)
	}
	if err := verifyReplicationRole(ctx, connAs(t, ctx, dsnFor(host, port, "repl_role", "pw")), zerolog.Nop()); err != nil {
		t.Errorf("REPLICATION role: %v", err)
	}
	err = verifyReplicationRole(ctx, connAs(t, ctx, dsnFor(host, port, "login_role", "pw")), zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "ALTER ROLE login_role REPLICATION") {
		t.Errorf("LOGIN-only role: err = %v; want the remedy for it", err)
	}
}
