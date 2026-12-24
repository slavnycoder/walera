package app

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/wal"
)

type fakeBootstrapDB struct {
	rowResults []fakeRow
	published  []string // what Query lists
	queryErr   error
	rowErr     error // after the last row
	execErr    error
	execSQL    []string
	rowArgs    [][]any
}

func (f *fakeBootstrapDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	f.rowArgs = append(f.rowArgs, args)
	if len(f.rowResults) == 0 {
		return fakeRow{err: errors.New("unexpected QueryRow")}
	}
	row := f.rowResults[0]
	f.rowResults = f.rowResults[1:]
	return row
}

func (f *fakeBootstrapDB) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	return &fakeRows{values: f.published, err: f.rowErr}, f.queryErr
}

func (f *fakeBootstrapDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	f.execSQL = append(f.execSQL, sql)
	return pgconn.CommandTag{}, f.execErr
}

type fakeRow struct {
	values []any
	err    error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	for i := range r.values { // the last columns may be left out: they stay empty
		reflect.ValueOf(dest[i]).Elem().Set(reflect.ValueOf(r.values[i]))
	}
	return nil
}

type fakeRows struct {
	pgx.Rows
	values []string
	err    error
	idx    int
}

func (r *fakeRows) Close()     {}
func (r *fakeRows) Err() error { return r.err }

func (r *fakeRows) Next() bool {
	r.idx++
	return r.idx <= len(r.values)
}

func (r *fakeRows) Scan(dest ...any) error {
	return fakeRow{values: []any{r.values[r.idx-1]}}.Scan(dest...)
}

func TestVerifyPGPrereqsUnit(t *testing.T) {
	for _, tc := range []struct {
		level                   string
		slots, senders, version int
		want                    string // "" for success
	}{
		{"replica", 2, 3, 180003, `"wal_level" does not meet Walera's prerequisites (actual="replica" required="logical")`},
		{"replica", 2, 3, 190000, ""},
		{"minimal", 2, 3, 190000, `"wal_level" does not meet Walera's prerequisites (actual="minimal" required="replica or logical")`},
		{"logical", 0, 3, 180003, `"max_replication_slots" does not meet Walera's prerequisites (actual="0" required=">= 1")`},
		{"logical", 2, 0, 180003, `"max_wal_senders" does not meet Walera's prerequisites (actual="0" required=">= 1")`},
		{"logical", 2, 3, 140025, "PostgreSQL 14 is too old: Walera needs 15 or newer"},
		{"logical", 2, 3, 150000, ""},
	} {
		db := &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{tc.level, tc.slots, tc.senders, tc.version}}}}
		_, err := verifyPGPrereqs(context.Background(), db, zerolog.Nop())
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%+v: err = %v", tc, err)
		}
	}
}

func TestVerifyReplicationRoleUnit(t *testing.T) {
	ctx := context.Background()
	for _, row := range []fakeRow{
		{values: []any{"repl", true, false}},
		{values: []any{"super", false, true}},
	} {
		if err := verifyReplicationRole(ctx, &fakeBootstrapDB{rowResults: []fakeRow{row}}, zerolog.Nop()); err != nil {
			t.Fatalf("verifyReplicationRole ok: %v", err)
		}
	}

	err := verifyReplicationRole(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{"login", false, false}}}}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "ALTER ROLE login REPLICATION") {
		t.Fatalf("verifyReplicationRole err = %v", err)
	}
}

func TestBootstrapPublication_ExistingEmptyFails(t *testing.T) {
	db := &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{false, false}}}}
	err := bootstrapPublication(context.Background(), db, wal.Config{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "has no tables") || len(db.execSQL) != 0 {
		t.Fatalf("err = %v, exec = %#v; want no-tables error and no DDL", err, db.execSQL)
	}
}

// PostgreSQL accepts a partitioned table without partitions and publishes nothing.
func TestBootstrapPublication_CreatedEmptyFails(t *testing.T) {
	db := &fakeBootstrapDB{rowResults: []fakeRow{{err: pgx.ErrNoRows}}}
	err := bootstrapPublication(t.Context(), db, wal.Config{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "has no tables") || len(db.execSQL) != 1 {
		t.Errorf("err = %v, exec = %q; want the empty publication refused at once", err, db.execSQL)
	}
}

// CREATE PUBLICATION MyPub creates "mypub"; the lookup on the next start must
// use the same folded name or it never finds the publication again.
func TestBootstrapPublication_MixedCaseNameAcrossRuns(t *testing.T) {
	cfg, err := LoadConfig(append(baseEnv(), "WALERA_PUBLICATION=MyPub", "WALERA_TABLES=Public.Items,public.tags"), "")
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}

	first := &fakeBootstrapDB{
		rowResults: []fakeRow{{err: pgx.ErrNoRows}},
		published:  []string{"public.items", "public.tags"},
	}
	if err := bootstrapPublication(context.Background(), first, cfg.WAL, zerolog.Nop()); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if len(first.execSQL) != 1 || !strings.Contains(first.execSQL[0], "CREATE PUBLICATION mypub FOR TABLE public.items, public.tags WITH") {
		t.Fatalf("first run exec = %#v", first.execSQL)
	}

	second := &fakeBootstrapDB{
		rowResults: []fakeRow{{values: []any{false, false}}},
		published:  []string{"public.items", "public.tags"},
	}
	if err := bootstrapPublication(context.Background(), second, cfg.WAL, zerolog.Nop()); err != nil {
		t.Fatalf("second run: %v", err)
	}
	if got := second.rowArgs[0]; len(got) != 1 || got[0] != "mypub" {
		t.Fatalf("lookup args = %v; want the folded name mypub", got)
	}
	if len(second.execSQL) != 0 {
		t.Fatalf("second run exec = %#v; want no DDL", second.execSQL)
	}
}

func TestBootstrapPublication_MissingWithoutTables(t *testing.T) {
	db := &fakeBootstrapDB{rowResults: []fakeRow{{err: pgx.ErrNoRows}}}
	err := bootstrapPublication(context.Background(), db, wal.Config{PublicationName: "pub"}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "WALERA_TABLES") || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("err = %v; want missing-publication error naming WALERA_TABLES", err)
	}
}

func TestBootstrapPublication_RejectsWideningPublications(t *testing.T) {
	cases := map[string][]fakeRow{
		"FOR ALL TABLES":       {{values: []any{true, false}}},
		"FOR TABLES IN SCHEMA": {{values: []any{false, true}}},
	}
	for want, rows := range cases {
		t.Run(want, func(t *testing.T) {
			db := &fakeBootstrapDB{rowResults: rows}
			err := bootstrapPublication(context.Background(), db, wal.Config{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.Nop())
			if err == nil || !strings.Contains(err.Error(), want) || len(db.execSQL) != 0 {
				t.Fatalf("err = %v, exec = %#v; want %s rejection and no DDL", err, db.execSQL, want)
			}
		})
	}
}

// Instances started together on a new database race to create it.
func TestBootstrapPublication_CreatedByAnotherInstance(t *testing.T) {
	for _, tc := range []struct {
		name   string
		create error
		after  []fakeRow
		want   string // "" for success
	}{
		{"already there", &pgconn.PgError{Code: "42710"}, []fakeRow{{values: []any{false, false}}}, ""},
		{"committed meanwhile", &pgconn.PgError{Code: "23505"}, []fakeRow{{values: []any{false, false}}}, ""},
		{"too wide", &pgconn.PgError{Code: "42710"}, []fakeRow{{values: []any{true, false}}}, "FOR ALL TABLES"},
		{"dropped again", &pgconn.PgError{Code: "42710"}, []fakeRow{{err: pgx.ErrNoRows}}, "failed to create publication"},
		{"other error", &pgconn.PgError{Code: "42501"}, nil, "failed to create publication"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &fakeBootstrapDB{
				rowResults: append([]fakeRow{{err: pgx.ErrNoRows}}, tc.after...),
				published:  []string{"public.a"},
				execErr:    tc.create,
			}
			var log bytes.Buffer
			err := bootstrapPublication(context.Background(), db, wal.Config{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.New(&log))
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("err = %v; want %q", err, tc.want)
			}
			if len(db.execSQL) != 1 || len(db.rowResults) != 0 {
				t.Errorf("exec = %q, %d answers unused; want one CREATE and a full check", db.execSQL, len(db.rowResults))
			}
			if tc.want == "" && !strings.Contains(log.String(), "matches WALERA_TABLES") {
				t.Errorf("log = %s; want the publication compared with WALERA_TABLES", &log)
			}
		})
	}
}

func TestBootstrapPublication_Aliases(t *testing.T) {
	missing := []fakeRow{{err: pgx.ErrNoRows}}
	existing := []fakeRow{{values: []any{false, false}}}
	fits := []string{"public.shop_order", "public.tags"}
	taken := []string{"public.shop_order", "public.orders"}
	boom := errors.New("boom")
	const (
		wouldCreate  = "the publication would be created from WALERA_TABLES: aliases: "
		notPublished = `"public.shop_order" is not in the publication`
		nameTaken    = `"public.orders" is published under its own name`
		unlisted     = `list the tables of publication "pub": boom`
	)
	for name, tc := range map[string]struct {
		answers                     []fakeRow
		tables, published           []string
		createErr, queryErr, rowErr error
		want                        string // "" for success
		creates                     int
	}{
		"existing":                 {answers: existing, published: fits},
		"existing, not published":  {answers: existing, published: []string{"public.tags"}, want: notPublished},
		"existing, name taken":     {answers: existing, published: taken, want: nameTaken},
		"existing, query fails":    {answers: existing, queryErr: boom, want: unlisted},
		"existing, list cut off":   {answers: existing, published: fits, rowErr: boom, want: unlisted},
		"existing, one not listed": {answers: existing, tables: fits[:1], published: fits},
		"created, query fails":     {answers: missing, tables: fits, queryErr: boom, want: unlisted, creates: 1},
		"created":                  {answers: missing, tables: fits, published: fits, creates: 1},
		"not created without the table": {answers: missing, tables: []string{"public.tags"},
			want: wouldCreate + "table " + notPublished},
		"not created with the name taken": {answers: missing, tables: taken, want: wouldCreate + nameTaken},
		// PostgreSQL lists the partitions of a partitioned table, not the table.
		"created, another table listed": {answers: missing, tables: fits, published: []string{"public.shop_order_2026"},
			want: notPublished, creates: 1},
		"created by another instance, name taken": {answers: slices.Concat(missing, existing), tables: fits, published: taken,
			createErr: &pgconn.PgError{Code: "42710"}, want: nameTaken, creates: 1},
	} {
		t.Run(name, func(t *testing.T) {
			db := &fakeBootstrapDB{
				rowResults: tc.answers, published: tc.published,
				execErr: tc.createErr, queryErr: tc.queryErr, rowErr: tc.rowErr,
			}
			err := bootstrapPublication(context.Background(), db, wal.Config{
				PublicationName: "pub", Tables: tc.tables, Aliases: wal.Aliases{"public.shop_order": "orders"},
			}, zerolog.Nop())
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("err = %v; want %q", err, tc.want)
			}
			if len(db.execSQL) != tc.creates {
				t.Errorf("exec = %q; want %d statements", db.execSQL, tc.creates)
			}
		})
	}
}

// What the publication leaves out cannot close a stream with multi_root.
func TestBootstrapPublication_WarnsAboutChangesLeftOut(t *testing.T) {
	missing := fakeRow{err: pgx.ErrNoRows}
	partial := fakeRow{values: []any{false, false, []string{"delete", "rows outside WHERE"}}}
	for name, tc := range map[string]struct {
		answers   []fakeRow
		createErr error
		warn      bool
	}{
		"existing, complete":          {answers: []fakeRow{{values: []any{false, false, []string{}}}}},
		"existing, partial":           {answers: []fakeRow{partial}, warn: true},
		"created":                     {answers: []fakeRow{missing}},
		"created by another, partial": {answers: []fakeRow{missing, partial}, createErr: &pgconn.PgError{Code: "42710"}, warn: true},
	} {
		t.Run(name, func(t *testing.T) {
			db := &fakeBootstrapDB{rowResults: tc.answers, published: []string{"public.a"}, execErr: tc.createErr}
			var log bytes.Buffer
			if err := bootstrapPublication(t.Context(), db, wal.Config{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.New(&log).Level(zerolog.WarnLevel)); err != nil {
				t.Fatal(err)
			}
			if !tc.warn {
				if log.Len() > 0 {
					t.Errorf("log = %s; want no warning", &log)
				}
				return
			}
			if got := log.String(); strings.Count(got, "\n") != 1 || !strings.Contains(got, `"publication":"pub","left_out":["delete","rows outside WHERE"]`) {
				t.Errorf("log = %s; want one warning with the publication and what it leaves out", got)
			}
		})
	}
}

func TestCheckSlotHeadroomUnit(t *testing.T) {
	ctx := context.Background()
	const warning = "low replication slot headroom"
	var buf bytes.Buffer
	checkSlotHeadroom(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{3}}}}, 10, 2, zerolog.New(&buf))
	if strings.Contains(buf.String(), warning) {
		t.Errorf("7 free slots: log = %s; want no warning", buf.String())
	}
	buf.Reset()
	checkSlotHeadroom(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{3}}}}, 4, 2, zerolog.New(&buf))
	if got := buf.String(); !strings.Contains(got, warning) || !strings.Contains(got, `"free_slots":1`) || strings.Contains(got, `"slot":`) {
		t.Errorf("1 free slot: log = %s; want the warning with free_slots 1 and no slot field", got)
	}
	buf.Reset()
	checkSlotHeadroom(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{err: errors.New("boom")}}}, 4, 2, zerolog.New(&buf))
	if got := buf.String(); !strings.Contains(got, "skipping headroom check") {
		t.Errorf("failed query: log = %s; want the check skipped", got)
	}
}

func TestBootstrapVerifyTablesUnit(t *testing.T) {
	var buf bytes.Buffer
	bootstrapVerifyTables("pub", []string{"public.a", "public.b"}, []string{"public.b", "public.a"}, zerolog.New(&buf))
	if !strings.Contains(buf.String(), "publication table list matches WALERA_TABLES") {
		t.Errorf("same list in another order: log = %s; want the match", buf.String())
	}
	buf.Reset()
	bootstrapVerifyTables("pub", []string{"public.n", "public.a", "public.m"}, []string{"public.y", "public.a", "public.x"}, zerolog.New(&buf))
	if got := buf.String(); !strings.Contains(got, `"missing_from_publication":["public.m","public.n"]`) || !strings.Contains(got, `"extra_in_publication":["public.x","public.y"]`) {
		t.Errorf("different lists: log = %s; want two missing and two extra tables, sorted", got)
	}
}

func TestPrepareDatabaseUnit(t *testing.T) {
	ctx := context.Background()
	cfg := wal.Config{PublicationName: "pub", SlotHeadroomMin: 2}

	answers := []fakeRow{
		{values: []any{"logical", 2, 3, 150004}},
		{values: []any{"repl", true, false}},
		{values: []any{false, false}},
		{values: []any{1}},
	}
	var log bytes.Buffer
	if err := prepareDatabase(ctx, cfg, zerolog.New(&log), &fakeBootstrapDB{rowResults: answers, published: []string{"public.tags"}}); err != nil {
		t.Fatalf("prepareDatabase ok: %v", err)
	}
	if !strings.Contains(log.String(), `"free_slots":1,"slot_headroom_min":2`) {
		t.Errorf("log = %s; want 1 of 2 slots free, at least 2 wanted", &log)
	}

	cfg.Aliases = wal.Aliases{"public.shop_order": "orders"}
	aliased := &fakeBootstrapDB{rowResults: answers, published: []string{"public.tags"}}
	if err := prepareDatabase(ctx, cfg, zerolog.Nop(), aliased); err == nil || !strings.Contains(err.Error(), "is not in the publication") {
		t.Errorf("alias of an unpublished table: err = %v", err)
	}

	fail := &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{"replica", 2, 3, 180003}}}}
	if err := prepareDatabase(ctx, cfg, zerolog.Nop(), fail); err == nil {
		t.Fatal("prepareDatabase prereq error = nil")
	}
}

func TestPrepareDatabase_ConnectErrorOmitsDSN(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "ca.pem")
	cfg := wal.Config{PostgresDSN: "postgres://u@127.0.0.1:1/db?password=s3cret&sslrootcert=" + missing}

	err := PrepareDatabase(t.Context(), cfg, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), missing) {
		t.Fatalf("err = %v; want the missing file %s named", err, missing)
	}
	if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "postgres://") {
		t.Errorf("err = %q; contains the DSN", err)
	}
}

// A proxy with a dead backend accepts the connection and never answers.
func TestPrepareDatabase_SilentServer(t *testing.T) {
	defer func(d time.Duration) { startupTimeout = d }(startupTimeout)
	startupTimeout = 200 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	var log bytes.Buffer
	start := time.Now()
	err = PrepareDatabase(t.Context(), wal.Config{PostgresDSN: "postgres://u@" + ln.Addr().String() + "/db?sslmode=disable"}, zerolog.New(&log))
	if err == nil || time.Since(start) > 5*time.Second {
		t.Errorf("err = %v after %v; want an error soon", err, time.Since(start))
	}
	if !strings.Contains(log.String(), "connecting to PostgreSQL") {
		t.Errorf("log = %s; want to see what Walera waits for", &log)
	}
}

// A check that takes too long must not go on in PostgreSQL either.
func TestPrepareDatabase_CheckTimeout(t *testing.T) {
	defer func(d time.Duration) { startupTimeout = d }(startupTimeout)
	startupTimeout = 200 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	canceled := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close() //nolint:errcheck
		server := pgproto3.NewBackend(conn, conn)
		_, _ = server.ReceiveStartupMessage()
		server.Send(&pgproto3.AuthenticationOk{})
		server.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: make([]byte, 4)})
		server.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		_ = server.Flush()

		second, err := ln.Accept()
		if err != nil {
			return
		}
		defer second.Close() //nolint:errcheck
		msg, _ := pgproto3.NewBackend(second, second).ReceiveStartupMessage()
		if _, ok := msg.(*pgproto3.CancelRequest); ok {
			close(canceled)
		}
	}()

	err = PrepareDatabase(t.Context(), wal.Config{PostgresDSN: "postgres://u:s3cret@" + ln.Addr().String() + "/db?sslmode=disable"}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "prereq verification") || strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "postgres://") {
		t.Errorf("err = %v; want the step that took too long and no DSN", err)
	}
	select {
	case <-canceled:
	default:
		t.Error("the check was not canceled in PostgreSQL before the return")
	}
}

func TestVerifiesServer(t *testing.T) {
	srv := httptest.NewTLSServer(nil)
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	for dsn, want := range map[string]bool{
		"postgres://u@db.example/x":                                     false, // prefer
		"postgres://u@db.example/x?sslmode=allow":                       false,
		"postgres://u@db.example/x?sslmode=disable":                     false,
		"postgres://u@db.example/x?sslmode=require":                     false,
		"postgres://u@db.example/x?sslmode=verify-ca":                   false, // any public certificate will do
		"postgres://u@db.example/x?sslmode=verify-ca&sslrootcert=" + ca: true,
		"postgres://u@db.example/x?sslmode=require&sslrootcert=" + ca:   true, // the same as verify-ca
		"postgres://u@db.example/x?sslmode=prefer&sslrootcert=" + ca:    false,
		"postgres://u@db.example/x?sslmode=verify-full":                 true,
		"postgres://u@db1.example,db2.example/x?sslmode=verify-full":    true,
		"postgres://u@localhost/x?sslmode=disable":                      true, // does not leave the host
		"postgres://u@127.0.0.1/x?sslmode=disable":                      true,
		"postgres://u@[::1]/x?sslmode=disable":                          true,
		"postgres://u@localhost,db.example/x?sslmode=disable":           false,
		"postgres://u@/x?host=/var/run/postgresql":                      true,
	} {
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		if got := verifiesServer(cfg); got != want {
			t.Errorf("%s: %v; want %v", dsn, got, want)
		}
	}
}
