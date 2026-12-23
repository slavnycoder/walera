package app

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/wal"
)

type fakeBootstrapDB struct {
	rowResults []fakeRow
	queryRows  []pgx.Rows
	queryErrs  []error
	execErrs   []error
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
	var rows pgx.Rows
	if len(f.queryRows) > 0 {
		rows = f.queryRows[0]
		f.queryRows = f.queryRows[1:]
	}
	var err error
	if len(f.queryErrs) > 0 {
		err = f.queryErrs[0]
		f.queryErrs = f.queryErrs[1:]
	}
	return rows, err
}

func (f *fakeBootstrapDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	f.execSQL = append(f.execSQL, sql)
	var err error
	if len(f.execErrs) > 0 {
		err = f.execErrs[0]
		f.execErrs = f.execErrs[1:]
	}
	return pgconn.CommandTag{}, err
}

type fakeRow struct {
	values []any
	err    error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) > len(r.values) {
		return errors.New("not enough values")
	}
	for i := range dest {
		if err := assign(dest[i], r.values[i]); err != nil {
			return err
		}
	}
	return nil
}

type fakeRows struct {
	values  [][]any
	err     error
	scanErr error
	idx     int
	closed  bool
}

func (r *fakeRows) Close()                                       { r.closed = true }
func (r *fakeRows) Err() error                                   { return r.err }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) Values() ([]any, error)                       { return r.values[r.idx-1], nil }
func (r *fakeRows) RawValues() [][]byte                          { return nil }
func (r *fakeRows) Conn() *pgx.Conn                              { return nil }

func (r *fakeRows) Next() bool {
	if r.idx >= len(r.values) {
		r.closed = true
		return false
	}
	r.idx++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	row := r.values[r.idx-1]
	for i := range dest {
		if err := assign(dest[i], row[i]); err != nil {
			return err
		}
	}
	return nil
}

func assign(dest any, value any) error {
	v := reflect.ValueOf(dest)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return errors.New("dest must be pointer")
	}
	src := reflect.ValueOf(value)
	if !src.Type().AssignableTo(v.Elem().Type()) {
		if src.Type().ConvertibleTo(v.Elem().Type()) {
			src = src.Convert(v.Elem().Type())
		} else {
			return errors.New("type mismatch")
		}
	}
	v.Elem().Set(src)
	return nil
}

func TestVerifyPGPrereqsUnit(t *testing.T) {
	ctx := context.Background()
	db := &fakeBootstrapDB{rowResults: []fakeRow{
		{values: []any{"logical"}},
		{values: []any{"2"}},
		{values: []any{"3"}},
	}}
	if err := verifyPGPrereqs(ctx, db, zerolog.Nop()); err != nil {
		t.Fatalf("verifyPGPrereqs ok: %v", err)
	}

	// PostgreSQL 19 raises replica to logical by itself while a slot exists.
	for _, tc := range []struct {
		level   string
		version int
		ok      bool
	}{
		{"replica", 180003, false},
		{"replica", 190000, true},
		{"minimal", 190000, false},
	} {
		db := &fakeBootstrapDB{rowResults: []fakeRow{
			{values: []any{tc.level}},
			{values: []any{tc.version}},
			{values: []any{"2"}},
			{values: []any{"3"}},
		}}
		err := verifyPGPrereqs(ctx, db, zerolog.Nop())
		if tc.ok && err != nil || !tc.ok && (err == nil || !strings.Contains(err.Error(), "wal_level")) {
			t.Errorf("wal_level = %s on %d: err = %v", tc.level, tc.version, err)
		}
	}

	badSlots := &fakeBootstrapDB{rowResults: []fakeRow{
		{values: []any{"logical"}},
		{values: []any{"0"}},
	}}
	if err := verifyPGPrereqs(ctx, badSlots, zerolog.Nop()); err == nil || !strings.Contains(err.Error(), "max_replication_slots") {
		t.Fatalf("verifyPGPrereqs slots err = %v", err)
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

func TestBootstrapPublication_ExistingIsVerified(t *testing.T) {
	db := &fakeBootstrapDB{
		rowResults: []fakeRow{{values: []any{false}}, {values: []any{150004}}, {values: []any{false}}, {values: []any{2}}},
		queryRows:  []pgx.Rows{&fakeRows{values: [][]any{{"public.a"}}}},
	}
	if err := bootstrapPublication(context.Background(), db, bootstrapConfig{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.Nop()); err != nil {
		t.Fatalf("existing: %v", err)
	}
	if len(db.execSQL) != 0 {
		t.Fatalf("exec = %#v; want no DDL for an existing publication", db.execSQL)
	}
}

func TestBootstrapPublication_ExistingWithoutTablesListIsVerified(t *testing.T) {
	db := &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{false}}, {values: []any{150004}}, {values: []any{false}}, {values: []any{2}}}}
	if err := bootstrapPublication(context.Background(), db, bootstrapConfig{PublicationName: "pub"}, zerolog.Nop()); err != nil {
		t.Fatalf("existing, no WALERA_TABLES: %v", err)
	}
}

func TestBootstrapPublication_ExistingEmptyFails(t *testing.T) {
	db := &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{false}}, {values: []any{150004}}, {values: []any{false}}, {values: []any{0}}}}
	err := bootstrapPublication(context.Background(), db, bootstrapConfig{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "has no tables") || len(db.execSQL) != 0 {
		t.Fatalf("err = %v, exec = %#v; want no-tables error and no DDL", err, db.execSQL)
	}
}

func TestBootstrapPublication_MissingIsCreatedFromTables(t *testing.T) {
	db := &fakeBootstrapDB{rowResults: []fakeRow{{err: pgx.ErrNoRows}}}
	if err := bootstrapPublication(context.Background(), db, bootstrapConfig{PublicationName: "pub", Tables: []string{"public.a", "public.b"}}, zerolog.Nop()); err != nil {
		t.Fatalf("create: %v", err)
	}
	if len(db.execSQL) != 1 || !strings.Contains(db.execSQL[0], "CREATE PUBLICATION pub FOR TABLE public.a, public.b") {
		t.Fatalf("exec = %#v", db.execSQL)
	}
}

// CREATE PUBLICATION MyPub creates "mypub"; the lookup on the next start must
// use the same folded name or it never finds the publication again.
func TestBootstrapPublication_MixedCaseNameAcrossRuns(t *testing.T) {
	cfg, err := LoadFromEnv(append(baseEnv(), "WALERA_PUBLICATION=MyPub", "WALERA_TABLES=Public.Items"))
	if err != nil {
		t.Fatalf("LoadFromEnv: %v", err)
	}
	bc := bootstrapConfig{PublicationName: string(cfg.WAL.PublicationName), Tables: cfg.WAL.Tables}

	first := &fakeBootstrapDB{rowResults: []fakeRow{{err: pgx.ErrNoRows}}}
	if err := bootstrapPublication(context.Background(), first, bc, zerolog.Nop()); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if len(first.execSQL) != 1 || !strings.Contains(first.execSQL[0], "CREATE PUBLICATION mypub FOR TABLE public.items") {
		t.Fatalf("first run exec = %#v", first.execSQL)
	}

	second := &fakeBootstrapDB{
		rowResults: []fakeRow{{values: []any{false}}, {values: []any{150004}}, {values: []any{false}}, {values: []any{1}}},
		queryRows:  []pgx.Rows{&fakeRows{values: [][]any{{"public.items"}}}},
	}
	if err := bootstrapPublication(context.Background(), second, bc, zerolog.Nop()); err != nil {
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
	err := bootstrapPublication(context.Background(), db, bootstrapConfig{PublicationName: "pub"}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "WALERA_TABLES") || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("err = %v; want missing-publication error naming WALERA_TABLES", err)
	}
}

func TestBootstrapPublication_RejectsWideningPublications(t *testing.T) {
	cases := map[string][]fakeRow{
		"FOR ALL TABLES":       {{values: []any{true}}},
		"FOR TABLES IN SCHEMA": {{values: []any{false}}, {values: []any{150004}}, {values: []any{true}}},
	}
	for want, rows := range cases {
		t.Run(want, func(t *testing.T) {
			db := &fakeBootstrapDB{rowResults: rows}
			err := bootstrapPublication(context.Background(), db, bootstrapConfig{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.Nop())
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
		{"already there", &pgconn.PgError{Code: "42710"}, []fakeRow{{values: []any{false}}, {values: []any{150004}}, {values: []any{false}}, {values: []any{1}}}, ""},
		{"committed meanwhile", &pgconn.PgError{Code: "23505"}, []fakeRow{{values: []any{false}}, {values: []any{150004}}, {values: []any{false}}, {values: []any{1}}}, ""},
		{"too wide", &pgconn.PgError{Code: "42710"}, []fakeRow{{values: []any{true}}}, "FOR ALL TABLES"},
		{"dropped again", &pgconn.PgError{Code: "42710"}, []fakeRow{{err: pgx.ErrNoRows}}, "failed to create publication"},
		{"other error", &pgconn.PgError{Code: "42501"}, nil, "failed to create publication"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &fakeBootstrapDB{
				rowResults: append([]fakeRow{{err: pgx.ErrNoRows}}, tc.after...),
				queryRows:  []pgx.Rows{&fakeRows{values: [][]any{{"public.a"}}}},
				execErrs:   []error{tc.create},
			}
			err := bootstrapPublication(context.Background(), db, bootstrapConfig{PublicationName: "pub", Tables: []string{"public.a"}}, zerolog.Nop())
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("err = %v; want %q", err, tc.want)
			}
			if len(db.execSQL) != 1 || len(db.rowResults) != 0 {
				t.Errorf("exec = %q, %d answers unused; want one CREATE and a full check", db.execSQL, len(db.rowResults))
			}
			if tc.want == "" && len(db.queryRows) != 0 {
				t.Error("the publication was not compared with WALERA_TABLES")
			}
		})
	}
}

func TestBootstrapPublication_Aliases(t *testing.T) {
	missing := []fakeRow{{err: pgx.ErrNoRows}}
	existing := []fakeRow{{values: []any{false}}, {values: []any{150004}}, {values: []any{false}}, {values: []any{2}}}
	fits := []string{"public.shop_order", "public.tags"}
	taken := []string{"public.shop_order", "public.orders"}
	boom := errors.New("boom")
	const (
		wouldCreate  = "the publication would be created from WALERA_TABLES: aliases: "
		notPublished = `"public.shop_order" is not in the publication`
		nameTaken    = `"public.orders" is published under its own name`
		unchecked    = "aliases cannot be checked"
	)
	for name, tc := range map[string]struct {
		answers                              []fakeRow
		tables, published                    []string
		createErr, queryErr, scanErr, rowErr error
		want                                 string // "" for success
		creates                              int
	}{
		"existing":                {answers: existing, published: fits},
		"existing, not published": {answers: existing, published: []string{"public.tags"}, want: notPublished},
		"existing, name taken":    {answers: existing, published: taken, want: nameTaken},
		"existing, query fails":   {answers: existing, queryErr: boom, want: unchecked},
		"existing, scan fails":    {answers: existing, published: fits, scanErr: boom, want: unchecked},
		"existing, list cut off":  {answers: existing, published: fits, rowErr: boom, want: unchecked},
		"created":                 {answers: missing, tables: fits, published: fits, creates: 1},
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
			db := &fakeBootstrapDB{rowResults: tc.answers, execErrs: []error{tc.createErr}}
			for range 2 { // WALERA_TABLES and the aliases are compared with a list each
				rows := &fakeRows{scanErr: tc.scanErr, err: tc.rowErr}
				for _, table := range tc.published {
					rows.values = append(rows.values, []any{table})
				}
				db.queryRows = append(db.queryRows, rows)
				db.queryErrs = append(db.queryErrs, tc.queryErr)
			}
			err := bootstrapPublication(context.Background(), db, bootstrapConfig{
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

// PG 14 has no pg_publication_namespace; the check must skip, not query it.
func TestPublicationHasSchemas_PG14Skips(t *testing.T) {
	db := &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{140010}}}}
	got, err := publicationHasSchemas(context.Background(), db, "pub")
	if err != nil || got {
		t.Fatalf("publicationHasSchemas = %v, %v; want false, nil", got, err)
	}
	if len(db.rowResults) != 0 {
		t.Fatalf("unused rows %d; want exactly one query (version)", len(db.rowResults))
	}
}

func TestCheckSlotHeadroomUnit(t *testing.T) {
	ctx := context.Background()
	const warning = "low replication slot headroom"
	var buf bytes.Buffer
	checkSlotHeadroom(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{10}}, {values: []any{3}}}}, 2, zerolog.New(&buf))
	if strings.Contains(buf.String(), warning) {
		t.Errorf("7 free slots: log = %s; want no warning", buf.String())
	}
	buf.Reset()
	checkSlotHeadroom(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{4}}, {values: []any{3}}}}, 2, zerolog.New(&buf))
	if got := buf.String(); !strings.Contains(got, warning) || !strings.Contains(got, `"free_slots":1`) || strings.Contains(got, `"slot":`) {
		t.Errorf("1 free slot: log = %s; want the warning with free_slots 1 and no slot field", got)
	}
	checkSlotHeadroom(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{err: errors.New("boom")}}}, 2, zerolog.Nop())
	checkSlotHeadroom(ctx, &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{4}}, {err: errors.New("boom")}}}, 2, zerolog.Nop())
}

func TestBootstrapVerifyTablesUnit(t *testing.T) {
	ctx := context.Background()
	bootstrapVerifyTables(ctx, &fakeBootstrapDB{queryRows: []pgx.Rows{&fakeRows{values: [][]any{{"public.b"}, {"public.a"}}}}}, "pub", []string{"public.a", "public.b"}, zerolog.Nop())
	var buf bytes.Buffer
	bootstrapVerifyTables(ctx, &fakeBootstrapDB{queryRows: []pgx.Rows{&fakeRows{values: [][]any{{"public.extra"}, {"public.a"}}}}}, "pub", []string{"public.a", "public.missing"}, zerolog.New(&buf))
	if got := buf.String(); !strings.Contains(got, `"missing_from_publication":["public.missing"]`) || !strings.Contains(got, `"extra_in_publication":["public.extra"]`) {
		t.Errorf("different lists: log = %s; want one missing and one extra table", got)
	}
	buf.Reset()
	bootstrapVerifyTables(ctx, &fakeBootstrapDB{queryErrs: []error{errors.New("boom")}}, "pub", []string{"public.a"}, zerolog.New(&buf))
	if !strings.Contains(buf.String(), `"publication":"pub"`) {
		t.Errorf("failed listing: log = %s; want the publication field", buf.String())
	}
	bootstrapVerifyTables(ctx, &fakeBootstrapDB{queryRows: []pgx.Rows{&fakeRows{values: [][]any{{"public.a"}}, scanErr: errors.New("boom")}}}, "pub", []string{"public.a"}, zerolog.Nop())
	bootstrapVerifyTables(ctx, &fakeBootstrapDB{queryRows: []pgx.Rows{&fakeRows{values: [][]any{{"public.a"}}, err: errors.New("boom")}}}, "pub", []string{"public.a"}, zerolog.Nop())
}

func TestPrepareDatabaseUnit(t *testing.T) {
	ctx := context.Background()
	cfg := newSingletonTestConfig(t)
	cfg.WAL.PublicationName = "pub"
	cfg.WAL.SlotHeadroomMin = 2

	answers := []fakeRow{
		{values: []any{"logical"}},
		{values: []any{"2"}},
		{values: []any{"2"}},
		{values: []any{"repl", true, false}},
		{values: []any{false}},
		{values: []any{150004}},
		{values: []any{false}},
		{values: []any{1}},
		{values: []any{10}},
		{values: []any{2}},
	}
	if err := prepareDatabase(ctx, cfg, zerolog.Nop(), &fakeBootstrapDB{rowResults: answers}); err != nil {
		t.Fatalf("prepareDatabase ok: %v", err)
	}

	cfg.WAL.Aliases = wal.Aliases{"public.shop_order": "orders"}
	aliased := &fakeBootstrapDB{rowResults: answers, queryRows: []pgx.Rows{&fakeRows{values: [][]any{{"public.tags"}}}}}
	if err := prepareDatabase(ctx, cfg, zerolog.Nop(), aliased); err == nil || !strings.Contains(err.Error(), "is not in the publication") {
		t.Errorf("alias of an unpublished table: err = %v", err)
	}

	fail := &fakeBootstrapDB{rowResults: []fakeRow{{values: []any{"replica"}}}}
	if err := prepareDatabase(ctx, cfg, zerolog.Nop(), fail); err == nil {
		t.Fatal("prepareDatabase prereq error = nil")
	}
}

func TestPrepareDatabase_ConnectErrorOmitsDSN(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "ca.pem")
	cfg := newSingletonTestConfig(t)
	cfg.WAL.PostgresDSN = "postgres://u@127.0.0.1:1/db?password=s3cret&sslrootcert=" + missing

	err := PrepareDatabase(t.Context(), cfg, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), missing) {
		t.Fatalf("err = %v; want the missing file %s named", err, missing)
	}
	if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "postgres://") {
		t.Errorf("err = %q; contains the DSN", err)
	}
}
