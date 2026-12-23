package app

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/wal"
)

type bootstrapConfig struct {
	PublicationName string
	Tables          []string
	Aliases         wal.Aliases
}

type bootstrapDB interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func verifyPGPrereqs(ctx context.Context, conn bootstrapDB, logger zerolog.Logger) error {

	readPGSetting := func(name string) (string, error) {
		var setting string
		if err := conn.QueryRow(ctx,
			"SELECT setting FROM pg_settings WHERE name = $1",
			name,
		).Scan(&setting); err != nil {
			return "", fmt.Errorf("failed to query pg_settings for prereq verification (%s): %w", name, err)
		}
		return setting, nil
	}
	failPGSetting := func(name, setting, required string) error {
		return fmt.Errorf(
			"PostgreSQL setting %q does not meet Walera's prerequisites (actual=%q required=%q) — edit postgresql.conf and restart the server",
			name, setting, required,
		)
	}
	verifyAtLeastOne := func(name string) error {
		setting, err := readPGSetting(name)
		if err != nil {
			return err
		}

		n, err := strconv.Atoi(setting)
		if err != nil || n < 1 {
			return failPGSetting(name, setting, ">= 1")
		}
		logger.Info().Str("setting", name).Str("value", setting).Msg("postgres prereq verified")
		return nil
	}
	setting, err := readPGSetting("wal_level")
	if err != nil {
		return err
	}
	if setting != "logical" {
		version, err := serverVersion(ctx, conn)
		if err != nil {
			return err
		}
		// PostgreSQL 19 raises replica to logical by itself while a slot exists.
		if version < 190000 {
			return failPGSetting("wal_level", setting, "logical")
		}
		if setting != "replica" {
			return failPGSetting("wal_level", setting, "replica or logical")
		}
	}
	logger.Info().Str("setting", "wal_level").Str("value", setting).Msg("postgres prereq verified")
	if err := verifyAtLeastOne("max_replication_slots"); err != nil {
		return err
	}
	if err := verifyAtLeastOne("max_wal_senders"); err != nil {
		return err
	}
	return nil
}

// serverVersion returns server_version_num, for example 190000.
func serverVersion(ctx context.Context, conn bootstrapDB) (int, error) {
	var version int
	if err := conn.QueryRow(ctx,
		"SELECT current_setting('server_version_num')::int",
	).Scan(&version); err != nil {
		return 0, fmt.Errorf("server version check failed: %w", err)
	}
	return version, nil
}

func verifyReplicationRole(ctx context.Context, conn bootstrapDB, logger zerolog.Logger) error {
	var (
		rolname        string
		rolreplication bool
		rolsuper       bool
	)
	if err := conn.QueryRow(ctx,
		"SELECT rolname, rolreplication, rolsuper FROM pg_roles WHERE rolname = current_user",
	).Scan(&rolname, &rolreplication, &rolsuper); err != nil {
		return fmt.Errorf("failed to verify role replication attribute: %w", err)
	}
	if !rolreplication && !rolsuper {
		return fmt.Errorf(
			"PostgreSQL role %q lacks the REPLICATION attribute, which is a required prerequisite "+
				"for logical replication — grant it with `ALTER ROLE %s REPLICATION;` (or connect as a "+
				"superuser); see docs/postgres.md#replication-role",
			rolname, rolname,
		)
	}
	logger.Info().
		Str("role", rolname).
		Bool("replication", rolreplication).
		Bool("superuser", rolsuper).
		Msg("postgres prereq verified")
	return nil
}

// lookupPublication reports whether the publication exists and whether it
// was created FOR ALL TABLES.
func lookupPublication(ctx context.Context, conn bootstrapDB, name string) (exists, allTables bool, err error) {
	err = conn.QueryRow(ctx,
		"SELECT puballtables FROM pg_publication WHERE pubname = $1",
		name,
	).Scan(&allTables)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("publication existence check failed (%s): %w", name, err)
	}
	return true, allTables, nil
}

func errAllTablesPublication(name string) error {
	return fmt.Errorf(
		"publication %q is FOR ALL TABLES, which streams every table in the database — "+
			"recreate it with an explicit table list: DROP PUBLICATION %s; CREATE PUBLICATION %s FOR TABLE <list>",
		name, name, name,
	)
}

// publicationHasSchemas reports whether the publication includes whole
// schemas (FOR TABLES IN SCHEMA, PG 15+). PG 14 has no such publications.
func publicationHasSchemas(ctx context.Context, conn bootstrapDB, name string) (bool, error) {
	version, err := serverVersion(ctx, conn)
	if err != nil {
		return false, err
	}
	if version < 150000 {
		return false, nil
	}
	var has bool
	if err := conn.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM pg_publication_namespace pn JOIN pg_publication p ON p.oid = pn.pnpubid WHERE p.pubname = $1)",
		name,
	).Scan(&has); err != nil {
		return false, fmt.Errorf("publication schema check failed (%s): %w", name, err)
	}
	return has, nil
}

func errSchemaPublication(name string) error {
	return fmt.Errorf(
		"publication %q includes FOR TABLES IN SCHEMA, which streams every table in the schema — "+
			"recreate it with an explicit list: DROP PUBLICATION %s; CREATE PUBLICATION %s FOR TABLE <list>",
		name, name, name,
	)
}

// createdMeanwhile reports whether CREATE PUBLICATION failed because another
// session created it first: it existed already, or was committed while ours waited.
func createdMeanwhile(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "42710" || pgErr.Code == "23505")
}

// bootstrapPublication verifies an existing publication or, when it is
// missing and WALERA_TABLES lists tables, creates it FOR TABLE. Publications
// that stream more than a table list are refused.
func bootstrapPublication(ctx context.Context, conn bootstrapDB, cfg bootstrapConfig, logger zerolog.Logger) error {
	exists, allTables, err := lookupPublication(ctx, conn, cfg.PublicationName)
	if err != nil {
		return err
	}
	if !exists {
		if len(cfg.Tables) == 0 {
			return fmt.Errorf(
				"publication %q does not exist — create it (CREATE PUBLICATION %s FOR TABLE <list>) or set WALERA_TABLES so Walera creates it",
				cfg.PublicationName, cfg.PublicationName,
			)
		}
		// Before CREATE: a publication made from a wrong list would stay.
		if err := cfg.Aliases.CheckTables(cfg.Tables); err != nil {
			return err
		}
		ddl := fmt.Sprintf(
			"CREATE PUBLICATION %s FOR TABLE %s WITH (publish = 'insert, update, delete')",
			cfg.PublicationName, strings.Join(cfg.Tables, ", "),
		)
		_, createErr := conn.Exec(ctx, ddl)
		if createErr == nil {
			logger.Info().Str("publication", cfg.PublicationName).Int("table_count", len(cfg.Tables)).Msg("publication created")
			return checkAliases(ctx, conn, cfg)
		}
		if createdMeanwhile(createErr) {
			if exists, allTables, err = lookupPublication(ctx, conn, cfg.PublicationName); err != nil {
				return err
			}
		}
		if !exists {
			return fmt.Errorf("failed to create publication %q: %w", cfg.PublicationName, createErr)
		}
		logger.Info().Str("publication", cfg.PublicationName).Msg("publication was just created by another instance; checking it")
	}
	if allTables {
		return errAllTablesPublication(cfg.PublicationName)
	}
	if hasSchemas, err := publicationHasSchemas(ctx, conn, cfg.PublicationName); err != nil {
		return err
	} else if hasSchemas {
		return errSchemaPublication(cfg.PublicationName)
	}
	var tableCount int
	if err := conn.QueryRow(ctx,
		"SELECT count(*) FROM pg_publication_tables WHERE pubname = $1",
		cfg.PublicationName,
	).Scan(&tableCount); err != nil {
		return fmt.Errorf("publication table count failed (%s): %w", cfg.PublicationName, err)
	}
	if tableCount == 0 {
		return fmt.Errorf("publication %q has no tables — add tables with ALTER PUBLICATION %s ADD TABLE <list>", cfg.PublicationName, cfg.PublicationName)
	}
	logger.Info().Str("publication", cfg.PublicationName).Int("table_count", tableCount).Msg("publication check passed")
	if len(cfg.Tables) > 0 {
		bootstrapVerifyTables(ctx, conn, cfg.PublicationName, cfg.Tables, logger)
	}
	return checkAliases(ctx, conn, cfg)
}

func checkAliases(ctx context.Context, conn bootstrapDB, cfg bootstrapConfig) error {
	if len(cfg.Aliases) == 0 {
		return nil
	}
	published, err := publicationTables(ctx, conn, cfg.PublicationName)
	if err != nil {
		return fmt.Errorf("aliases cannot be checked: %w", err)
	}
	return cfg.Aliases.CheckTables(published)
}

// publicationTables returns the tables of the publication as schema.table.
func publicationTables(ctx context.Context, conn bootstrapDB, publication string) ([]string, error) {
	rows, err := conn.Query(ctx,
		"SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = $1",
		publication,
	)
	if err != nil {
		return nil, fmt.Errorf("list the tables of publication %q: %w", publication, err)
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			return nil, fmt.Errorf("list the tables of publication %q: %w", publication, err)
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the tables of publication %q: %w", publication, err)
	}
	return tables, nil
}

func checkSlotHeadroom(ctx context.Context, conn bootstrapDB, headroomMin int, logger zerolog.Logger) {
	var maxSlots, usedSlots int
	if err := conn.QueryRow(ctx,
		"SELECT setting::int FROM pg_settings WHERE name = 'max_replication_slots'",
	).Scan(&maxSlots); err != nil {
		logger.Warn().Err(err).Msg("could not query max_replication_slots; skipping headroom check")
		return
	}
	if err := conn.QueryRow(ctx,
		"SELECT count(*) FROM pg_replication_slots",
	).Scan(&usedSlots); err != nil {
		logger.Warn().Err(err).Msg("could not query pg_replication_slots; skipping headroom check")
		return
	}
	freeSlots := maxSlots - usedSlots
	if freeSlots < headroomMin {
		logger.Warn().
			Int("max_replication_slots", maxSlots).
			Int("used_slots", usedSlots).
			Int("free_slots", freeSlots).
			Int("slot_headroom_min", headroomMin).
			Msg("WARNING: low replication slot headroom — risk of slot exhaustion")
		return
	}
	logger.Info().
		Int("free_slots", freeSlots).
		Int("slot_headroom_min", headroomMin).
		Msg("slot headroom check passed")
}

func bootstrapVerifyTables(ctx context.Context, conn bootstrapDB, publication string, want []string, logger zerolog.Logger) {
	published, err := publicationTables(ctx, conn, publication)
	if err != nil {
		logger.Warn().Err(err).Msg("bootstrap: could not compare the publication with WALERA_TABLES")
		return
	}
	have := make(map[string]struct{}, len(published))
	for _, t := range published {
		have[t] = struct{}{}
	}
	wantSet := make(map[string]struct{}, len(want))
	var missing []string
	for _, t := range want {
		wantSet[t] = struct{}{}
		if _, ok := have[t]; !ok {
			missing = append(missing, t)
		}
	}
	var extra []string
	for t := range have {
		if _, ok := wantSet[t]; !ok {
			extra = append(extra, t)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) == 0 && len(extra) == 0 {
		logger.Info().Str("publication", publication).
			Int("table_count", len(want)).
			Msg("bootstrap: publication table list matches WALERA_TABLES")
		return
	}
	ev := logger.Warn().Str("publication", publication)
	if len(missing) > 0 {
		ev = ev.Strs("missing_from_publication", missing)
	}
	if len(extra) > 0 {
		ev = ev.Strs("extra_in_publication", extra)
	}
	ev.Msg("bootstrap: publication membership differs from WALERA_TABLES; reconcile manually via ALTER PUBLICATION")
}
