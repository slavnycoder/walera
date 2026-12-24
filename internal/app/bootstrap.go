package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/config"
	"github.com/walera/walera/internal/wal"
)

type bootstrapDB interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// PrepareDatabase checks PostgreSQL and creates a missing publication, over a
// connection of its own that nothing needs afterwards.
func PrepareDatabase(ctx context.Context, cfg wal.Config, logger zerolog.Logger) error {
	conn, err := pgx.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", config.ConnectError(err))
	}
	defer conn.Close(context.Background()) //nolint:errcheck
	return prepareDatabase(ctx, cfg, logger, conn)
}

func prepareDatabase(ctx context.Context, cfg wal.Config, logger zerolog.Logger, conn bootstrapDB) error {
	maxSlots, err := verifyPGPrereqs(ctx, conn, logger)
	if err != nil {
		return err
	}
	if err := verifyReplicationRole(ctx, conn, logger); err != nil {
		return err
	}
	if err := bootstrapPublication(ctx, conn, cfg, logger); err != nil {
		return err
	}
	checkSlotHeadroom(ctx, conn, maxSlots, cfg.SlotHeadroomMin, logger)
	return nil
}

// verifyPGPrereqs returns max_replication_slots.
func verifyPGPrereqs(ctx context.Context, conn bootstrapDB, logger zerolog.Logger) (int, error) {
	var walLevel string
	var maxSlots, maxSenders, version int
	if err := conn.QueryRow(ctx,
		"SELECT current_setting('wal_level'), current_setting('max_replication_slots')::int, "+
			"current_setting('max_wal_senders')::int, current_setting('server_version_num')::int",
	).Scan(&walLevel, &maxSlots, &maxSenders, &version); err != nil {
		return 0, fmt.Errorf("failed to query pg_settings for prereq verification: %w", err)
	}
	wantLevel, levelOK := "logical", walLevel == "logical"
	// PostgreSQL 19 raises replica to logical by itself while a slot exists.
	if version >= 190000 {
		wantLevel, levelOK = "replica or logical", levelOK || walLevel == "replica"
	}
	for _, s := range []struct {
		name, value, required string
		ok                    bool
	}{
		{"wal_level", walLevel, wantLevel, levelOK},
		{"max_replication_slots", strconv.Itoa(maxSlots), ">= 1", maxSlots >= 1},
		{"max_wal_senders", strconv.Itoa(maxSenders), ">= 1", maxSenders >= 1},
	} {
		if !s.ok {
			return 0, fmt.Errorf(
				"PostgreSQL setting %q does not meet Walera's prerequisites (actual=%q required=%q) — edit postgresql.conf and restart the server",
				s.name, s.value, s.required,
			)
		}
		logger.Info().Str("setting", s.name).Str("value", s.value).Msg("postgres prereq verified")
	}
	return maxSlots, nil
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

// createdMeanwhile reports whether CREATE PUBLICATION failed because another
// session created it first: it existed already, or was committed while ours waited.
func createdMeanwhile(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "42710" || pgErr.Code == "23505")
}

// bootstrapPublication verifies an existing publication or, when it is
// missing and WALERA_TABLES lists tables, creates it FOR TABLE. Publications
// that stream more than a table list are refused.
func bootstrapPublication(ctx context.Context, conn bootstrapDB, cfg wal.Config, logger zerolog.Logger) error {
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
			return fmt.Errorf("the publication would be created from WALERA_TABLES: %w", err)
		}
		ddl := fmt.Sprintf(
			"CREATE PUBLICATION %s FOR TABLE %s WITH (publish = 'insert, update, delete')",
			cfg.PublicationName, strings.Join(cfg.Tables, ", "),
		)
		_, createErr := conn.Exec(ctx, ddl)
		if createErr == nil {
			logger.Info().Str("publication", cfg.PublicationName).Int("table_count", len(cfg.Tables)).Msg("publication created")
			if len(cfg.Aliases) == 0 {
				return nil
			}
			published, err := publicationTables(ctx, conn, cfg.PublicationName)
			if err != nil {
				return fmt.Errorf("aliases cannot be checked: %w", err)
			}
			return cfg.Aliases.CheckTables(published)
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
		return fmt.Errorf(
			"publication %q is FOR ALL TABLES, which streams every table in the database — "+
				"recreate it with an explicit table list: DROP PUBLICATION %s; CREATE PUBLICATION %s FOR TABLE <list>",
			cfg.PublicationName, cfg.PublicationName, cfg.PublicationName,
		)
	}
	if hasSchemas, err := publicationHasSchemas(ctx, conn, cfg.PublicationName); err != nil {
		return err
	} else if hasSchemas {
		return fmt.Errorf(
			"publication %q includes FOR TABLES IN SCHEMA, which streams every table in the schema — "+
				"recreate it with an explicit list: DROP PUBLICATION %s; CREATE PUBLICATION %s FOR TABLE <list>",
			cfg.PublicationName, cfg.PublicationName, cfg.PublicationName,
		)
	}
	published, err := publicationTables(ctx, conn, cfg.PublicationName)
	if err != nil {
		return err
	}
	if len(published) == 0 {
		return fmt.Errorf("publication %q has no tables — add tables with ALTER PUBLICATION %s ADD TABLE <list>", cfg.PublicationName, cfg.PublicationName)
	}
	logger.Info().Str("publication", cfg.PublicationName).Int("table_count", len(published)).Msg("publication check passed")
	if len(cfg.Tables) > 0 {
		bootstrapVerifyTables(cfg.PublicationName, cfg.Tables, published, logger)
	}
	return cfg.Aliases.CheckTables(published)
}

// publicationTables returns the tables of the publication as schema.table.
func publicationTables(ctx context.Context, conn bootstrapDB, publication string) ([]string, error) {
	rows, err := conn.Query(ctx,
		"SELECT DISTINCT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = $1",
		publication,
	)
	var tables []string
	if err == nil {
		tables, err = pgx.CollectRows(rows, pgx.RowTo[string])
	}
	if err != nil {
		return nil, fmt.Errorf("list the tables of publication %q: %w", publication, err)
	}
	return tables, nil
}

func checkSlotHeadroom(ctx context.Context, conn bootstrapDB, maxSlots, headroomMin int, logger zerolog.Logger) {
	var usedSlots int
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

func bootstrapVerifyTables(publication string, want, published []string, logger zerolog.Logger) {
	missing := slices.DeleteFunc(slices.Clone(want), func(t string) bool { return slices.Contains(published, t) })
	extra := slices.DeleteFunc(slices.Clone(published), func(t string) bool { return slices.Contains(want, t) })
	slices.Sort(missing)
	slices.Sort(extra)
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
