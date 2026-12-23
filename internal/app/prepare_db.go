package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/config"
)

// PrepareDatabase checks PostgreSQL and creates a missing publication, over a
// connection of its own that nothing needs afterwards.
func PrepareDatabase(ctx context.Context, cfg *AppConfig, logger zerolog.Logger) error {
	conn, err := pgx.Connect(ctx, cfg.WAL.PostgresDSN)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", config.ConnectError(err))
	}
	defer conn.Close(context.Background()) //nolint:errcheck
	return prepareDatabase(ctx, cfg, logger, conn)
}

func prepareDatabase(ctx context.Context, cfg *AppConfig, logger zerolog.Logger, conn bootstrapDB) error {
	if err := verifyPGPrereqs(ctx, conn, logger); err != nil {
		return err
	}
	if err := verifyReplicationRole(ctx, conn, logger); err != nil {
		return err
	}
	if err := bootstrapPublication(ctx, conn, bootstrapConfig{
		PublicationName: string(cfg.WAL.PublicationName),
		Tables:          cfg.WAL.Tables,
		Aliases:         cfg.WAL.Aliases,
	}, logger); err != nil {
		return err
	}

	checkSlotHeadroom(ctx, conn, cfg.WAL.SlotHeadroomMin, logger)
	return nil
}
