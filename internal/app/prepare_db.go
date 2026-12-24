package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/config"
	"github.com/walera/walera/internal/wal"
)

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
