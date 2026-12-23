package wal

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
)

// startSlot creates a temporary slot and starts streaming from it.
func (r *Reader) startSlot(ctx context.Context, conn *pgconn.PgConn) error {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}
	name := r.cfg.NewSlotName(hostname)

	r.log.Info().Str("slot", name).Msg("creating replication slot; waiting for open transactions to finish")
	slot, err := pglogrepl.CreateReplicationSlot(ctx, conn, name, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{
			Temporary: true,
			Mode:      pglogrepl.LogicalReplication,
		})
	if err != nil {
		return fmt.Errorf("wal: CreateReplicationSlot %q: %w", name, err)
	}
	start, err := pglogrepl.ParseLSN(slot.ConsistentPoint)
	if err != nil {
		return fmt.Errorf("wal: ParseLSN %q: %w", slot.ConsistentPoint, err)
	}
	// A commit can sit exactly at start, and subscribers skip commits up to
	// and including their start.
	r.lsn.Store(uint64(start - 1))
	r.log.Info().Str("start_lsn", start.String()).Str("slot", name).Msg("replication slot created")
	r.dropQueued()
	// The slot holds every change from here on. Streams dropped next may be back
	// at once and must not be refused.
	r.connected.Store(true)
	r.onSlotCreated()

	startCtx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	err = pglogrepl.StartReplication(startCtx, conn, name, start,
		pglogrepl.StartReplicationOptions{
			Mode: pglogrepl.LogicalReplication,
			PluginArgs: []string{
				"proto_version '1'",
				fmt.Sprintf("publication_names '%s'", r.cfg.PublicationName),
			},
		})
	if err != nil {
		return fmt.Errorf("wal: StartReplication %q: %w", name, err)
	}
	r.log.Info().Str("publication", string(r.cfg.PublicationName)).Msg("replication started")
	return nil
}
