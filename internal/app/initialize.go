package app

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/health"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

const maxPayloadBytes = 10 << 20

func encodeTx(tx wal.Tx) (frame []byte, tooLarge bool) {
	return sse.EncodeTx(tx, maxPayloadBytes)
}

func InitializeApp(cfg AppConfig, logger zerolog.Logger) *App {
	registry := metrics.New()
	broadcaster := router.New(cfg.Router, router.Deps{
		Logger:  logger,
		Metrics: registry,
		Encode:  encodeTx,
	})
	reader, txCh := wal.New(cfg.WAL, wal.Deps{
		Logger: logger,
		OnSlotCreated: func() {
			if n := broadcaster.DropAll("replication_gap"); n > 0 {
				logger.Warn().Int("subscribers", n).Msg("replication gap: subscribers dropped")
			}
		},
	})

	mux := http.NewServeMux()
	health.Routes(mux, reader.Connected, registry, cfg.SSE.CORSOrigins)
	sse.NewHandler(cfg.SSE, sse.Deps{
		Broadcaster: broadcaster,
		WAL:         reader,
		Auth:        auth.New(cfg.Auth, auth.Deps{Logger: logger, Metrics: registry}),
		Limits:      limits.New(cfg.Limits),
		Logger:      logger,
		Metrics:     registry,
	}).Routes(mux)

	httpServer := newHTTPServer(cfg, mux)

	return &App{
		logger:      logger,
		txCh:        txCh,
		broadcaster: broadcaster,
		httpServer:  httpServer,
		runs: []func(context.Context) error{
			reader.Run,
			func(ctx context.Context) error { return broadcaster.Ingest(ctx, txCh) },
			func(context.Context) error { return serveHTTP(httpServer, logger) },
		},
	}
}
