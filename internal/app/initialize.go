package app

import (
	"context"
	"net/http"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/health"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

type authWiring struct {
	AuthClient *auth.Client
	Limits     *limits.Limits
}

type dataPlaneWiring struct {
	Encoder     *sse.Encoder
	Broadcaster *router.Broadcaster
	Handler     *sse.Handler
}

func InitializeApp(cfg AppConfig, logger zerolog.Logger) *App {
	registry := metrics.New()
	aw := wireAuth(cfg, logger, registry)
	encoder := sse.NewEncoder(cfg.HTTP.MaxPayloadBytes)
	broadcaster := router.New(cfg.Router, router.Deps{
		Logger:  logger,
		Metrics: registry,
		Encoder: encoder,
	})
	walReader, txCh := wireCore(cfg, logger, broadcaster)
	dp := wireDataPlane(cfg, logger, registry, aw, encoder, broadcaster, walReader)
	mux := http.NewServeMux()
	health.Routes(mux, walReader.Connected, registry, cfg.HTTP.CORSOrigins)
	dp.Handler.Routes(mux)

	a := &App{
		Config:      &cfg,
		Logger:      logger,
		Metrics:     registry,
		WalReader:   walReader,
		TxCh:        txCh,
		AuthClient:  aw.AuthClient,
		Limits:      aw.Limits,
		Encoder:     dp.Encoder,
		RouterIndex: dp.Broadcaster,
		SSEHandler:  dp.Handler,
		HTTPServer:  newMainHTTPServer(cfg, mux, logger),
	}
	a.runs = []func(context.Context) error{a.WalReader.Run, a.ingest, a.serveHTTP}
	return a
}

func wireCore(cfg AppConfig, logger zerolog.Logger, bc *router.Broadcaster) (*wal.Reader, <-chan wal.Tx) {
	return wal.New(cfg.WAL, wal.Deps{
		Logger: logger,
		OnSlotCreated: func() {
			if n := bc.DropAll("replication_gap"); n > 0 {
				logger.Warn().Int("subscribers", n).Msg("replication gap: subscribers dropped")
			}
		},
	})
}

func wireAuth(cfg AppConfig, logger zerolog.Logger, registry *metrics.Registry) authWiring {
	authClient := auth.New(cfg.Auth, auth.Deps{
		Logger:  logger,
		Metrics: registry,
	})

	lim := limits.New(cfg.Limits, limits.Deps{Logger: logger})

	return authWiring{
		AuthClient: authClient,
		Limits:     lim,
	}
}

func wireDataPlane(cfg AppConfig, logger zerolog.Logger, registry *metrics.Registry, aw authWiring, encoder *sse.Encoder, broadcaster *router.Broadcaster, walReader *wal.Reader) dataPlaneWiring {
	handler := sse.NewHandler(
		sse.Config{
			CORSOrigins:       cfg.HTTP.CORSOrigins,
			HeartbeatInterval: cfg.Router.HeartbeatInterval,
			WriteTimeout:      cfg.HTTP.WriteTimeout,
			ExactBuffer:       cfg.Router.ExactBuffer,
			WildcardBuffer:    cfg.Router.WildcardBuffer,
			DefaultTTL:        time.Duration(cfg.Auth.DefaultTTLSeconds) * time.Second,
			ForwardedHeaders:  cfg.Auth.ForwardedHeaders,
			Aliases:           cfg.WAL.Aliases,
		},
		sse.Deps{
			Broadcaster: broadcaster,
			WAL:         walReader,
			Auth:        aw.AuthClient,
			Limits:      aw.Limits,
			Logger:      logger,
			Metrics:     registry,
		},
	)

	return dataPlaneWiring{
		Encoder:     encoder,
		Broadcaster: broadcaster,
		Handler:     handler,
	}
}
