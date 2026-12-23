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
	"github.com/walera/walera/internal/walconn"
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

type httpWiring struct {
	HealthServer *health.Server
	Mux          *http.ServeMux
	MainServer   *http.Server
}

func InitializeApp(cfg AppConfig, logger zerolog.Logger, adminConn walconn.AdminConn) (*App, func(), error) {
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
	hw := wireHTTP(cfg, logger, registry, walReader, aw, dp.Handler)

	a := &App{
		Config:       &cfg,
		Logger:       logger,
		Metrics:      registry,
		AdminConn:    adminConn,
		WalReader:    walReader,
		TxCh:         txCh,
		AuthClient:   aw.AuthClient,
		Limits:       aw.Limits,
		Encoder:      dp.Encoder,
		RouterIndex:  dp.Broadcaster,
		SSEHandler:   dp.Handler,
		HealthServer: hw.HealthServer,
		HTTPServer:   hw.MainServer,
	}
	a.runs = []func(context.Context) error{a.WalReader.Run, a.ingest, a.serveHTTP}
	return a, func() {}, nil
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
			Addr:              cfg.HTTP.Addr,
			CORSOrigins:       cfg.HTTP.CORSOrigins,
			HeartbeatInterval: cfg.Router.HeartbeatInterval,
			MaxPayloadBytes:   cfg.HTTP.MaxPayloadBytes,
			WriteTimeout:      cfg.HTTP.WriteTimeout,
			Router:            cfg.Router,
			Auth:              cfg.Auth,
		},
		sse.Deps{
			Broadcaster: broadcaster,
			WAL:         walReader,
			Auth: sse.AuthDeps{
				Client: aw.AuthClient,
			},
			Limits:  aw.Limits,
			Logger:  logger,
			Metrics: registry,
		},
	)

	return dataPlaneWiring{
		Encoder:     encoder,
		Broadcaster: broadcaster,
		Handler:     handler,
	}
}

func wireHTTP(cfg AppConfig, logger zerolog.Logger, registry *metrics.Registry, walReader *wal.Reader, aw authWiring, handler *sse.Handler) httpWiring {
	healthSrv := health.New(cfg.Health, health.Deps{
		Logger:    logger,
		PgChecker: walReader,
		Metrics:   registry,
	})
	healthSrv.SetCORSOrigins(cfg.HTTP.CORSOrigins)

	mux := http.NewServeMux()
	healthSrv.Routes(mux)
	handler.Routes(mux)

	mainSrv := newMainHTTPServer(cfg, mux, logger)

	return httpWiring{
		HealthServer: healthSrv,
		Mux:          mux,
		MainServer:   mainSrv,
	}
}
