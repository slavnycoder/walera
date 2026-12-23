package app

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/rs/zerolog"
)

func (a *App) ingest(ctx context.Context) error {
	return a.RouterIndex.Ingest(ctx, a.TxCh)
}

func (a *App) serveHTTP(context.Context) error {
	a.Logger.Info().Str("addr", a.Config.HTTP.Addr).Msg("HTTP server listening")
	if err := a.HTTPServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("HTTP server: %w", err)
	}
	return nil
}

func newMainHTTPServer(cfg AppConfig, mux *http.ServeMux, logger zerolog.Logger) *http.Server {
	srv := &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,

		MaxHeaderBytes: cfg.HTTP.MaxHeaderBytes,
		ConnState: func(c net.Conn, state http.ConnState) {
			if state != http.StateNew {
				return
			}
			tcpConn, ok := c.(*net.TCPConn)
			if !ok {
				return
			}
			_ = tcpConn.SetKeepAlive(true)
			_ = tcpConn.SetKeepAlivePeriod(30 * time.Second)
		},
	}
	if cfg.HTTP.H2CEnabled {
		p := new(http.Protocols)
		p.SetHTTP1(true)
		p.SetUnencryptedHTTP2(true)
		srv.Protocols = p
		// A handler's write deadline only queues RST_STREAM, which cannot leave
		// while the client is not reading TCP. This closes the connection.
		srv.HTTP2 = &http.HTTP2Config{WriteByteTimeout: cfg.HTTP.WriteTimeout}
		logger.Info().Msg("h2c enabled on SSE listener")
	}
	return srv
}
