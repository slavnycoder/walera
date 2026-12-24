package app

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/rs/zerolog"
)

func serveHTTP(srv *http.Server, logger zerolog.Logger) error {
	logger.Info().Msg("h2c enabled on SSE listener")
	logger.Info().Str("addr", srv.Addr).Msg("HTTP server listening")
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("HTTP server: %w", err)
	}
	return nil
}

func newHTTPServer(cfg AppConfig, handler http.Handler) *http.Server {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr:              cfg.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    16 << 10,
		Protocols:         p,
		// A handler's write deadline only queues RST_STREAM, which cannot leave
		// while the client is not reading TCP. This closes the connection.
		HTTP2: &http.HTTP2Config{WriteByteTimeout: cfg.SSE.WriteTimeout},
	}
}
