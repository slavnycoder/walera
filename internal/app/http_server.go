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
		Handler:           bounded(handler, cfg.SSE.WriteTimeout),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    16 << 10,
		Protocols:         p,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			limitUnsent(c)
			return ctx
		},
		// net/http's own answer to "OPTIONS *" bypasses Handler and waits for a body.
		DisableGeneralOptionsHandler: true,
		// A handler's write deadline only queues RST_STREAM, which cannot leave
		// while the client is not reading TCP. This closes the connection.
		HTTP2: &http.HTTP2Config{WriteByteTimeout: cfg.SSE.WriteTimeout},
	}
}

// bounded keeps a client from holding a request forever. A handler that takes
// longer or writes more than writeTimeout allows sets a deadline of its own.
func bounded(h http.Handler, writeTimeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.SetWriteDeadline(time.Now().Add(writeTimeout))
		// Nothing here takes a body, and over HTTP/1.1 net/http waits for an
		// announced one before it sends the response. Over HTTP/2 it does not, and
		// an unknown length (-1) is also what some proxies send for no body.
		if r.ContentLength > 0 || r.ContentLength < 0 && r.ProtoMajor == 1 {
			_ = rc.SetReadDeadline(time.Now())
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		h.ServeHTTP(w, r)
	})
}
