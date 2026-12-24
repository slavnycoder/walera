package app

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

type App struct {
	logger      zerolog.Logger
	txCh        <-chan wal.Tx
	broadcaster *router.Broadcaster
	httpServer  *http.Server

	// runs are the parts of the service; an error from one stops them all.
	runs []func(context.Context) error
}
