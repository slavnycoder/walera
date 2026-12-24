package sse

import (
	"cmp"
	"net/http"
	"regexp"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
)

type broadcaster interface {
	Register(sub *router.Subscriber)
	Deregister(sub *router.Subscriber)
}

type walReader interface {
	Connected() bool
	CurrentLSN() pglogrepl.LSN
}

var tableNameRe = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,63}$`)

type Handler struct {
	cfg              Config
	deps             Deps
	corsAllowHeaders string
}

type Deps struct {
	Broadcaster broadcaster

	WAL walReader

	Auth *auth.Client

	Limits *limits.Limits

	Logger zerolog.Logger

	Metrics *metrics.Registry
}

func validateDeps(deps Deps) {
	if deps.Broadcaster == nil {
		panic("sse.NewHandler: Deps.Broadcaster is required")
	}
	if deps.WAL == nil {
		panic("sse.NewHandler: Deps.WAL is required")
	}
	if deps.Auth == nil {
		panic("sse.NewHandler: Deps.Auth is required")
	}
	if deps.Limits == nil {
		panic("sse.NewHandler: Deps.Limits is required")
	}
	if deps.Metrics == nil {
		panic("sse.NewHandler: Deps.Metrics is required")
	}
}

func NewHandler(cfg Config, deps Deps) *Handler {
	validateDeps(deps)
	// Clients built on fetch repeat the last id of a stream; Walera ignores it.
	allowHeaders := "Authorization, X-Request-ID, Content-Type, Last-Event-ID"
	for _, name := range cfg.ForwardedHeaders { // never one of the above: auth.Config.Validate
		allowHeaders += ", " + http.CanonicalHeaderKey(name)
	}
	return &Handler{cfg: cfg, deps: deps, corsAllowHeaders: allowHeaders}
}

func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /sse/v1/{table}/{pk}", h.serve(router.KindExact))
	mux.HandleFunc("GET /sse/v1/{table}/all", h.serve(router.KindWildcard))
	mux.HandleFunc("OPTIONS /sse/v1/{table}/{pk}", h.servePreflight)
}

func (h *Handler) serve(kind router.Kind) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Opening a stream may take longer than the server's deadline for a response.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
		// ServeMux sends HEAD here too. Its response has no body, so a stream
		// would never notice that the client has left.
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET, OPTIONS")
			h.writeStatusOnlyError(w, r, http.StatusMethodNotAllowed, 0)
			return
		}
		// The key is empty only on the route for all rows: {pk} matches neither "" nor "all".
		sc := router.SubscriberConfig{Kind: kind, Schema: "public", Table: r.PathValue("table"), PK: r.PathValue("pk")}
		if !tableNameRe.MatchString(sc.Table) || len(sc.PK) > 256 {
			h.writeJSON(w, r, http.StatusBadRequest, "error", "invalid_channel")
			return
		}
		if raw := r.URL.Query().Get("since_lsn"); raw != "" {
			var err error
			if sc.StartLSN, err = pglogrepl.ParseLSN(raw); err != nil {
				h.writeJSON(w, r, http.StatusBadRequest, "error", "invalid_since_lsn")
				return
			}
		}
		h.serveStream(w, r, sc, sc.Table+":"+cmp.Or(sc.PK, "all"))
	}
}
