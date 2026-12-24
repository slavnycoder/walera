package sse

import (
	"net/http"
	"regexp"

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
	bc               broadcaster
	wal              walReader
	cfg              Config
	authClient       *auth.Client
	limits           *limits.Limits
	logger           zerolog.Logger
	metrics          *metrics.Registry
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
	allowHeaders := "Authorization, X-Request-ID, Content-Type"
	for _, name := range cfg.ForwardedHeaders { // never one of the above: auth.Config.Validate
		allowHeaders += ", " + http.CanonicalHeaderKey(name)
	}
	return &Handler{
		bc:               deps.Broadcaster,
		wal:              deps.WAL,
		cfg:              cfg,
		authClient:       deps.Auth,
		limits:           deps.Limits,
		logger:           deps.Logger,
		metrics:          deps.Metrics,
		corsAllowHeaders: allowHeaders,
	}
}

func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /sse/v1/{table}/{pk}", h.serveExact)
	mux.HandleFunc("GET /sse/v1/{table}/all", h.serveWildcard)
	mux.HandleFunc("OPTIONS /sse/v1/{table}/{pk}", h.servePreflight)
}

func (h *Handler) serveExact(w http.ResponseWriter, r *http.Request) {
	table := r.PathValue("table")
	pk := r.PathValue("pk") // never empty or "all": the mux matches neither here

	if !tableNameRe.MatchString(table) || len(pk) > 256 {
		h.writeJSON(w, r, http.StatusBadRequest, "error", "invalid_channel")
		return
	}

	startLSN, ok := h.parseSinceLSN(w, r)
	if !ok {
		return
	}

	h.serveStream(w, r, router.SubscriberConfig{
		Kind: router.KindExact, Schema: "public", Table: table, PK: pk, StartLSN: startLSN,
	}, table+":"+pk)
}

func (h *Handler) serveWildcard(w http.ResponseWriter, r *http.Request) {
	table := r.PathValue("table")

	if !tableNameRe.MatchString(table) {
		h.writeJSON(w, r, http.StatusBadRequest, "error", "invalid_channel")
		return
	}

	startLSN, ok := h.parseSinceLSN(w, r)
	if !ok {
		return
	}

	h.serveStream(w, r, router.SubscriberConfig{
		Kind: router.KindWildcard, Schema: "public", Table: table, StartLSN: startLSN,
	}, table+":all")
}

// parseSinceLSN returns 0, never a valid position, when the client gave none.
func (h *Handler) parseSinceLSN(w http.ResponseWriter, r *http.Request) (pglogrepl.LSN, bool) {
	raw := r.URL.Query().Get("since_lsn")
	if raw == "" {
		return 0, true
	}
	parsed, err := pglogrepl.ParseLSN(raw)
	if err != nil {
		h.writeJSON(w, r, http.StatusBadRequest, "error", "invalid_since_lsn")
		return 0, false
	}
	return parsed, true
}
