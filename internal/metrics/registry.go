package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Registry struct {
	reg                   *prometheus.Registry
	subscribersActive     *prometheus.GaugeVec
	eventsSentTotal       *prometheus.CounterVec
	subscriberDisconnects *prometheus.CounterVec
	authRequestsTotal     *prometheus.CounterVec
}

func New() *Registry {
	reg := prometheus.NewRegistry()
	r := &Registry{
		reg: reg,
		subscribersActive: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "walera_subscribers_active",
				Help: "Active SSE subscribers by kind (exact|wildcard).",
			},
			[]string{"type"},
		),
		eventsSentTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "walera_events_sent_total",
				Help: "Total SSE frames sent to subscribers by kind (exact|wildcard). Counts tx frames only (not heartbeats or initial_data).",
			},
			[]string{"type"},
		),
		subscriberDisconnects: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "walera_subscriber_disconnects_total",
				Help: "Total subscriber disconnects by reason (slow_consumer|tx_too_large|client_closed|shutdown|auth_revoked|auth_unavailable|grants_changed|multi_root|replication_gap).",
			},
			[]string{"reason"},
		),
		authRequestsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "walera_auth_requests_total",
				Help: "Auth backend requests by result (ok|unauthorized|forbidden|not_found|unavailable).",
			},
			[]string{"result"},
		),
	}

	reg.MustRegister(
		r.subscribersActive,
		r.eventsSentTotal,
		r.subscriberDisconnects,
		r.authRequestsTotal,
		collectors.NewGoCollector(collectors.WithGoCollectorRuntimeMetrics(collectors.MetricsAll)),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	// increase() misses the first event of a series that starts with it.
	for _, reason := range []string{
		"slow_consumer", "tx_too_large", "client_closed", "shutdown", "auth_revoked",
		"auth_unavailable", "grants_changed", "multi_root", "replication_gap",
	} {
		r.subscriberDisconnects.WithLabelValues(reason).Add(0)
	}
	for _, kind := range []string{"exact", "wildcard"} {
		r.subscribersActive.WithLabelValues(kind)
		r.eventsSentTotal.WithLabelValues(kind)
	}

	return r
}

func (r *Registry) SubscribersActive(kind string) prometheus.Gauge {
	return r.subscribersActive.WithLabelValues(kind)
}

func (r *Registry) EventsSent(kind string) prometheus.Counter {
	return r.eventsSentTotal.WithLabelValues(kind)
}

func (r *Registry) SubscriberDisconnects(reason string) prometheus.Counter {
	return r.subscriberDisconnects.WithLabelValues(reason)
}

func (r *Registry) AuthRequests(result string) prometheus.Counter {
	return r.authRequestsTotal.WithLabelValues(result)
}

// ReportPGConnection adds the metric that asks connected on every scrape.
func (r *Registry) ReportPGConnection(connected func() bool) {
	r.reg.MustRegister(prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Name: "walera_pg_connection_status",
			Help: "PG replication status (1=has a replication slot, 0=disconnected or still creating it).",
		},
		func() float64 {
			if connected() {
				return 1
			}
			return 0
		},
	))
}

func (r *Registry) Gatherer() prometheus.Gatherer {
	return r.reg
}
