package metrics

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// waleraSeries lists every walera_* series with its value.
func waleraSeries(t *testing.T, r *Registry) []string {
	t.Helper()
	families, err := r.Gatherer().Gather()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range families {
		if !strings.HasPrefix(f.GetName(), "walera_") {
			continue
		}
		for _, m := range f.GetMetric() {
			series := f.GetName()
			for _, l := range m.GetLabel() {
				series += fmt.Sprintf("{%s=%q}", l.GetName(), l.GetValue())
			}
			out = append(out, fmt.Sprintf("%s %g", series, m.GetCounter().GetValue()+m.GetGauge().GetValue()))
		}
	}
	return out
}

func TestRegistry_Series(t *testing.T) {
	r := New()
	var connected bool
	r.ReportPGConnection(func() bool { return connected })
	initial := []string{
		`walera_events_sent_total{type="exact"} 0`,
		`walera_events_sent_total{type="wildcard"} 0`,
		"walera_pg_connection_status 0",
		`walera_subscriber_disconnects_total{reason="auth_revoked"} 0`,
		`walera_subscriber_disconnects_total{reason="auth_unavailable"} 0`,
		`walera_subscriber_disconnects_total{reason="client_closed"} 0`,
		`walera_subscriber_disconnects_total{reason="grants_changed"} 0`,
		`walera_subscriber_disconnects_total{reason="multi_root"} 0`,
		`walera_subscriber_disconnects_total{reason="replication_gap"} 0`,
		`walera_subscriber_disconnects_total{reason="shutdown"} 0`,
		`walera_subscriber_disconnects_total{reason="slow_consumer"} 0`,
		`walera_subscriber_disconnects_total{reason="tx_too_large"} 0`,
		`walera_subscribers_active{type="exact"} 0`,
		`walera_subscribers_active{type="wildcard"} 0`,
	}
	if got := waleraSeries(t, r); !slices.Equal(got, initial) {
		t.Errorf("a new registry has\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(initial, "\n"))
	}

	r.SubscribersActive("exact").Set(2)
	r.EventsSent("wildcard").Add(3)
	r.SubscriberDisconnects("shutdown").Inc()
	r.AuthRequests("ok").Inc()
	connected = true
	got := waleraSeries(t, r)
	for _, want := range []string{
		`walera_subscribers_active{type="exact"} 2`,
		`walera_events_sent_total{type="wildcard"} 3`,
		`walera_subscriber_disconnects_total{reason="shutdown"} 1`,
		`walera_auth_requests_total{result="ok"} 1`,
		"walera_pg_connection_status 1",
	} {
		if !slices.Contains(got, want) {
			t.Errorf("no %s in\n%s", want, strings.Join(got, "\n"))
		}
	}
}
