//go:build linux

package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/walera/walera/internal/auth"
)

func TestJudge(t *testing.T) {
	good := result{P99ms: 20, WaleraCPU: 0.9}
	with := func(change func(*result)) result {
		r := good
		change(&r)
		return r
	}
	for _, tc := range []struct {
		name       string
		r          result
		anyLatency bool
		want       outcome
	}{
		{"good", good, false, passed},
		{"slow", with(func(r *result) { r.P99ms = 1001 }), false, failed},
		{"slow, and latency does not count", with(func(r *result) { r.P99ms = 1001 }), true, passed},
		{"a lost frame", with(func(r *result) { r.Problems = map[string]int{"streams without all their transactions": 1} }), true, failed},
		{"an auth timeout", with(func(r *result) {
			r.Metrics = map[string]float64{`walera_auth_requests_total{result="unavailable"}`: 1}
		}), false, failed},
		{"the lag grows", with(func(r *result) { r.LagMB = []int64{0, 10, 20, 30, 40} }), false, failed},
		{"the lag is a saw", with(func(r *result) { r.LagMB = []int64{0, 30, 10, 30, 10} }), false, passed},
		{"good in spite of the noise", with(func(r *result) { r.ForeignCPU, r.GeneratorCPU = 2, 4 }), false, passed},
		{"slow with noise", with(func(r *result) { r.P99ms, r.ForeignCPU = 1001, 0.2 }), false, invalid},
		{"slow with noise beside PostgreSQL", with(func(r *result) { r.P99ms, r.ForeignPG = 1001, 0.5 }), false, invalid},
		{"slow, PostgreSQL has room enough", with(func(r *result) { r.P99ms, r.ForeignPG = 1001, 0.3 }), false, failed},
		{"slow with a busy generator", with(func(r *result) { r.P99ms, r.GeneratorCPU = 1001, 3.3 }), false, invalid},
		{"dead, whatever the noise", with(func(r *result) { r.Died, r.ForeignCPU, r.LateMs = "out of memory", 2, 600 }), true, failed},
		{"the load was not there", with(func(r *result) { r.LateMs = 600 }), false, invalid},
	} {
		if got, why := judge(tc.r, tc.anyLatency, 4, 4); got != tc.want {
			t.Errorf("%s: got %s %v, want %s", tc.name, got, why, tc.want)
		}
	}
}

func TestSummarize(t *testing.T) {
	median, exact, unstable := summarize([]ceiling{{Load: 100, Exact: true}, {Load: 90, Exact: true}, {Load: 95}})
	if median != 95 || exact || unstable {
		t.Errorf("got %v %t %t, want 95 false false", median, exact, unstable)
	}
	if _, _, unstable := summarize([]ceiling{{Load: 100}, {Load: 80}, {Load: 95}}); !unstable {
		t.Error("a spread of 20 of 95 is unstable")
	}
}

func TestRoleCores(t *testing.T) {
	const top = `Type: cpu
Duration: 10s, Total samples = 19.50s (195.00%)
Active filters:
   focus=x
Showing nodes accounting for 4.88s, 25.03% of 19.50s total
      flat  flat%   sum%        cum   cum%
`
	if got := round(roleCores(top)); got != 0.49 {
		t.Errorf("got %v cores, want 0.49", got)
	}
	if got := roleCores("no samples"); got != 0 {
		t.Errorf("got %v, want 0", got)
	}
}

func TestBackend(t *testing.T) {
	b := &backend{delay: 50 * time.Millisecond, ttl: 7,
		tables:   func(user string) string { return `{"orders":["` + user + `"]}` },
		snapshot: func(channel string) []byte { return []byte(`{"for":"` + channel + `"}`) }}
	ask := func(body, token string) string {
		r := httptest.NewRequest(http.MethodPost, "/auth/permissions", strings.NewReader(body))
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		b.ServeHTTP(w, r)
		return strings.TrimSpace(w.Body.String())
	}
	start := time.Now()
	if got, want := ask(`{"channel":"orders:1"}`, "u1"), `{"initial_data":{"for":"orders:1"},"tables":{"orders":["u1"]},"ttl_seconds":7,"user_id":"u1"}`; got != want {
		t.Errorf("opening: got %s, want %s", got, want)
	}
	if d := time.Since(start); d < 50*time.Millisecond {
		t.Errorf("answered in %v, want the delay", d)
	}
	if got, want := ask(`{"channel":"orders:1","user_id":"u2"}`, ""), `{"tables":{"orders":["u2"]},"ttl_seconds":7,"user_id":"u2"}`; got != want {
		t.Errorf("re-check: got %s, want %s", got, want)
	}
}

// Every scenario must be able to run at both ends of its knob.
func TestScenarios(t *testing.T) {
	for _, sc := range scenarios {
		for _, load := range []float64{sc.start, sc.limit} {
			p := sc.plan(load)
			perUser := map[string]int{}
			for _, s := range p.streams {
				if s.channel == "" {
					t.Fatalf("%s at %v: a stream without a channel", sc.name, load)
				}
				perUser[s.user]++
			}
			for user, n := range perUser {
				if n > 100 {
					t.Errorf("%s at %v: %d streams of %s, Walera allows 100", sc.name, load, n, user)
				}
			}
			if len(p.streams) > 50_000 {
				t.Errorf("%s at %v: %d streams, Walera allows 50000", sc.name, load, len(p.streams))
			}
			if got := p.auth.tables("u1"); !strings.HasPrefix(got, `{"`) {
				t.Errorf("%s: grant %s", sc.name, got)
			}
			for _, f := range p.feeds {
				if c := f.tx(0); c.sql == "" {
					t.Errorf("%s: a feed without SQL", sc.name)
				}
			}
		}
	}
}

// Streams share a frame if their grants agree on the changed table, orders.
func TestDistinctGrants(t *testing.T) {
	for name, want := range map[string]int{"distinct-grants": 1000, "distinct-elsewhere": 1} {
		chosen, err := choose(name)
		if err != nil {
			t.Fatal(err)
		}
		p := chosen[0].plan(1)
		grants, orders := map[string]bool{}, map[string]bool{}
		for _, s := range p.streams {
			w, err := auth.ParseWhitelist([]byte(`{"user_id":"u","tables":` + p.auth.tables(s.user) + `}`))
			if err != nil {
				t.Fatal(name, err)
			}
			grants[w.Grant.Key()] = true
			orders[w.Grant.KeyFor([]string{"orders"})] = true
		}
		if len(grants) != 1000 || len(orders) != want {
			t.Errorf("%s: %d grants, %d of them different in orders; want 1000 and %d", name, len(grants), len(orders), want)
		}
	}
}

func TestDiskFree(t *testing.T) {
	if err := diskFree("/", 1); err != nil {
		t.Error(err)
	}
	if diskFree("/", 1<<62) == nil {
		t.Error("the disk has exabytes to spare")
	}
}
