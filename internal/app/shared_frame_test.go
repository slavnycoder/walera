package app

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

type frameStream struct {
	cfg    router.SubscriberConfig
	grant  string
	sub    *router.Subscriber
	frames []string
}

func (s *frameStream) open(t *testing.T, bc *router.Broadcaster) {
	t.Helper()
	grant, err := auth.ParseWhitelist([]byte(s.grant))
	if err != nil {
		t.Fatal(err)
	}
	cfg := s.cfg
	cfg.Send = func(f []byte) bool { s.frames = append(s.frames, string(f)); return true }
	s.sub = router.NewSubscriber(cfg)
	s.sub.Activate(grant.Grant)
	bc.Register(s.sub)
}

// Streams that are served together get byte for byte what each would get alone,
// whatever the others are granted.
func TestFanOut_SharedFramesEqualSeparateOnes(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // G404: a repeatable test
	tables := map[string][]string{
		"orders":     {"id", "status", "total", "note"},
		"line_items": {"id", "order_id", "sku"},
		"audits":     {"id", "actor"},
	}
	names := []string{"orders", "line_items", "audits"}
	value := func() string { return "v" + strconv.Itoa(rng.IntN(1000)) }

	registry := metrics.New()
	newBroadcaster := func() *router.Broadcaster {
		cfg := router.Defaults()
		cfg.MaxChangesPerTx = 6 // some transactions are too large for some grants
		return router.New(cfg, router.Deps{Logger: zerolog.Nop(), Metrics: registry, Encode: encodeTx})
	}

	grant := func() string {
		granted := map[string][]string{}
		for _, table := range names {
			if table != "orders" && rng.IntN(2) == 0 {
				continue
			}
			cols := []string{}
			for _, i := range rng.Perm(len(tables[table])) { // the backend's order does not matter
				if rng.IntN(3) > 0 {
					cols = append(cols, tables[table][i])
				}
			}
			granted[table] = cols
		}
		body, _ := json.Marshal(map[string]any{"user_id": "u" + value(), "tables": granted})
		return string(body)
	}

	tx := func(lsn int) wal.Tx {
		out := wal.Tx{ID: uint32(lsn), CommitLSN: 100, CommitTS: time.Unix(int64(lsn), 0)}
		root := strconv.Itoa(1 + rng.IntN(3))
		for range 1 + rng.IntN(9) {
			table := names[rng.IntN(len(names))]
			ch := wal.Change{Schema: "public", Table: table, PK: value(), PKCol: "id"}
			if table == "orders" {
				ch.PK = root
				if rng.IntN(20) == 0 {
					ch.PK = "2" // sometimes a second root
				}
			}
			if rng.IntN(10) == 0 {
				ch.Schema = "private"
			}
			row := map[string]any{"id": ch.PK}
			for _, col := range tables[table][1:] {
				if rng.IntN(3) > 0 {
					row[col] = value()
				}
			}
			switch rng.IntN(3) {
			case 0:
				ch.Op, ch.Data = wal.OpInsert, row
			case 1:
				ch.Op, ch.Data = wal.OpUpdate, row
			case 2:
				ch.Op = wal.OpDelete
			}
			out.Changes = append(out.Changes, ch)
		}
		return out
	}

	sharing, delivered, dropped := 0, 0, 0
	for range 150 {
		grants := []string{grant(), grant(), grant()}
		var together []*frameStream
		for range 12 {
			cfg := router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: names[rng.IntN(len(names))]}
			if rng.IntN(2) == 0 {
				cfg.Kind, cfg.Table, cfg.PK = router.KindExact, "orders", strconv.Itoa(1+rng.IntN(3))
			}
			together = append(together, &frameStream{cfg: cfg, grant: grants[rng.IntN(len(grants))]})
		}
		txs := []wal.Tx{tx(1), tx(2), tx(3)}
		run := func(streams ...*frameStream) {
			bc := newBroadcaster()
			for _, s := range streams {
				s.open(t, bc)
			}
			txCh := make(chan wal.Tx, len(txs))
			for _, tx := range txs {
				txCh <- tx
			}
			close(txCh)
			if err := bc.Ingest(context.Background(), txCh); err != nil {
				t.Fatal(err)
			}
		}
		run(together...)
		seen := map[string]bool{}
		for _, s := range together {
			alone := &frameStream{cfg: s.cfg, grant: s.grant}
			run(alone)
			if s.sub.Reason() != alone.sub.Reason() || !slices.Equal(s.frames, alone.frames) {
				t.Fatalf("%+v with %s:\n got %q, reason %q\nwant %q, reason %q",
					s.cfg, s.grant, s.frames, s.sub.Reason(), alone.frames, alone.sub.Reason())
			}
			for _, frame := range s.frames {
				if seen[frame] {
					sharing++
				}
				seen[frame] = true
				delivered++
			}
			if s.sub.Reason() != "" {
				dropped++
			}
		}
	}
	if sharing < 100 || delivered < 500 || dropped < 100 {
		t.Fatalf("the test lost its coverage: %d frames, %d shared, %d dropped streams", delivered, sharing, dropped)
	}
}

// Grants that differ only in tables a transaction did not touch cost one frame.
func TestFanOut_GrantsEqualForTheTransactionShareFrame(t *testing.T) {
	t.Parallel()
	encoded := 0
	bc := router.New(router.Defaults(), router.Deps{Logger: zerolog.Nop(), Metrics: metrics.New(), Encode: func(tx wal.Tx) ([]byte, bool) {
		encoded++
		return encodeTx(tx)
	}})
	stream := func(tables string) *frameStream {
		s := &frameStream{
			cfg:   router.SubscriberConfig{Kind: router.KindWildcard, Schema: "public", Table: "orders"},
			grant: `{"user_id":"u","tables":` + tables + `}`,
		}
		s.open(t, bc)
		return s
	}
	same := []*frameStream{
		stream(`{"orders":["status"]}`),
		stream(`{"orders":["status"],"audits":["actor"]}`),
		stream(`{"orders":["status"],"audits":[]}`),
	}
	send := func(changes ...wal.Change) {
		t.Helper()
		txCh := make(chan wal.Tx, 1)
		txCh <- wal.Tx{ID: 1, CommitLSN: 1, Changes: changes}
		close(txCh)
		if err := bc.Ingest(t.Context(), txCh); err != nil {
			t.Fatal(err)
		}
	}
	order := wal.Change{Schema: "public", Table: "orders", Op: wal.OpUpdate, PK: "1", PKCol: "id", Data: map[string]any{"id": "1", "status": "paid", "total": "5"}}
	audit := wal.Change{Schema: "public", Table: "audits", Op: wal.OpInsert, PK: "9", PKCol: "id", Data: map[string]any{"id": "9", "actor": "bob"}}

	send(order)
	if encoded != 1 {
		t.Errorf("a change of orders alone was encoded %d times, want once", encoded)
	}
	encoded = 0
	send(order, audit)
	if encoded != 3 {
		t.Errorf("a change of both tables was encoded %d times, want 3: the grants differ in audits", encoded)
	}
	for i, want := range []string{"", `"actor":"bob"`, `"audits"`} {
		frame := same[i].frames[1]
		if i == 0 && strings.Contains(frame, "audits") || !strings.Contains(frame, want) || i != 1 && strings.Contains(frame, "bob") {
			t.Errorf("stream %d got %s", i, frame)
		}
	}
}
