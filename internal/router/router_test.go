package router

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	dto "github.com/prometheus/client_model/go"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/wal"
)

type stubEncoder struct {
	overflow bool
	mu       sync.Mutex
	last     Event
	calls    int
}

func (e *stubEncoder) Encode(ev Event) ([]byte, bool) {
	e.mu.Lock()
	e.calls++
	e.last = ev
	e.mu.Unlock()
	if e.overflow {
		return nil, true
	}
	pks := make([]string, 0, len(ev.MatchedIndices))
	for _, i := range ev.MatchedIndices {
		if i >= 0 && i < len(ev.Tx.Changes) {
			pks = append(pks, ev.Tx.Changes[i].PK)
		}
	}
	body, _ := json.Marshal(map[string]any{
		"tx_id":      ev.Tx.ID,
		"commit_lsn": ev.Tx.CommitLSN.String(),
		"pks":        pks,
	})
	return body, false
}

func (e *stubEncoder) lastEvent() Event {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.last
}

type recordedSub struct {
	sub    *Subscriber
	mu     sync.Mutex
	frames [][]byte
	events []Event
	limit  int
	enc    *stubEncoder
}

func (r *recordedSub) useEncoder(enc *stubEncoder) {
	r.mu.Lock()
	r.enc = enc
	r.mu.Unlock()
}

func mkChange(op wal.Op, schema, table, pk string) wal.Change {
	c := wal.Change{
		Schema: schema,
		Table:  table,
		Op:     op,
		PK:     pk,
		PKCol:  "id",
	}
	switch op {
	case wal.OpInsert:
		c.Data = map[string]any{"id": pk}
	case wal.OpUpdate:
		c.Changed = map[string]any{"id": pk}
	case wal.OpDelete:
		// PK-only change: no column payload.
	}
	return c
}

func mkTx(commitLSN pglogrepl.LSN, txID uint32, changes ...wal.Change) wal.Tx {
	return wal.Tx{
		ID:        txID,
		CommitLSN: commitLSN,
		CommitTS:  time.Date(2026, 5, 15, 0, 0, 0, 0, time.UTC),
		Changes:   changes,
	}
}

// allowAll is a test-only Filter that admits every change unchanged.
func allowAll(c wal.Change) (wal.Change, bool) { return c, false }

type testGrant struct {
	key    string
	filter Filter
}

func (g testGrant) Key() string                            { return g.key }
func (g testGrant) Filter(c wal.Change) (wal.Change, bool) { return g.filter(c) }

var (
	recordersMu sync.Mutex
	recorders   = map[*Subscriber]*recordedSub{}
)

func mkExactSub(schema, table, pk string, startLSN pglogrepl.LSN, bufCap int) *Subscriber {
	rec := newRecordedExactSubWithPK(schema, table, pk, startLSN, bufCap)
	return rec.sub
}

func mkWildcardSub(schema, table string, startLSN pglogrepl.LSN, bufCap int) *Subscriber {
	rec := newRecordedWildcardSubWithCap(schema, table, startLSN, bufCap)
	return rec.sub
}

func newRecordedExactSubWithPK(schema, table, pk string, startLSN pglogrepl.LSN, limit int) *recordedSub {
	s := NewSubscriber(
		SubscriberConfig{
			Kind:     KindExact,
			Schema:   schema,
			Table:    table,
			PK:       pk,
			StartLSN: startLSN,
		},
	)
	s.Activate(testGrant{"all", allowAll})
	rec := &recordedSub{sub: s, limit: limit}
	s.WireSendFunc(recordingSendFunc(rec))
	recordersMu.Lock()
	recorders[s] = rec
	recordersMu.Unlock()
	return rec
}

func newRecordedWildcardSubWithCap(schema, table string, startLSN pglogrepl.LSN, limit int) *recordedSub {
	s := NewSubscriber(
		SubscriberConfig{
			Kind:     KindWildcard,
			Schema:   schema,
			Table:    table,
			StartLSN: startLSN,
		},
	)
	s.Activate(testGrant{"all", allowAll})
	rec := &recordedSub{sub: s, limit: limit}
	s.WireSendFunc(recordingSendFunc(rec))
	recordersMu.Lock()
	recorders[s] = rec
	recordersMu.Unlock()
	return rec
}

func recordingSendFunc(rec *recordedSub) func(frame []byte) bool {
	return func(frame []byte) bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		if rec.limit > 0 && len(rec.frames) >= rec.limit {
			return false
		}
		fc := make([]byte, len(frame))
		copy(fc, frame)
		rec.frames = append(rec.frames, fc)
		if rec.enc != nil {
			rec.events = append(rec.events, rec.enc.lastEvent())
		}
		return true
	}
}

func recordedFor(t *testing.T, sub *Subscriber) *recordedSub {
	t.Helper()
	recordersMu.Lock()
	rec, ok := recorders[sub]
	recordersMu.Unlock()
	if !ok {
		t.Fatalf("recordedFor: no recorder for subscriber %s — was the sub built via NewSubscriber directly?", sub.ID())
	}
	return rec
}

func mkBroadcaster(maxChanges int) (*Broadcaster, *metrics.Registry) {
	m := metrics.New()
	b := New(Config{
		ExactBuffer:       64,
		WildcardBuffer:    512,
		MaxChangesPerTx:   maxChanges,
		HeartbeatInterval: 15 * time.Second,
	}, Deps{
		Logger:  zerolog.Nop(),
		Metrics: m,
		Encoder: &stubEncoder{},
	})
	return b, m
}

func gatherGauge(t *testing.T, reg *metrics.Registry, name, labelKey, labelVal string) float64 {
	t.Helper()
	families, err := reg.Gatherer().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			if matchLabel(m, labelKey, labelVal) {
				return m.GetGauge().GetValue()
			}
		}
	}
	return 0
}

func matchLabel(m *dto.Metric, key, val string) bool {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == key && lp.GetValue() == val {
			return true
		}
	}
	return false
}

// mkBroadcasterLog is mkBroadcaster with warnings captured; only for tests that
// call routeTx synchronously (the buffer is not goroutine-safe).
func mkBroadcasterLog(maxChanges int) (*Broadcaster, *bytes.Buffer) {
	b, _ := mkBroadcaster(maxChanges)
	var buf bytes.Buffer
	b.log = zerolog.New(&buf)
	return b, &buf
}

func drainOne(t *testing.T, sub *Subscriber, timeout time.Duration) Event {
	t.Helper()
	rec := recordedFor(t, sub)
	deadline := time.Now().Add(timeout)
	for {
		rec.mu.Lock()
		framesLen := len(rec.frames)
		eventsLen := len(rec.events)
		rec.mu.Unlock()

		if framesLen > 0 {
			rec.mu.Lock()
			var ev Event
			if eventsLen > 0 {
				ev = rec.events[0]
				rec.events = rec.events[1:]
			}
			frame := rec.frames[0]
			rec.frames = rec.frames[1:]
			rec.mu.Unlock()
			if eventsLen > 0 {
				return ev
			}

			return synthesizeEvent(t, frame)
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscriber %s: no event within %v", sub.ID(), timeout)
			return Event{}
		}
		time.Sleep(time.Millisecond)
	}
}

func synthesizeEvent(t *testing.T, frame []byte) Event {
	t.Helper()
	var m struct {
		TxID      uint32   `json:"tx_id"`
		CommitLSN string   `json:"commit_lsn"`
		PKs       []string `json:"pks"`
	}
	if err := json.Unmarshal(frame, &m); err != nil {
		t.Fatalf("synthesizeEvent: unmarshal: %v (raw=%q)", err, frame)
	}
	lsn, err := pglogrepl.ParseLSN(m.CommitLSN)
	if err != nil {
		t.Fatalf("synthesizeEvent: ParseLSN(%q): %v", m.CommitLSN, err)
	}
	indices := make([]int, len(m.PKs))
	for i := range m.PKs {
		indices[i] = i
	}
	return Event{
		Tx:             wal.Tx{ID: m.TxID, CommitLSN: lsn},
		MatchedIndices: indices,
	}
}

func expectNoFrame(t *testing.T, sub *Subscriber, timeout time.Duration) {
	t.Helper()
	rec := recordedFor(t, sub)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rec.mu.Lock()
		got := len(rec.frames)
		rec.mu.Unlock()
		if got > 0 {
			t.Errorf("subscriber %s: unexpected frame delivered (%d total)", sub.ID(), got)
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func runIngest(b *Broadcaster, ctx context.Context, txCh <-chan wal.Tx) (<-chan struct{}, *error) {
	done := make(chan struct{})
	var retErr error
	go func() {
		retErr = b.Ingest(ctx, txCh)
		close(done)
	}()
	return done, &retErr
}

func sendTx(t *testing.T, txCh chan<- wal.Tx, tx wal.Tx) {
	t.Helper()
	select {
	case txCh <- tx:
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("timeout pushing tx %d onto txCh", tx.ID)
	}
}

func TestBroadcaster_ExactFanOut_SingleMatch(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "users", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	tx := mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpInsert, "public", "users", "42"))
	sendTx(t, txCh, tx)

	ev := drainOne(t, sub, 200*time.Millisecond)
	if got, want := len(ev.MatchedIndices), 1; got != want {
		t.Errorf("MatchedIndices length: got %d; want %d", got, want)
	}
	if len(ev.MatchedIndices) > 0 && ev.MatchedIndices[0] != 0 {
		t.Errorf("MatchedIndices[0]: got %d; want 0", ev.MatchedIndices[0])
	}
	if ev.Tx.CommitLSN != tx.CommitLSN {
		t.Errorf("Tx.CommitLSN: got %s; want %s", ev.Tx.CommitLSN, tx.CommitLSN)
	}

	cancel()
	<-done
}

func TestBroadcaster_ExactFanOut_MultipleSubscribersSameRow(t *testing.T) {
	t.Parallel()

	b, reg := mkBroadcaster(10000)
	a := mkExactSub("public", "users", "42", 0, 4)
	c := mkExactSub("public", "users", "42", 0, 4)
	recordedFor(t, a).useEncoder(b.enc.(*stubEncoder))
	recordedFor(t, c).useEncoder(b.enc.(*stubEncoder))
	b.Register(a)
	b.Register(c)

	if got, want := b.ExactLen(), 2; got != want {
		t.Fatalf("ExactLen after two exact subscribers: got %d; want %d", got, want)
	}
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 2 {
		t.Fatalf("subscribers_active{type=exact} after two Registers: got %v; want 2", v)
	}

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	sendTx(t, txCh, mkTx(pglogrepl.LSN(0x110), 11, mkChange(wal.OpInsert, "public", "users", "42")))

	for _, sub := range []*Subscriber{a, c} {
		ev := drainOne(t, sub, 200*time.Millisecond)
		if got, want := ev.MatchedIndices, []int{0}; !equalInts(got, want) {
			t.Errorf("subscriber %s MatchedIndices: got %v; want %v", sub.ID(), got, want)
		}
	}

	b.Deregister(a)
	if got, want := b.ExactLen(), 1; got != want {
		t.Fatalf("ExactLen after deregistering one exact subscriber: got %d; want %d", got, want)
	}
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 1 {
		t.Fatalf("subscribers_active{type=exact} after one Deregister: got %v; want 1", v)
	}

	sendTx(t, txCh, mkTx(pglogrepl.LSN(0x120), 12, mkChange(wal.OpUpdate, "public", "users", "42")))

	expectNoFrame(t, a, 50*time.Millisecond)
	ev := drainOne(t, c, 200*time.Millisecond)
	if got, want := ev.MatchedIndices, []int{0}; !equalInts(got, want) {
		t.Errorf("remaining subscriber MatchedIndices: got %v; want %v", got, want)
	}

	b.Deregister(c)
	if got, want := b.ExactLen(), 0; got != want {
		t.Errorf("ExactLen after deregistering both exact subscribers: got %d; want %d", got, want)
	}
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 0 {
		t.Errorf("subscribers_active{type=exact} after both Deregisters: got %v; want 0", v)
	}

	cancel()
	<-done
}

func TestBroadcaster_WildcardFanOut_MultiChange(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkWildcardSub("public", "users", 0, 8)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	tx := mkTx(pglogrepl.LSN(0x200), 2,
		mkChange(wal.OpInsert, "public", "users", "1"),
		mkChange(wal.OpUpdate, "public", "users", "1"),
		mkChange(wal.OpInsert, "public", "orders", "999"),
	)
	sendTx(t, txCh, tx)

	ev := drainOne(t, sub, 200*time.Millisecond)
	// Under per-tx semantics: wildcard subscriber on users becomes eligible once
	// any users change matches; fullIndices covers the whole tx [0,1,2] including
	// the orders:999 change. allowAll keeps all 3 changes.
	// The tx touches only one users PK ("1"), so the multi_root guard
	// does not fire — multiple changes for the SAME anchor PK are normal.
	want := []int{0, 1, 2}
	if got := ev.MatchedIndices; !equalInts(got, want) {
		t.Errorf("MatchedIndices: got %v; want %v", got, want)
	}

	expectNoFrame(t, sub, 50*time.Millisecond)

	cancel()
	<-done
}

func TestBroadcaster_ExactAndWildcardSameTx_SingleEventPerSub(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	exact := mkExactSub("public", "users", "42", 0, 8)
	wild := mkWildcardSub("public", "users", 0, 8)
	recordedFor(t, exact).useEncoder(b.enc.(*stubEncoder))
	recordedFor(t, wild).useEncoder(b.enc.(*stubEncoder))
	b.Register(exact)
	b.Register(wild)

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	// Tx touches a single anchor PK ("42") with three changes — multi_root guard
	// does not fire, both subscribers receive one event with all three changes.
	// (Multi-PK same-table txs are covered by TestBroadcaster_MultiRoot_*.)
	tx := mkTx(pglogrepl.LSN(0x300), 3,
		mkChange(wal.OpInsert, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
	)
	sendTx(t, txCh, tx)

	exactEv := drainOne(t, exact, 200*time.Millisecond)
	if got, want := exactEv.MatchedIndices, []int{0, 1, 2}; !equalInts(got, want) {
		t.Errorf("exact MatchedIndices: got %v; want %v (per-tx: full tx delivered once eligible)", got, want)
	}

	wildEv := drainOne(t, wild, 200*time.Millisecond)
	if got, want := wildEv.MatchedIndices, []int{0, 1, 2}; !equalInts(got, want) {
		t.Errorf("wildcard MatchedIndices: got %v; want %v", got, want)
	}

	expectNoFrame(t, exact, 50*time.Millisecond)
	expectNoFrame(t, wild, 50*time.Millisecond)

	cancel()
	<-done
}

func TestBroadcaster_StartLSN_FilterBelow(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "users", "42", pglogrepl.LSN(0x100), 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	txCh := make(chan wal.Tx, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	sendTx(t, txCh, mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpInsert, "public", "users", "42")))

	sendTx(t, txCh, mkTx(pglogrepl.LSN(0x101), 2, mkChange(wal.OpInsert, "public", "users", "42")))

	ev := drainOne(t, sub, 200*time.Millisecond)
	if ev.Tx.CommitLSN != pglogrepl.LSN(0x101) {
		t.Errorf("delivered tx CommitLSN: got %s; want 0/101", ev.Tx.CommitLSN)
	}

	expectNoFrame(t, sub, 50*time.Millisecond)

	cancel()
	<-done
}

func TestBroadcaster_TxTooLarge_ExactCap(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(3)
	sub := mkExactSub("public", "users", "42", 0, 16)
	b.Register(sub)

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	tx := mkTx(pglogrepl.LSN(0x400), 4,
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
	)
	sendTx(t, txCh, tx)

	select {
	case <-sub.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("subscriber not dropped within 500ms")
	}
	if got, want := sub.Reason(), "tx_too_large"; got != want {
		t.Errorf("Reason: got %q; want %q", got, want)
	}

	expectNoFrame(t, sub, 50*time.Millisecond)

	cancel()
	<-done
}

func TestBroadcaster_TxTooLarge_WildcardCap(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(2)
	sub := mkWildcardSub("public", "users", 0, 16)
	b.Register(sub)

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	// All changes target the same anchor PK so the multi_root guard does NOT
	// trip — the test isolates the post-filter cap path; three changes for
	// users:1 exceed cap=2 → tx_too_large drop.
	tx := mkTx(pglogrepl.LSN(0x500), 5,
		mkChange(wal.OpInsert, "public", "users", "1"),
		mkChange(wal.OpUpdate, "public", "users", "1"),
		mkChange(wal.OpUpdate, "public", "users", "1"),
	)
	sendTx(t, txCh, tx)

	select {
	case <-sub.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("wildcard subscriber not dropped within 500ms")
	}
	if got, want := sub.Reason(), "tx_too_large"; got != want {
		t.Errorf("Reason: got %q; want %q", got, want)
	}

	cancel()
	<-done
}

func TestBroadcaster_TxTooLarge_ExactRelaxed_GEN03(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "users", "42", 0, 0)
	b.Register(sub)

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	const nChanges = 1500
	changes := make([]wal.Change, nChanges)
	for i := range changes {
		changes[i] = mkChange(wal.OpUpdate, "public", "users", "42")
	}
	tx := mkTx(pglogrepl.LSN(0x600), 6, changes...)
	sendTx(t, txCh, tx)

	ev := drainOne(t, sub, 500*time.Millisecond)
	if got, want := len(ev.MatchedIndices), nChanges; got != want {
		t.Errorf("MatchedIndices length: got %d; want %d", got, want)
	}

	cancel()
	<-done
}

func TestBroadcaster_SlowConsumerDisconnect(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "users", "42", 0, 2)
	b.Register(sub)

	txCh := make(chan wal.Tx, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	sendTx(t, txCh, mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpInsert, "public", "users", "42")))
	sendTx(t, txCh, mkTx(pglogrepl.LSN(0x200), 2, mkChange(wal.OpInsert, "public", "users", "42")))
	sendTx(t, txCh, mkTx(pglogrepl.LSN(0x300), 3, mkChange(wal.OpInsert, "public", "users", "42")))

	select {
	case <-sub.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("subscriber not dropped within 500ms (slow-consumer regression)")
	}
	if got, want := sub.Reason(), "slow_consumer"; got != want {
		t.Errorf("Reason: got %q; want %q", got, want)
	}

	cancel()
	<-done
}

func TestBroadcaster_Ingest_ExitsOnCtxCancel(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())

	done, errPtr := runIngest(b, ctx, txCh)
	cancel()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("Ingest did not exit within 200ms of ctx cancel")
	}
	if *errPtr != context.Canceled {
		t.Errorf("Ingest return error: got %v; want context.Canceled", *errPtr)
	}
}

func TestBroadcaster_Ingest_ExitsOnTxChClose(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done, errPtr := runIngest(b, ctx, txCh)
	close(txCh)

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("Ingest did not exit within 200ms of txCh close")
	}
	if *errPtr != nil {
		t.Errorf("Ingest return error: got %v; want nil", *errPtr)
	}
}

func TestBroadcaster_DeregisterDecrementsGauge(t *testing.T) {
	t.Parallel()

	b, reg := mkBroadcaster(10000)
	sub := mkExactSub("public", "users", "42", 0, 4)

	b.Register(sub)
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 1 {
		t.Errorf("after Register: subscribers_active{type=exact}: got %v; want 1", v)
	}

	b.Deregister(sub)
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 0 {
		t.Errorf("after Deregister: subscribers_active{type=exact}: got %v; want 0", v)
	}
}

func TestRouteTxFilterAllDroppedSilently(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "users", "42", 0, 4)
	sub.filter = func(c wal.Change) (wal.Change, bool) { return c, true }
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x100), 1,
		mkChange(wal.OpInsert, "public", "users", "42"),
	)
	b.routeTx(tx)

	expectNoFrame(t, sub, 100*time.Millisecond)

	if sub.Reason() != "" {
		t.Errorf("Reason: got %q; want empty (silent drop must not call sub.Drop)", sub.Reason())
	}

}

func TestRouteTxFilterPartialKept(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := mkWildcardSub("public", "users", 0, 8)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))

	sub.filter = func(c wal.Change) (wal.Change, bool) {
		c2 := c
		if c.Data != nil {
			c2.Data = map[string]any{"id": c.Data["id"]}
		}
		return c2, false
	}
	b.Register(sub)

	// Two changes for the same anchor PK keep the multi_root guard out of
	// the way — this test exercises the Filter-clone path.
	tx := mkTx(pglogrepl.LSN(0x200), 2,
		mkChange(wal.OpInsert, "public", "users", "1"),
		mkChange(wal.OpUpdate, "public", "users", "1"),
	)
	b.routeTx(tx)

	ev := drainOne(t, sub, 200*time.Millisecond)
	if got, want := len(ev.Tx.Changes), 2; got != want {
		t.Errorf("ev.Tx.Changes length: got %d; want %d", got, want)
	}
	if got, want := len(ev.MatchedIndices), 2; got != want {
		t.Errorf("ev.MatchedIndices length: got %d; want %d", got, want)
	}
	if !equalInts(ev.MatchedIndices, []int{0, 1}) {
		t.Errorf("ev.MatchedIndices: got %v; want [0 1] (clone uses new indices)", ev.MatchedIndices)
	}

	if reflect.ValueOf(ev.Tx.Changes).Pointer() == reflect.ValueOf(tx.Changes).Pointer() {
		t.Error("ev.Tx.Changes shares backing array with input tx.Changes — Filter path failed to clone")
	}
}

func TestRouteTx_PendingStoresNothing(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := NewSubscriber(SubscriberConfig{Kind: KindExact, Schema: "public", Table: "users", PK: "42"})
	sub.WireSendFunc(func([]byte) bool { t.Error("frame sent before the grant"); return true })
	b.Register(sub)

	// multi_root while pending is just another missed change, not a drop.
	b.routeTx(mkTx(pglogrepl.LSN(0x300), 3,
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "43")))

	if got := sub.Reason(); got != "" {
		t.Errorf("Reason = %q; want alive", got)
	}
	if sub.Activate(testGrant{"all", allowAll}) {
		t.Error("Activate = true; want the missed transaction reported")
	}
}

// Before the start position a transaction is already in the snapshot.
func TestRouteTx_PendingIgnoresOldTx(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := NewSubscriber(SubscriberConfig{Kind: KindExact, Schema: "public", Table: "users", PK: "42", StartLSN: 0x300})
	b.Register(sub)
	b.routeTx(mkTx(pglogrepl.LSN(0x300), 3, mkChange(wal.OpUpdate, "public", "users", "42")))
	if !sub.Activate(testGrant{"all", allowAll}) {
		t.Error("Activate = false; want clean")
	}
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestBroadcaster_WholeTransactionEligibility:
// A subscriber to todo_lists:42 becomes eligible for the whole tx once
// the todo_lists:42 UPDATE matches. The tx also contains a tasks:99 INSERT.
// Under per-tx semantics the subscriber must receive BOTH changes (not only
// the anchor change).
func TestBroadcaster_WholeTransactionEligibility(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "todo_lists", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	txCh := make(chan wal.Tx, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	// Tx contains both the anchor change and a co-transactional change.
	tx := mkTx(pglogrepl.LSN(0x1000), 100,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpInsert, "public", "tasks", "99"),
	)
	sendTx(t, txCh, tx)

	// Subscriber must receive an event once the anchor matches.
	ev := drainOne(t, sub, 200*time.Millisecond)

	// Event must contain BOTH changes (indices 0 and 1) because the
	// subscriber is eligible for the whole tx.
	if got, want := len(ev.MatchedIndices), 2; got != want {
		t.Errorf("MatchedIndices length: got %d; want %d (both tx changes expected)", got, want)
	}
	if !equalInts(ev.MatchedIndices, []int{0, 1}) {
		t.Errorf("MatchedIndices: got %v; want [0 1] (full tx in commit order)", ev.MatchedIndices)
	}

	cancel()
	<-done
}

// TestBroadcaster_CoTxWhitelistedDelivery:
// A subscriber Filter admits both todo_lists and tasks changes from the same tx.
// The single delivered Event must contain BOTH changes (not only the anchor change).
func TestBroadcaster_CoTxWhitelistedDelivery(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "todo_lists", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))

	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x1010), 101,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpInsert, "public", "tasks", "99"),
	)
	b.routeTx(tx)

	ev := drainOne(t, sub, 200*time.Millisecond)

	// Both changes must appear in the delivered event.
	if got, want := len(ev.Tx.Changes), 2; got != want {
		t.Errorf("ev.Tx.Changes length: got %d; want %d (both changes must be delivered)", got, want)
	}
	if got, want := len(ev.MatchedIndices), 2; got != want {
		t.Errorf("ev.MatchedIndices length: got %d; want %d", got, want)
	}

	// Verify both tables appear in the delivered changes.
	tables := make(map[string]bool)
	for _, ch := range ev.Tx.Changes {
		tables[ch.Table] = true
	}
	if !tables["todo_lists"] {
		t.Error("delivered event missing todo_lists change")
	}
	if !tables["tasks"] {
		t.Error("delivered event missing co-transactional tasks change")
	}
}

// TestBroadcaster_CoTxRequiresSurvivingAnchor:
// A raw channel match is not enough to authorize transaction-scoped fan-out.
// If the subscriber's Filter drops the exact anchor change, co-transactional
// changes that would otherwise pass the Filter must not be delivered.
func TestBroadcaster_CoTxRequiresSurvivingAnchor(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "todo_lists", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	sub.filter = func(c wal.Change) (wal.Change, bool) {
		if c.Table == "todo_lists" {
			return wal.Change{}, true
		}
		return c, false
	}
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x1011), 111,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpInsert, "public", "tasks", "99"),
	)
	b.routeTx(tx)

	expectNoFrame(t, sub, 100*time.Millisecond)
}

// TestBroadcaster_SingleEventPerSubDedup:
// A wildcard subscriber on todo_lists is matched by multiple changes in one tx.
// The subscriber must receive exactly ONE event containing all changes in commit order.
// The eligible-set deduplicates multiple matches to one dispatch.
func TestBroadcaster_SingleEventPerSubDedup(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	// Wildcard subscriber so multiple changes in the tx match.
	sub := mkWildcardSub("public", "todo_lists", 0, 8)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	// All three changes target the same anchor PK so the multi_root guard
	// does not fire — dedup is about a single subscriber matching multiple
	// rows of the same tx, not about cross-root delivery.
	tx := mkTx(pglogrepl.LSN(0x1020), 102,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
	)
	b.routeTx(tx)

	// Exactly one event: dedup via eligible set.
	ev := drainOne(t, sub, 200*time.Millisecond)
	expectNoFrame(t, sub, 50*time.Millisecond)

	// All three changes delivered in commit order.
	if got, want := len(ev.MatchedIndices), 3; got != want {
		t.Errorf("MatchedIndices length: got %d; want %d", got, want)
	}
	if !equalInts(ev.MatchedIndices, []int{0, 1, 2}) {
		t.Errorf("MatchedIndices: got %v; want [0 1 2] (commit order)", ev.MatchedIndices)
	}
}

// TestBroadcaster_NonMatchingTxNoDelivery:
// Subscriber to todo_lists:42; tx touches only tasks table.
// No event must be sent.
func TestBroadcaster_NonMatchingTxNoDelivery(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "todo_lists", "42", 0, 4)
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x1030), 103,
		mkChange(wal.OpInsert, "public", "tasks", "1"),
		mkChange(wal.OpInsert, "public", "tasks", "2"),
	)
	b.routeTx(tx)

	// No event must be delivered.
	expectNoFrame(t, sub, 100*time.Millisecond)

}

// TestBroadcaster_TxTooLarge_PostFilterCap:
// Filter admits more than cap changes → Drop("tx_too_large"), TxDropped incremented.
// cap=3; tx has 5 changes all admitted by Filter → subscriber dropped.
func TestBroadcaster_TxTooLarge_PostFilterCap(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(3) // cap = 3
	sub := mkWildcardSub("public", "todo_lists", 0, 16)
	b.Register(sub)

	// All five changes target the same anchor PK so the multi_root guard
	// does not pre-empt the post-filter cap path — the test isolates the
	// cap-overflow drop.
	tx := mkTx(pglogrepl.LSN(0x1040), 104,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
	)
	b.routeTx(tx)

	// Subscriber must be dropped (5 post-filter changes > cap 3).
	select {
	case <-sub.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("subscriber not dropped within 500ms (post-filter cap)")
	}
	if got, want := sub.Reason(), "tx_too_large"; got != want {
		t.Errorf("Reason: got %q; want %q", got, want)
	}
}

// TestBroadcaster_TxTooLarge_PreFilterNoFalsePositive:
// Regression-critical: tx has more changes than cap but Filter admits only <=cap changes.
// The subscriber must NOT be dropped; it receives only the whitelisted changes.
// The old pre-filter cap (checking len(indices) before the filter) would falsely drop
// this subscriber. This FAILS against the old code.
func TestBroadcaster_TxTooLarge_PreFilterNoFalsePositive(t *testing.T) {
	t.Parallel()

	const cap = 3
	b, _ := mkBroadcaster(cap)
	sub := mkExactSub("public", "todo_lists", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))

	// Filter only admits todo_lists changes; drops everything else.
	sub.filter = func(c wal.Change) (wal.Change, bool) {
		if c.Table == "todo_lists" {
			return c, false // admit
		}
		return c, true // drop non-todo_lists
	}
	b.Register(sub)

	// Tx has 5 changes total (> cap=3), but only 2 pass the filter (< cap=3).
	// Old code: len(indices)=5 > cap=3 → drop subscriber (false positive).
	// New code: len(filtered)=2 <= cap=3 → deliver without drop.
	tx := mkTx(pglogrepl.LSN(0x1050), 105,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"), // passes filter
		mkChange(wal.OpInsert, "public", "tasks", "1"),       // dropped by filter
		mkChange(wal.OpInsert, "public", "tasks", "2"),       // dropped by filter
		mkChange(wal.OpInsert, "public", "tasks", "3"),       // dropped by filter
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"), // passes filter
	)
	b.routeTx(tx)

	// Subscriber must NOT be dropped.
	ev := drainOne(t, sub, 200*time.Millisecond)
	if sub.Reason() != "" {
		t.Errorf("subscriber was unexpectedly dropped: reason=%q", sub.Reason())
	}
	// Only 2 changes pass the filter.
	if got, want := len(ev.Tx.Changes), 2; got != want {
		t.Errorf("ev.Tx.Changes length: got %d; want %d (only whitelisted changes)", got, want)
	}
}

// TestBroadcaster_FanOutRaceStress:
// Many subscribers + large tx routed under -race with no data race.
// All routing occurs in the single routeTx goroutine (WAL ingest goroutine).
// The shared frames are read-only once sent; no new goroutines.
func TestBroadcaster_FanOutRaceStress(t *testing.T) {
	t.Parallel()

	const (
		nSubscribers = 50
		nChanges     = 20
		nTxns        = 10
	)

	b, _ := mkBroadcaster(10000)

	// Register many wildcard subscribers.
	subs := make([]*Subscriber, nSubscribers)
	for i := range subs {
		subs[i] = mkWildcardSub("public", "todo_lists", 0, nChanges*nTxns+8)
		b.Register(subs[i])
	}

	txCh := make(chan wal.Tx, nTxns)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, _ := runIngest(b, ctx, txCh)

	// Send nTxns transactions each with nChanges changes.
	for txIdx := range nTxns {
		changes := make([]wal.Change, nChanges)
		for j := range changes {
			changes[j] = mkChange(wal.OpUpdate, "public", "todo_lists", "42")
		}
		lsn := pglogrepl.LSN(uint64(0x2000) + uint64(txIdx))
		sendTx(t, txCh, mkTx(lsn, uint32(200+txIdx), changes...))
	}

	// Drain all subscribers (nTxns events per subscriber).
	for _, sub := range subs {
		for range nTxns {
			_ = drainOne(t, sub, 500*time.Millisecond)
		}
	}

	cancel()
	<-done

	// If -race detected a data race the test binary would have already panicked.
	// Reaching here confirms no race was detected.
}

// TestRouteTxSchemaScoped_FilterPath: when the publication contains a same-named
// table in another schema and a tx touches both, an exact subscriber on
// public.<table>:<pk> with a non-nil Filter must NOT see the private row even
// if the Filter accepts every change (auth whitelist keys only on table name).
func TestRouteTxSchemaScoped_FilterPath(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("public", "users", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x500), 5,
		mkChange(wal.OpInsert, "private", "users", "99"),
		mkChange(wal.OpInsert, "public", "users", "42"),
	)
	b.routeTx(tx)

	ev := drainOne(t, sub, 200*time.Millisecond)
	if got, want := len(ev.Tx.Changes), 1; got != want {
		t.Fatalf("ev.Tx.Changes length: got %d; want %d (cross-schema row must be stripped)", got, want)
	}
	if ev.Tx.Changes[0].Schema != "public" || ev.Tx.Changes[0].PK != "42" {
		t.Errorf("delivered change: got %+v; want public.users:42", ev.Tx.Changes[0])
	}
}

// Wildcard subscribers are authorized for every row of the table, so a
// multi-root tx is delivered whole.
func TestBroadcaster_MultiRoot_WildcardDelivers(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	sub := mkWildcardSub("public", "todo_lists", 0, 8)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x4010), 401,
		mkChange(wal.OpInsert, "public", "todo_lists", "1"),
		mkChange(wal.OpInsert, "public", "todo_lists", "2"),
	)
	b.routeTx(tx)

	ev := drainOne(t, sub, 200*time.Millisecond)
	if got := len(ev.Tx.Changes); got != 2 {
		t.Fatalf("delivered changes: got %d; want 2", got)
	}
	if n := strings.Count(logs.String(), "multi_root"); n != 0 {
		t.Errorf("multi_root log lines: got %d; want 0", n)
	}
}

func TestBroadcaster_MultiRoot_WildcardBulkOverCapDropsTooLarge(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(2)
	sub := mkWildcardSub("public", "todo_lists", 0, 8)
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x4011), 402,
		mkChange(wal.OpInsert, "public", "todo_lists", "1"),
		mkChange(wal.OpInsert, "public", "todo_lists", "2"),
		mkChange(wal.OpInsert, "public", "todo_lists", "3"),
	)
	b.routeTx(tx)

	expectNoFrame(t, sub, 100*time.Millisecond)
	if got := sub.Reason(); got != "tx_too_large" {
		t.Fatalf("Reason: got %q; want tx_too_large", got)
	}
}

// TestBroadcaster_MultiRoot_SamePKMultipleChangesAllowed:
// Multiple changes for the SAME anchor PK in one tx (e.g., INSERT then UPDATE
// of users:42, or any "bump updated_at" pattern) is normal — the guard counts
// distinct PKs, not changes.
func TestBroadcaster_MultiRoot_SamePKMultipleChangesAllowed(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	sub := mkExactSub("public", "todo_lists", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x4020), 402,
		mkChange(wal.OpInsert, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
	)
	b.routeTx(tx)

	ev := drainOne(t, sub, 200*time.Millisecond)
	if got, want := len(ev.MatchedIndices), 3; got != want {
		t.Errorf("MatchedIndices length: got %d; want %d", got, want)
	}
	if n := strings.Count(logs.String(), "multi_root"); n != 0 {
		t.Errorf("multi_root log lines: got %d; want 0 (same PK is not multi-root)", n)
	}
}

// TestBroadcaster_MultiRoot_ChildOfOtherTableNotGuarded:
// The multi_root guard counts distinct PKs of the SUBSCRIBER's anchor table
// only. It does NOT inspect FK relationships between tables — a tx that
// touches todo_lists:42 + tasks(todo_list_id=99) is delivered. Closing this
// cross-table leak requires writer-side discipline (one root per tx,
// including its children), documented in README.
func TestBroadcaster_MultiRoot_ChildOfOtherTableNotGuarded(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	sub := mkExactSub("public", "todo_lists", "42", 0, 4)
	recordedFor(t, sub).useEncoder(b.enc.(*stubEncoder))
	b.Register(sub)

	tx := mkTx(pglogrepl.LSN(0x4030), 403,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpInsert, "public", "tasks", "777"),
	)
	b.routeTx(tx)

	ev := drainOne(t, sub, 200*time.Millisecond)
	if got, want := len(ev.MatchedIndices), 2; got != want {
		t.Errorf("MatchedIndices length: got %d; want %d (child-of-other-root leak is writer-side discipline, not broker-enforced)", got, want)
	}
	if n := strings.Count(logs.String(), "multi_root"); n != 0 {
		t.Errorf("multi_root log lines: got %d; want 0 (guard scoped to anchor table)", n)
	}
}

// TestBroadcaster_MultiRoot_OneWarningPerSubscriber:
// Each eligible subscriber gets its own multi_root drop, logged per
// (tx, subscriber) pair, not per tx.
func TestBroadcaster_MultiRoot_OneWarningPerSubscriber(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	a := mkExactSub("public", "todo_lists", "42", 0, 4)
	c := mkExactSub("public", "todo_lists", "99", 0, 4)
	b.Register(a)
	b.Register(c)

	tx := mkTx(pglogrepl.LSN(0x4040), 404,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "99"),
	)
	b.routeTx(tx)

	for _, sub := range []*Subscriber{a, c} {
		expectNoFrame(t, sub, 50*time.Millisecond)
		if got := sub.Reason(); got != "multi_root" {
			t.Errorf("Reason = %q; want multi_root", got)
		}
	}

	if n := strings.Count(logs.String(), "multi_root"); n != 2 {
		t.Errorf("multi_root log lines: got %d; want 2 (one per matched subscriber)", n)
	}
}

// A dropped sub stays indexed until its stream deregisters; routing must skip it
// instead of counting/logging slow_consumer for every tx.
func TestBroadcaster_DroppedSubscriber_Skipped(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	sub := mkWildcardSub("public", "todo_lists", 0, 1)
	b.Register(sub)
	sub.Drop("auth_revoked")

	for i := range 3 {
		b.routeTx(mkTx(pglogrepl.LSN(0x2000+i), uint32(200+i),
			mkChange(wal.OpUpdate, "public", "todo_lists", "42")))
	}

	expectNoFrame(t, sub, 20*time.Millisecond)
	if n := strings.Count(logs.String(), "slow_consumer"); n != 0 {
		t.Errorf("slow_consumer log lines: got %d; want 0", n)
	}
}

// A grant names tables without their schema, so equal grants in two schemas
// must not share a frame.
func TestRouteTx_SchemasDoNotShareFrame(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	subs := map[string]*Subscriber{}
	for _, schema := range []string{"public", "private"} {
		subs[schema] = mkWildcardSub(schema, "users", 0, 4)
		recordedFor(t, subs[schema]).useEncoder(b.enc.(*stubEncoder))
		b.Register(subs[schema])
	}
	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1,
		mkChange(wal.OpInsert, "private", "users", "1"),
		mkChange(wal.OpInsert, "public", "users", "2"),
	))
	for schema, sub := range subs {
		if ev := drainOne(t, sub, 200*time.Millisecond); len(ev.Tx.Changes) != 1 || ev.Tx.Changes[0].Schema != schema {
			t.Errorf("%s: got %+v; want its own row only", schema, ev.Tx.Changes)
		}
	}
}

// Equal grants cost one filter pass and one encoding, whatever the channels;
// a frame nobody receives is not encoded.
func TestRouteTx_EqualGrantsShareFrame(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	filtered := 0
	add := func(sub *Subscriber, grantKey string) *Subscriber {
		sub.Activate(testGrant{grantKey, func(c wal.Change) (wal.Change, bool) { filtered++; return c, false }})
		b.Register(sub)
		return sub
	}
	receivers := []*Subscriber{
		add(mkWildcardSub("public", "users", 0, 4), "a"),
		add(mkWildcardSub("public", "users", 0, 4), "a"),
		add(mkExactSub("public", "users", "42", 0, 4), "a"),
		add(mkWildcardSub("public", "users", 0, 4), "b"),
	}
	hidden := mkWildcardSub("public", "users", 0, 4)
	hidden.Activate(testGrant{"c", func(wal.Change) (wal.Change, bool) { return wal.Change{}, true }})
	b.Register(hidden)

	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpUpdate, "public", "users", "42")))

	for _, sub := range receivers {
		drainOne(t, sub, 200*time.Millisecond)
	}
	expectNoFrame(t, hidden, 10*time.Millisecond)
	if calls := b.enc.(*stubEncoder).calls; filtered != 2 || calls != 2 {
		t.Errorf("two grants cost %d filter passes and %d encodings; want 2 and 2", filtered, calls)
	}

	// The next transaction starts afresh.
	b.routeTx(mkTx(pglogrepl.LSN(0x200), 2, mkChange(wal.OpUpdate, "public", "users", "42")))
	if ev := drainOne(t, receivers[0], 200*time.Millisecond); ev.Tx.ID != 2 {
		t.Errorf("second transaction: got frame of tx %d; want 2", ev.Tx.ID)
	}
}

// A frame over the payload cap closes every stream it was meant for, not only
// the one that had it encoded.
func TestRouteTx_SharedOverflowDropsAll(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	enc := b.enc.(*stubEncoder)
	enc.overflow = true
	subs := []*Subscriber{mkWildcardSub("public", "users", 0, 4), mkWildcardSub("public", "users", 0, 4)}
	for _, sub := range subs {
		b.Register(sub)
	}

	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpUpdate, "public", "users", "42")))

	for _, sub := range subs {
		if got := sub.Reason(); got != "tx_too_large" {
			t.Errorf("Reason = %q; want tx_too_large", got)
		}
		if n := len(recordedFor(t, sub).frames); n != 0 {
			t.Errorf("got %d frames; want none", n)
		}
	}
	if enc.calls != 1 {
		t.Errorf("encoded %d times; want once", enc.calls)
	}
}

// Subscribers share a frame, not its fate.
func TestRouteTx_SharedFrameSeparateOutcomes(t *testing.T) {
	t.Parallel()
	const commit = pglogrepl.LSN(0x100)
	for range 20 { // subscribers are served in random order
		b, _ := mkBroadcaster(10000)
		healthy := mkWildcardSub("public", "users", 0, 4)
		late := mkWildcardSub("public", "users", commit, 4)
		full := mkWildcardSub("public", "users", 0, 1)
		full.Send([]byte("queued"))
		for _, sub := range []*Subscriber{healthy, late, full} {
			b.Register(sub)
		}

		b.routeTx(mkTx(commit, 1, mkChange(wal.OpUpdate, "public", "users", "42")))

		for _, want := range []struct {
			name   string
			sub    *Subscriber
			frames int
			reason string
		}{
			{"healthy", healthy, 1, ""},
			{"late", late, 0, ""},
			{"full", full, 1, "slow_consumer"}, // the frame that filled it
		} {
			if n, reason := len(recordedFor(t, want.sub).frames), want.sub.Reason(); n != want.frames || reason != want.reason {
				t.Fatalf("%s: %d frames, reason %q; want %d, %q", want.name, n, reason, want.frames, want.reason)
			}
		}
	}
}

type encodeFunc func(Event) ([]byte, bool)

func (f encodeFunc) Encode(ev Event) ([]byte, bool) { return f(ev) }

// Each grant is filtered, encoded and sent before the next one is touched:
// a large transaction must not be in memory once per grant.
func TestRouteTx_OneGrantAtATime(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	var order []string // the grant of every filter, encode and send call
	b.enc = encodeFunc(func(ev Event) ([]byte, bool) {
		order = append(order, ev.Tx.Changes[1].Table)
		return []byte("frame"), false
	})
	changes := []wal.Change{mkChange(wal.OpUpdate, "public", "users", "42"), mkChange(wal.OpInsert, "public", "audits", "1")}
	grants := []string{"a", "b", "c", "d"}
	for _, grant := range grants {
		changes = append(changes, mkChange(wal.OpInsert, "public", grant, "1")) // tells the encoder whose frame it is
		filter := func(c wal.Change) (wal.Change, bool) {
			order = append(order, grant)
			return c, c.Table != "users" && c.Table != grant
		}
		// Streams of the hidden table have the changes filtered, but get no frame.
		for _, table := range []string{"audits", "audits", "users", "users"} {
			sub := NewSubscriber(SubscriberConfig{Kind: KindWildcard, Schema: "public", Table: table})
			sub.WireSendFunc(func([]byte) bool { order = append(order, grant); return true })
			sub.Activate(testGrant{grant, filter})
			b.Register(sub)
		}
	}

	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, changes...))

	calls := len(order)
	if want := len(grants) * (len(changes) + 1 + 2); calls != want {
		t.Errorf("%d filter, encode and send calls; want %d", calls, want)
	}
	if runs := slices.Compact(order); len(runs) != len(grants) {
		t.Errorf("grants were served in turns %v; want each one once", runs)
	}
}

// A stream that ends while its grant is being filtered is not a slow consumer.
func TestRouteTx_DroppedWhileFiltering(t *testing.T) {
	t.Parallel()
	b, logs := mkBroadcasterLog(10000)
	sub := NewSubscriber(SubscriberConfig{Kind: KindWildcard, Schema: "public", Table: "users"})
	sends := 0
	sub.WireSendFunc(func([]byte) bool { sends++; return false })
	sub.Activate(testGrant{"a", func(c wal.Change) (wal.Change, bool) { sub.Drop("auth_revoked"); return c, false }})
	b.Register(sub)

	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpUpdate, "public", "users", "42")))

	if sends != 0 || strings.Contains(logs.String(), "slow_consumer") {
		t.Errorf("%d sends to a dropped stream, log %q; want none", sends, logs)
	}
}
