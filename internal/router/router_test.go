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

// stubEncoder's frame is the transaction itself, for drainOne to read back.
type stubEncoder struct {
	tooLarge bool
	calls    int
}

func (e *stubEncoder) Encode(tx wal.Tx) (frame []byte, tooLarge bool) {
	e.calls++
	if e.tooLarge {
		return nil, true
	}
	frame, _ = json.Marshal(tx)
	return frame, false
}

// testSub keeps the frames it was sent, at most limit if that is set.
type testSub struct {
	*Subscriber
	frames [][]byte
	limit  int
}

func mkSub(cfg SubscriberConfig) *testSub {
	s := &testSub{}
	cfg.Send = func(frame []byte) bool {
		if s.limit > 0 && len(s.frames) == s.limit {
			return false
		}
		s.frames = append(s.frames, frame)
		return true
	}
	s.Subscriber = NewSubscriber(cfg)
	s.Activate(testGrant{"all", allowAll})
	return s
}

func mkExactSub(table, pk string) *testSub {
	return mkSub(SubscriberConfig{Kind: KindExact, Schema: "public", Table: table, PK: pk})
}

func mkWildcardSub(table string) *testSub {
	return mkSub(SubscriberConfig{Kind: KindWildcard, Schema: "public", Table: table})
}

func mkChange(op wal.Op, schema, table, pk string) wal.Change {
	c := wal.Change{
		Schema: schema,
		Table:  table,
		Op:     op,
		PK:     pk,
		PKCol:  "id",
	}
	if op != wal.OpDelete {
		c.Data = map[string]any{"id": pk}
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

// allowAll is a filter that admits every change unchanged.
func allowAll(c wal.Change) (wal.Change, bool) { return c, false }

type testGrant struct {
	key    string
	filter func(wal.Change) (wal.Change, bool)
}

func (g testGrant) Key() string                            { return g.key }
func (g testGrant) Filter(c wal.Change) (wal.Change, bool) { return g.filter(c) }

func mkBroadcaster(maxChanges int) (*Broadcaster, *metrics.Registry) {
	m := metrics.New()
	b := New(Config{MaxChangesPerTx: maxChanges}, Deps{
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

// mkBroadcasterLog is mkBroadcaster with warnings captured.
func mkBroadcasterLog(maxChanges int) (*Broadcaster, *bytes.Buffer) {
	b, _ := mkBroadcaster(maxChanges)
	var buf bytes.Buffer
	b.log = zerolog.New(&buf)
	return b, &buf
}

// drainOne returns the transaction of the subscriber's next frame.
func drainOne(t *testing.T, sub *testSub) wal.Tx {
	t.Helper()
	if len(sub.frames) == 0 {
		t.Fatal("no frame")
	}
	var tx wal.Tx
	if err := json.Unmarshal(sub.frames[0], &tx); err != nil {
		t.Fatalf("frame %q: %v", sub.frames[0], err)
	}
	sub.frames = sub.frames[1:]
	return tx
}

func expectChanges(t *testing.T, got wal.Tx, want ...wal.Change) {
	t.Helper()
	if !reflect.DeepEqual(got.Changes, want) {
		t.Errorf("delivered changes: got %+v; want %+v", got.Changes, want)
	}
}

func expectNoFrame(t *testing.T, sub *testSub) {
	t.Helper()
	if n := len(sub.frames); n != 0 {
		t.Errorf("%d unexpected frames", n)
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

func TestBroadcaster_ExactFanOut_MultipleSubscribersSameRow(t *testing.T) {
	t.Parallel()

	b, reg := mkBroadcaster(10000)
	a := mkExactSub("users", "42")
	c := mkExactSub("users", "42")
	b.Register(a.Subscriber)
	b.Register(c.Subscriber)

	if got, want := len(b.exact.Snapshot()), 2; got != want {
		t.Fatalf("subscribers indexed after two exact subscribers: got %d; want %d", got, want)
	}
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 2 {
		t.Fatalf("subscribers_active{type=exact} after two Registers: got %v; want 2", v)
	}

	insert := mkChange(wal.OpInsert, "public", "users", "42")
	b.routeTx(mkTx(pglogrepl.LSN(0x110), 11, insert))

	for _, sub := range []*testSub{a, c} {
		got := drainOne(t, sub)
		expectChanges(t, got, insert)
		if got.CommitLSN != 0x110 {
			t.Errorf("CommitLSN = %s; want 0/110", got.CommitLSN)
		}
	}

	b.Deregister(a.Subscriber)
	if got, want := len(b.exact.Snapshot()), 1; got != want {
		t.Fatalf("subscribers indexed after deregistering one exact subscriber: got %d; want %d", got, want)
	}
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 1 {
		t.Fatalf("subscribers_active{type=exact} after one Deregister: got %v; want 1", v)
	}

	update := mkChange(wal.OpUpdate, "public", "users", "42")
	b.routeTx(mkTx(pglogrepl.LSN(0x120), 12, update))

	expectNoFrame(t, a)
	expectChanges(t, drainOne(t, c), update)

	b.Deregister(c.Subscriber)
	if got, want := len(b.exact.Snapshot()), 0; got != want {
		t.Errorf("subscribers indexed after deregistering both exact subscribers: got %d; want %d", got, want)
	}
	if v := gatherGauge(t, reg, "walera_subscribers_active", "type", "exact"); v != 0 {
		t.Errorf("subscribers_active{type=exact} after both Deregisters: got %v; want 0", v)
	}
}

func TestBroadcaster_WildcardFanOut_MultiChange(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkWildcardSub("users")
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x200), 2,
		mkChange(wal.OpInsert, "public", "users", "1"),
		mkChange(wal.OpUpdate, "public", "users", "1"),
		mkChange(wal.OpInsert, "public", "orders", "999"),
	)
	b.routeTx(tx)

	// One users change makes the subscriber eligible for the whole tx,
	// orders:999 included.
	expectChanges(t, drainOne(t, sub), tx.Changes...)
	expectNoFrame(t, sub)
}

func TestBroadcaster_ExactAndWildcardSameTx_SingleEventPerSub(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	exact := mkExactSub("users", "42")
	wild := mkWildcardSub("users")
	b.Register(exact.Subscriber)
	b.Register(wild.Subscriber)

	// Tx touches a single anchor PK ("42") with three changes — multi_root guard
	// does not fire, both subscribers receive one event with all three changes.
	// (Multi-PK same-table txs are covered by TestBroadcaster_MultiRoot_*.)
	tx := mkTx(pglogrepl.LSN(0x300), 3,
		mkChange(wal.OpInsert, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
	)
	b.routeTx(tx)

	expectChanges(t, drainOne(t, exact), tx.Changes...)
	expectChanges(t, drainOne(t, wild), tx.Changes...)

	expectNoFrame(t, exact)
	expectNoFrame(t, wild)
}

func TestBroadcaster_TxTooLarge_ExactCap(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(3)
	sub := mkExactSub("users", "42")
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x400), 4,
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
		mkChange(wal.OpUpdate, "public", "users", "42"),
	)
	b.routeTx(tx)

	if got, want := sub.Reason(), "tx_too_large"; got != want {
		t.Errorf("Reason: got %q; want %q", got, want)
	}

	expectNoFrame(t, sub)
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

func TestRouteTxFilterPartialKept(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := mkWildcardSub("users")

	sub.filter = func(c wal.Change) (wal.Change, bool) {
		c2 := c
		if c.Data != nil {
			c2.Data = map[string]any{"id": c.Data["id"]}
		}
		return c2, false
	}
	b.Register(sub.Subscriber)

	insert := mkChange(wal.OpInsert, "public", "users", "1")
	update := mkChange(wal.OpUpdate, "public", "users", "1")
	full := mkChange(wal.OpUpdate, "public", "users", "1")
	full.Data["secret"] = "x"
	tx := mkTx(pglogrepl.LSN(0x200), 2, insert, full)
	b.routeTx(tx)

	expectChanges(t, drainOne(t, sub), insert, update)
	// Other grants still need the original.
	if tx.Changes[1].Data["secret"] != "x" {
		t.Error("filtering changed the transaction it was given")
	}
}

func TestRouteTx_PendingStoresNothing(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := NewSubscriber(SubscriberConfig{
		Kind: KindExact, Schema: "public", Table: "users", PK: "42",
		Send: func([]byte) bool { t.Error("frame sent before the grant"); return true },
	})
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

// TestBroadcaster_CoTxRequiresSurvivingAnchor:
// A raw channel match is not enough to authorize transaction-scoped fan-out.
// If the subscriber's Filter drops the exact anchor change, co-transactional
// changes that would otherwise pass the Filter must not be delivered.
func TestBroadcaster_CoTxRequiresSurvivingAnchor(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("todo_lists", "42")
	sub.filter = func(c wal.Change) (wal.Change, bool) {
		if c.Table == "todo_lists" {
			return wal.Change{}, true
		}
		return c, false
	}
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x1011), 111,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpInsert, "public", "tasks", "99"),
	)
	b.routeTx(tx)

	expectNoFrame(t, sub)
	if got := sub.Reason(); got != "" {
		t.Errorf("Reason = %q; want the subscriber alive", got)
	}
}

// TestBroadcaster_NonMatchingTxNoDelivery:
// Subscriber to todo_lists:42; tx touches only tasks table.
// No event must be sent.
func TestBroadcaster_NonMatchingTxNoDelivery(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("todo_lists", "42")
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x1030), 103,
		mkChange(wal.OpInsert, "public", "tasks", "1"),
		mkChange(wal.OpInsert, "public", "tasks", "2"),
	)
	b.routeTx(tx)

	// No event must be delivered.
	expectNoFrame(t, sub)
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
	sub := mkExactSub("todo_lists", "42")

	// Filter only admits todo_lists changes; drops everything else.
	sub.filter = func(c wal.Change) (wal.Change, bool) {
		if c.Table == "todo_lists" {
			return c, false // admit
		}
		return c, true // drop non-todo_lists
	}
	b.Register(sub.Subscriber)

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
	got := drainOne(t, sub)
	if sub.Reason() != "" {
		t.Errorf("subscriber was unexpectedly dropped: reason=%q", sub.Reason())
	}
	expectChanges(t, got, tx.Changes[0], tx.Changes[4])
}

// Subscribers read the frame they share while the router goes on.
func TestBroadcaster_FanOutRaceStress(t *testing.T) {
	t.Parallel()
	const nSubscribers, nChanges, nTxs = 50, 20, 10
	b, _ := mkBroadcaster(10000)
	var readers sync.WaitGroup
	var queues []chan []byte
	for range nSubscribers {
		queue := make(chan []byte, nTxs)
		queues = append(queues, queue)
		sub := NewSubscriber(SubscriberConfig{
			Kind: KindWildcard, Schema: "public", Table: "todo_lists",
			Send: func(frame []byte) bool { queue <- frame; return true },
		})
		sub.Activate(testGrant{"all", allowAll})
		b.Register(sub)
		readers.Go(func() {
			for i := range nTxs {
				var tx wal.Tx
				if err := json.Unmarshal(<-queue, &tx); err != nil || int(tx.ID) != i || len(tx.Changes) != nChanges {
					t.Errorf("frame %d: transaction %d with %d changes, %v", i, tx.ID, len(tx.Changes), err)
				}
			}
		})
	}

	txCh := make(chan wal.Tx)
	done, _ := runIngest(b, context.Background(), txCh)
	for i := range nTxs {
		changes := slices.Repeat([]wal.Change{mkChange(wal.OpUpdate, "public", "todo_lists", "42")}, nChanges)
		txCh <- mkTx(pglogrepl.LSN(0x2000+i), uint32(i), changes...)
	}
	close(txCh)
	<-done
	for _, queue := range queues {
		close(queue) // a missing frame must not hang its reader
	}
	readers.Wait()
}

// TestRouteTxSchemaScoped_FilterPath: when the publication contains a same-named
// table in another schema and a tx touches both, an exact subscriber on
// public.<table>:<pk> with a non-nil Filter must NOT see the private row even
// if the Filter accepts every change (auth whitelist keys only on table name).
func TestRouteTxSchemaScoped_FilterPath(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("users", "42")
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x500), 5,
		mkChange(wal.OpInsert, "private", "users", "99"),
		mkChange(wal.OpInsert, "public", "users", "42"),
	)
	b.routeTx(tx)

	expectChanges(t, drainOne(t, sub), tx.Changes[1])
}

// Wildcard subscribers are authorized for every row of the table, so a
// multi-root tx is delivered whole.
func TestBroadcaster_MultiRoot_WildcardDelivers(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	sub := mkWildcardSub("todo_lists")
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x4010), 401,
		mkChange(wal.OpInsert, "public", "todo_lists", "1"),
		mkChange(wal.OpInsert, "public", "todo_lists", "2"),
	)
	b.routeTx(tx)

	expectChanges(t, drainOne(t, sub), tx.Changes...)
	if n := strings.Count(logs.String(), `"reason":"multi_root"`); n != 0 {
		t.Errorf("multi_root log lines: got %d; want 0", n)
	}
}

func TestBroadcaster_MultiRoot_WildcardBulkOverCapDropsTooLarge(t *testing.T) {
	t.Parallel()

	b, _ := mkBroadcaster(2)
	sub := mkWildcardSub("todo_lists")
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x4011), 402,
		mkChange(wal.OpInsert, "public", "todo_lists", "1"),
		mkChange(wal.OpInsert, "public", "todo_lists", "2"),
		mkChange(wal.OpInsert, "public", "todo_lists", "3"),
	)
	b.routeTx(tx)

	expectNoFrame(t, sub)
	if got := sub.Reason(); got != "tx_too_large" {
		t.Fatalf("Reason: got %q; want tx_too_large", got)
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
	sub := mkExactSub("todo_lists", "42")
	b.Register(sub.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x4030), 403,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpInsert, "public", "tasks", "777"),
	)
	b.routeTx(tx)

	expectChanges(t, drainOne(t, sub), tx.Changes...)
	if n := strings.Count(logs.String(), `"reason":"multi_root"`); n != 0 {
		t.Errorf("multi_root log lines: got %d; want 0 (guard scoped to anchor table)", n)
	}
}

// TestBroadcaster_MultiRoot_OneWarningPerSubscriber:
// Each eligible subscriber gets its own multi_root drop, logged per
// (tx, subscriber) pair, not per tx.
func TestBroadcaster_MultiRoot_OneWarningPerSubscriber(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	a := mkExactSub("todo_lists", "42")
	c := mkExactSub("todo_lists", "99")
	b.Register(a.Subscriber)
	b.Register(c.Subscriber)

	tx := mkTx(pglogrepl.LSN(0x4040), 404,
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
		mkChange(wal.OpUpdate, "public", "todo_lists", "99"),
	)
	b.routeTx(tx)

	for _, sub := range []*testSub{a, c} {
		expectNoFrame(t, sub)
		if got := sub.Reason(); got != "multi_root" {
			t.Errorf("Reason = %q; want multi_root", got)
		}
		if n := strings.Count(logs.String(), sub.ID); n != 2 { // registered, dropped
			t.Errorf("subscriber %q is in the log %d times; want 2", sub.ID, n)
		}
	}

	if n := strings.Count(logs.String(), `"reason":"multi_root"`); n != 2 {
		t.Errorf("multi_root log lines: got %d; want 2 (one per matched subscriber)", n)
	}
}

// An empty text primary key is a root like any other.
func TestBroadcaster_MultiRoot_EmptyPKFirst(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := mkExactSub("todo_lists", "42")
	b.Register(sub.Subscriber)

	b.routeTx(mkTx(pglogrepl.LSN(0x4050), 405,
		mkChange(wal.OpUpdate, "public", "todo_lists", ""),
		mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
	))

	expectNoFrame(t, sub)
	if got := sub.Reason(); got != "multi_root" {
		t.Errorf("Reason = %q; want multi_root", got)
	}
}

// A dropped sub stays indexed until its stream deregisters; routing must skip it
// instead of logging multi_root for every such tx.
func TestBroadcaster_DroppedSubscriber_Skipped(t *testing.T) {
	t.Parallel()

	b, logs := mkBroadcasterLog(10000)
	sub := mkExactSub("todo_lists", "42")
	b.Register(sub.Subscriber)
	sub.Drop("auth_revoked")

	for i := range 3 {
		b.routeTx(mkTx(pglogrepl.LSN(0x2000+i), uint32(200+i),
			mkChange(wal.OpUpdate, "public", "todo_lists", "42"),
			mkChange(wal.OpUpdate, "public", "todo_lists", "43")))
	}

	expectNoFrame(t, sub)
	if n := strings.Count(logs.String(), `"reason":"multi_root"`); n != 0 {
		t.Errorf("multi_root log lines: got %d; want 0", n)
	}
}

// A grant names tables without their schema, so equal grants in two schemas
// must not share a frame.
func TestRouteTx_SchemasDoNotShareFrame(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	subs := map[string]*testSub{}
	for _, schema := range []string{"public", "private"} {
		subs[schema] = mkSub(SubscriberConfig{Kind: KindWildcard, Schema: schema, Table: "users"})
		b.Register(subs[schema].Subscriber)
	}
	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1,
		mkChange(wal.OpInsert, "private", "users", "1"),
		mkChange(wal.OpInsert, "public", "users", "2"),
	))
	for schema, sub := range subs {
		if got := drainOne(t, sub).Changes; len(got) != 1 || got[0].Schema != schema {
			t.Errorf("%s: got %+v; want its own row only", schema, got)
		}
	}
}

// Equal grants cost one filter pass and one encoding, whatever the channels;
// a frame nobody receives is not encoded.
func TestRouteTx_EqualGrantsShareFrame(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	filtered := 0
	add := func(sub *testSub, grantKey string) *testSub {
		sub.Activate(testGrant{grantKey, func(c wal.Change) (wal.Change, bool) { filtered++; return c, false }})
		b.Register(sub.Subscriber)
		return sub
	}
	receivers := []*testSub{
		add(mkWildcardSub("users"), "a"),
		add(mkWildcardSub("users"), "a"),
		add(mkExactSub("users", "42"), "a"),
		add(mkWildcardSub("users"), "b"),
	}
	hidden := mkWildcardSub("users")
	hidden.Activate(testGrant{"c", func(wal.Change) (wal.Change, bool) { return wal.Change{}, true }})
	b.Register(hidden.Subscriber)

	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpUpdate, "public", "users", "42")))

	for _, sub := range receivers {
		drainOne(t, sub)
	}
	expectNoFrame(t, hidden)
	if calls := b.enc.(*stubEncoder).calls; filtered != 2 || calls != 2 {
		t.Errorf("two grants cost %d filter passes and %d encodings; want 2 and 2", filtered, calls)
	}
}

// A frame over the payload cap closes every stream it was meant for, not only
// the one that had it encoded.
func TestRouteTx_SharedOverflowDropsAll(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	enc := b.enc.(*stubEncoder)
	enc.tooLarge = true
	subs := []*testSub{mkWildcardSub("users"), mkWildcardSub("users")}
	for _, sub := range subs {
		b.Register(sub.Subscriber)
	}

	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpUpdate, "public", "users", "42")))

	for _, sub := range subs {
		if got := sub.Reason(); got != "tx_too_large" {
			t.Errorf("Reason = %q; want tx_too_large", got)
		}
		expectNoFrame(t, sub)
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
		healthy := mkWildcardSub("users")
		late := mkSub(SubscriberConfig{Kind: KindWildcard, Schema: "public", Table: "users", StartLSN: commit})
		full := mkWildcardSub("users")
		full.limit = 1
		full.Send([]byte("queued"))
		for _, sub := range []*testSub{healthy, late, full} {
			b.Register(sub.Subscriber)
		}

		b.routeTx(mkTx(commit, 1, mkChange(wal.OpUpdate, "public", "users", "42")))
		if n := len(late.frames); n != 0 {
			t.Fatalf("late: %d frames at its start position; want 0", n)
		}
		b.routeTx(mkTx(commit+1, 2, mkChange(wal.OpUpdate, "public", "users", "42")))

		for _, want := range []struct {
			name   string
			sub    *testSub
			frames int
			reason string
		}{
			{"healthy", healthy, 2, ""},
			{"late", late, 1, ""},
			{"full", full, 1, "slow_consumer"}, // the frame that filled it
		} {
			if n, reason := len(want.sub.frames), want.sub.Reason(); n != want.frames || reason != want.reason {
				t.Fatalf("%s: %d frames, reason %q; want %d, %q", want.name, n, reason, want.frames, want.reason)
			}
		}
	}
}

type encodeFunc func(wal.Tx) ([]byte, bool)

func (f encodeFunc) Encode(tx wal.Tx) (frame []byte, tooLarge bool) { return f(tx) }

// Each grant is filtered, encoded and sent before the next one is touched:
// a large transaction must not be in memory once per grant.
func TestRouteTx_OneGrantAtATime(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	var order []string // the grant of every filter, encode and send call
	b.enc = encodeFunc(func(tx wal.Tx) ([]byte, bool) {
		order = append(order, tx.Changes[1].Table)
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
			sub := NewSubscriber(SubscriberConfig{
				Kind: KindWildcard, Schema: "public", Table: table,
				Send: func([]byte) bool { order = append(order, grant); return true },
			})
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

// A stream that ends while its grant is being filtered gets no frame.
func TestRouteTx_DroppedWhileFiltering(t *testing.T) {
	t.Parallel()
	b, _ := mkBroadcaster(10000)
	sub := mkWildcardSub("users")
	sub.Activate(testGrant{"a", func(c wal.Change) (wal.Change, bool) { sub.Drop("auth_revoked"); return c, false }})
	b.Register(sub.Subscriber)

	b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, mkChange(wal.OpUpdate, "public", "users", "42")))

	expectNoFrame(t, sub)
}

func TestRouteTx_UndecodedChange(t *testing.T) {
	t.Parallel()
	undecoded := func(table, pk string) wal.Change {
		return wal.Change{Schema: "public", Table: table, Op: wal.OpUpdate, PK: pk, PKCol: "id", Undecoded: true}
	}
	own, item := mkChange(wal.OpUpdate, "public", "orders", "1"), mkChange(wal.OpInsert, "public", "items", "9")
	hideItems := func(c wal.Change) (wal.Change, bool) { return c, c.Table == "items" }
	for _, tc := range []struct {
		name    string
		filter  func(wal.Change) (wal.Change, bool)
		changes []wal.Change
		reason  string
		frames  int
	}{
		{"a second root", allowAll, []wal.Change{own, undecoded("orders", "2"), item}, "multi_root", 0},
		{"its own row", allowAll, []wal.Change{undecoded("orders", "1")}, "replication_gap", 0},
		{"a child", allowAll, []wal.Change{own, undecoded("items", "9")}, "replication_gap", 0},
		{"a hidden table", hideItems, []wal.Change{own, undecoded("items", "9")}, "", 1},
		{"another row", allowAll, []wal.Change{undecoded("orders", "2")}, "", 0},
		{"past the cap", allowAll, []wal.Change{own, item, item, item, undecoded("items", "9")}, "replication_gap", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b, _ := mkBroadcaster(3)
			sub := mkExactSub("orders", "1")
			sub.Activate(testGrant{tc.name, tc.filter})
			b.Register(sub.Subscriber)
			b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, tc.changes...))
			if got := sub.Reason(); got != tc.reason || len(sub.frames) != tc.frames {
				t.Errorf("reason %q, %d frames; want %q, %d", got, len(sub.frames), tc.reason, tc.frames)
			}
		})
	}
}

// Filtering the rest of a transaction that no stream can take would hold up all others.
func TestRouteTx_TooLargeStopsFiltering(t *testing.T) {
	t.Parallel()
	changes := []wal.Change{mkChange(wal.OpUpdate, "public", "orders", "1")}
	for range 100 {
		changes = append(changes, mkChange(wal.OpInsert, "public", "items", "9"))
	}
	for _, tc := range []struct {
		name      string
		sub       *testSub
		wantCalls int
		reason    string
	}{
		{"its row came first", mkExactSub("orders", "1"), 4, "tx_too_large"},
		// Hidden orders: no frame was due, so the stream stays, however large the rest is.
		{"its row is hidden", mkExactSub("orders", "1"), len(changes), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b, _ := mkBroadcaster(3)
			calls := 0
			tc.sub.Activate(testGrant{"a", func(c wal.Change) (wal.Change, bool) {
				calls++
				return c, tc.reason == "" && c.Table == "orders"
			}})
			b.Register(tc.sub.Subscriber)
			b.routeTx(mkTx(pglogrepl.LSN(0x100), 1, changes...))
			if got := tc.sub.Reason(); got != tc.reason || calls != tc.wantCalls || len(tc.sub.frames) != 0 {
				t.Errorf("reason %q after %d filter calls, %d frames; want %q after %d, none", got, calls, len(tc.sub.frames), tc.reason, tc.wantCalls)
			}
		})
	}
}
