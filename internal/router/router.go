package router

import (
	"context"
	"slices"
	"sync/atomic"

	"github.com/jackc/pglogrepl"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/wal"
)

type encoderIface interface {
	Encode(Event) ([]byte, bool)
}

type Broadcaster struct {
	cfg      Config
	log      zerolog.Logger
	metrics  *metrics.Registry
	enc      encoderIface
	exact    *index
	wildcard *wildcardIndex
	closed   atomic.Bool
}

type Deps struct {
	Logger zerolog.Logger

	Metrics *metrics.Registry

	Encoder encoderIface
}

func validateDeps(d Deps) {
	if d.Metrics == nil {
		panic("router.New: Deps.Metrics is required")
	}
	if d.Encoder == nil {
		panic("router.New: Deps.Encoder is required")
	}
}

func New(cfg Config, deps Deps) *Broadcaster {
	validateDeps(deps)
	return &Broadcaster{
		cfg:      cfg,
		log:      deps.Logger,
		metrics:  deps.Metrics,
		enc:      deps.Encoder,
		exact:    newIndex(),
		wildcard: newWildcardIndex(),
	}
}

func (b *Broadcaster) Register(sub *Subscriber) {
	// Add before checking closed: either Shutdown's snapshot sees sub or we see closed.
	defer func() {
		if b.closed.Load() {
			sub.Drop("shutdown")
		}
	}()
	key := subChannelKey(sub)
	switch sub.Kind() {
	case KindExact:
		b.exact.Add(key, sub)
	case KindWildcard:
		b.wildcard.Add(key, sub)
	}
	b.metrics.SubscribersActive(sub.KindString()).Inc()
	b.log.Debug().
		Str("subscriber_id", sub.ID()).
		Str("kind", sub.KindString()).
		Str("channel", key).
		Str("start_lsn", sub.StartLSN().String()).
		Msg("subscriber registered")
}

func (b *Broadcaster) Deregister(sub *Subscriber) {
	reason := sub.Reason()
	key := subChannelKey(sub)
	switch sub.Kind() {
	case KindExact:
		b.exact.Remove(key, sub)
	case KindWildcard:
		b.wildcard.Remove(key, sub)
	}
	b.metrics.SubscribersActive(sub.KindString()).Dec()
	b.log.Debug().
		Str("subscriber_id", sub.ID()).
		Str("kind", sub.KindString()).
		Str("channel", key).
		Str("reason", reason).
		Msg("subscriber deregistered")
}

func (b *Broadcaster) Ingest(ctx context.Context, txCh <-chan wal.Tx) error {
	for {
		select {
		case tx, ok := <-txCh:
			if !ok {
				return nil
			}
			b.routeTx(tx)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (b *Broadcaster) routeTx(tx wal.Tx) {
	eligible := make(map[*Subscriber]struct{}, 8)
	b.mergeMatches(tx, eligible)

	if len(eligible) == 0 {
		return
	}

	frames := make(map[frameKey]*txFrame, 1)
	for sub := range eligible {
		b.dispatchEvent(tx, sub, frames)
	}
}

func (b *Broadcaster) matchExact(key string) []*Subscriber {
	return b.exact.Lookup(key)
}

func (b *Broadcaster) matchWildcard(key string) []*Subscriber {
	return b.wildcard.Lookup(key)
}

// mergeMatches builds the per-tx eligibility set: a subscriber becomes eligible
// once any change in the tx matches its exact or wildcard key. The set shape
// inherently deduplicates multiple matches.
func (b *Broadcaster) mergeMatches(tx wal.Tx, eligible map[*Subscriber]struct{}) {
	for _, ch := range tx.Changes {
		for _, sub := range b.matchExact(ch.Key()) {
			eligible[sub] = struct{}{}
		}
		for _, sub := range b.matchWildcard(ch.WildcardKey()) {
			eligible[sub] = struct{}{}
		}
	}
}

func subChannelKey(sub *Subscriber) string {
	key := sub.Schema() + "." + sub.Table()
	if sub.Kind() == KindExact {
		key += ":" + sub.PK()
	}
	return key
}

func matchesAnchor(sub *Subscriber, ch wal.Change) bool {
	if ch.Schema != sub.Schema() || ch.Table != sub.Table() {
		return false
	}
	switch sub.Kind() {
	case KindExact:
		return ch.PK == sub.PK()
	case KindWildcard:
		return true
	default:
		return false
	}
}

// frameKey names the subscribers for which a transaction filters down to the same frame.
type frameKey struct{ schema, grant string }

// txFrame is a transaction as one grant sees it, shared read-only by every
// subscriber with that grant.
type txFrame struct {
	rows     []int // surviving changes, as indices into the transaction
	changes  []wal.Change
	encoded  bool
	data     []byte
	overflow bool
}

func filterTx(tx wal.Tx, schema string, filter Filter) *txFrame {
	f := &txFrame{}
	for i, raw := range tx.Changes {
		if raw.Schema != schema {
			continue
		}
		if ch, drop := filter(raw); !drop {
			f.rows = append(f.rows, i)
			f.changes = append(f.changes, ch)
		}
	}
	return f
}

func (f *txFrame) hasAnchor(tx wal.Tx, sub *Subscriber) bool {
	return slices.ContainsFunc(f.rows, func(i int) bool { return matchesAnchor(sub, tx.Changes[i]) })
}

// encode runs once, and only for a frame that somebody receives.
func (f *txFrame) encode(tx wal.Tx, enc encoderIface) ([]byte, bool) {
	if !f.encoded {
		tx.Changes = f.changes
		indices := make([]int, len(f.changes))
		for i := range indices {
			indices[i] = i
		}
		f.data, f.overflow = enc.Encode(Event{Tx: tx, MatchedIndices: indices})
		f.encoded = true
	}
	return f.data, f.overflow
}

// dispatchEvent decides whether the subscriber gets the transaction, and sends
// the frame of its grant, which the first such subscriber builds.
// All Drop call sites must stay inside this function.
func (b *Broadcaster) dispatchEvent(tx wal.Tx, sub *Subscriber, frames map[frameKey]*txFrame) {
	if tx.CommitLSN <= sub.StartLSN() {
		return
	}
	// Dropped but not yet deregistered: skip, or a full queue floods slow_consumer.
	select {
	case <-sub.Done():
		return
	default:
	}

	if !sub.admit() {
		return
	}

	// Wildcard subscribers may see every row; the guard only stops an exact
	// subscriber from receiving another root's rows and children.
	if sub.Kind() == KindExact && hasMultipleAnchorRoots(tx, sub.Schema(), sub.Table()) {
		b.log.Warn().
			Str("subscriber_id", sub.ID()).
			Str("channel", subChannelKey(sub)).
			Str("commit_lsn", tx.CommitLSN.String()).
			Msg("subscriber dropped: multi_root (writer-side discipline violation)")
		sub.Drop("multi_root")
		return
	}

	key := frameKey{sub.Schema(), sub.grantKey}
	frame := frames[key]
	if frame == nil {
		frame = filterTx(tx, sub.Schema(), sub.filter)
		frames[key] = frame
	}
	if !frame.hasAnchor(tx, sub) {
		return // silent drop — no Drop()
	}
	// Cap is post-filter, not pre-filter: pre-filter would falsely drop
	// narrow-whitelist subscribers on large txs.
	if len(frame.changes) > b.cfg.MaxChangesPerTx {
		b.dropTxTooLarge(sub, tx.CommitLSN, "filtered_count", len(frame.changes), b.cfg.MaxChangesPerTx)
		return
	}

	data, overflow := frame.encode(tx, b.enc)
	if overflow {
		sub.Drop("tx_too_large")
		b.log.Warn().
			Str("subscriber_id", sub.ID()).
			Str("commit_lsn", tx.CommitLSN.String()).
			Int("matched_changes", len(frame.changes)).
			Msg("subscriber dropped: tx_too_large (payload cap)")
		return
	}

	if !sub.Send(data) {
		sub.Drop("slow_consumer")
		b.log.Warn().
			Str("subscriber_id", sub.ID()).
			Str("reason", "slow_consumer").
			Str("commit_lsn", tx.CommitLSN.String()).
			Msg("subscriber dropped: slow_consumer")
	}
}

// hasMultipleAnchorRoots reports whether tx contains >1 distinct PK on the
// (schema, table) anchor pair. A single-PK anchor table (one or more changes
// for the same row) is normal; two distinct anchor PKs in the same tx signals
// a writer-side discipline violation (README "Writer-side discipline").
func hasMultipleAnchorRoots(tx wal.Tx, schema, table string) bool {
	var first string
	for _, ch := range tx.Changes {
		if ch.Schema != schema || ch.Table != table {
			continue
		}
		if first == "" {
			first = ch.PK
			continue
		}
		if ch.PK != first {
			return true
		}
	}
	return false
}

func (b *Broadcaster) dropTxTooLarge(sub *Subscriber, commitLSN pglogrepl.LSN, countField string, count, limit int) {
	sub.Drop("tx_too_large")
	b.log.Warn().
		Str("subscriber_id", sub.ID()).
		Str("channel", subChannelKey(sub)).
		Int(countField, count).
		Int("limit", limit).
		Str("commit_lsn", commitLSN.String()).
		Msg("subscriber dropped: tx_too_large")
}

func (b *Broadcaster) Metrics() *metrics.Registry { return b.metrics }

func (b *Broadcaster) ExactLen() int { return b.exact.Len() }

func (b *Broadcaster) WildcardLen() int { return b.wildcard.Len() }

// DropAll ends every current stream with reason and returns their number.
func (b *Broadcaster) DropAll(reason string) int {
	subs := append(b.exact.Snapshot(), b.wildcard.Snapshot()...)
	for _, s := range subs {
		s.Drop(reason)
	}
	return len(subs)
}

// Shutdown drops every subscriber with "shutdown"; Register drops any that
// arrive later. Handlers write the shutdown frame and exit on their own.
func (b *Broadcaster) Shutdown() {
	b.closed.Store(true)
	b.log.Info().
		Int("subscribers", b.DropAll("shutdown")).
		Msg("broadcaster shutdown: subscribers dropped")
}
