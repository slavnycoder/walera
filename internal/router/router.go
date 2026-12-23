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

	groups := make(map[frameKey][]*Subscriber, 1)
	for sub := range eligible {
		if b.accepts(tx, sub) {
			key := frameKey{sub.Schema(), sub.grantKey}
			groups[key] = append(groups[key], sub)
		}
	}
	// One grant at a time: its copy of a large transaction is garbage before
	// the next one is made.
	for _, subs := range groups {
		b.serveGrant(tx, subs)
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

// frameKey groups subscribers for whom a transaction is filtered alike.
type frameKey struct{ schema, grant string }

// accepts makes the checks that need no filtering, and drops the subscriber on
// a multi_root transaction.
func (b *Broadcaster) accepts(tx wal.Tx, sub *Subscriber) bool {
	if tx.CommitLSN <= sub.StartLSN() {
		return false
	}
	// Dropped but not yet deregistered: skip, or it logs multi_root for every transaction with two roots.
	if sub.Context().Err() != nil {
		return false
	}

	if !sub.admit() {
		return false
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
		return false
	}
	return true
}

// serveGrant sends the transaction to subscribers with the same frameKey: they
// share one frame, read-only, but each is checked and dropped on its own.
func (b *Broadcaster) serveGrant(tx wal.Tx, subs []*Subscriber) {
	var changes []wal.Change
	for _, raw := range tx.Changes {
		if raw.Schema != subs[0].Schema() {
			continue
		}
		if ch, drop := subs[0].filter(raw); !drop {
			changes = append(changes, ch)
		}
	}
	tx.Changes = changes

	var frame []byte
	encoded, overflow := false, false
	for _, sub := range subs {
		// It may have been dropped since accepts.
		if sub.Context().Err() != nil {
			continue
		}
		if !slices.ContainsFunc(changes, func(ch wal.Change) bool { return matchesAnchor(sub, ch) }) {
			continue // silent drop — no Drop()
		}
		// Cap is post-filter, not pre-filter: pre-filter would falsely drop
		// narrow-whitelist subscribers on large txs.
		if len(changes) > b.cfg.MaxChangesPerTx {
			b.dropTxTooLarge(sub, tx.CommitLSN, "filtered_count", len(changes), b.cfg.MaxChangesPerTx)
			continue
		}

		if !encoded { // only for a frame that somebody receives
			indices := make([]int, len(changes))
			for i := range indices {
				indices[i] = i
			}
			frame, overflow = b.enc.Encode(Event{Tx: tx, MatchedIndices: indices})
			encoded = true
		}
		if overflow {
			sub.Drop("tx_too_large")
			b.log.Warn().
				Str("subscriber_id", sub.ID()).
				Str("commit_lsn", tx.CommitLSN.String()).
				Int("matched_changes", len(changes)).
				Msg("subscriber dropped: tx_too_large (payload cap)")
			continue
		}

		if !sub.Send(frame) {
			sub.Drop("slow_consumer")
			b.log.Warn().
				Str("subscriber_id", sub.ID()).
				Str("reason", "slow_consumer").
				Str("commit_lsn", tx.CommitLSN.String()).
				Msg("subscriber dropped: slow_consumer")
		}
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
